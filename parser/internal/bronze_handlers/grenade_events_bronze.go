package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
)

// GrenadeEventHandlerBronze tracks complete grenade lifecycle (bronze layer - raw data only).
// This handler stores raw enum codes, all trajectory points, and raw damage associations.
// All transformations (grenade type conversion, damage association) are moved to silver layer.
type GrenadeEventHandlerBronze struct {
	matchID         string
	round           int
	roundStartCount int
	clock           *roundclock.Clock
	bombClock       *bombclock.Clock
	events          []models.GrenadeEventBronze

	// State tracking for linking events
	projectileIDToEvent map[int64]int  // Projectile ID → event index
	entityIDToEvent     map[int]int    // Entity ID → event index
	lastExplodedByType  map[string]int // Last exploded grenade by type

	roundStartTick int
	infernoActive  map[int]struct{}
}

// NewGrenadeEventHandlerBronze creates a grenade handler for the provided match (bronze layer).
func NewGrenadeEventHandlerBronze(matchID string, clock *roundclock.Clock, bombClock *bombclock.Clock) *GrenadeEventHandlerBronze {
	return &GrenadeEventHandlerBronze{
		matchID:             matchID,
		clock:               clock,
		bombClock:           bombClock,
		events:              make([]models.GrenadeEventBronze, 0, 256),
		projectileIDToEvent: make(map[int64]int),
		entityIDToEvent:     make(map[int]int),
		lastExplodedByType:  make(map[string]int),
		infernoActive:       make(map[int]struct{}),
	}
}

// HandleRoundStart records round start for time context.
func (h *GrenadeEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
	// Reset last exploded tracking for new round
	h.lastExplodedByType = make(map[string]int)
	h.infernoActive = make(map[int]struct{})
}

// HandleGrenadeProjectileThrow captures a grenade throw event (bronze layer).
// REMOVED: Grenade type enum → string conversion - now stores raw enum code
func (h *GrenadeEventHandlerBronze) HandleGrenadeProjectileThrow(e events.GrenadeProjectileThrow, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, throwerClanName string) {
	// Use the actual bomb plant tick passed from parser (not current grenade throw tick!)
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Store raw grenade type enum value instead of string
	var grenadeType common.EquipmentType
	if e.Projectile != nil && e.Projectile.WeaponInstance != nil {
		grenadeType = e.Projectile.WeaponInstance.Type
	}

	// Extract owner information safely
	var throwerSteamID uint64
	var throwerName string
	var throwerTeam common.Team
	var throwerLastPlaceName string
	if e.Projectile.Owner != nil {
		throwerSteamID = e.Projectile.Owner.SteamID64
		throwerName = e.Projectile.Owner.Name
		throwerTeam = e.Projectile.Owner.Team
		throwerLastPlaceName = playerLastPlaceName(e.Projectile.Owner)
	}

	// Get throw position from projectile position at time of throw
	throwPosition := models.Position{X: 0, Y: 0, Z: 0}
	if e.Projectile != nil && e.Projectile.Entity != nil {
		pos := e.Projectile.Position()
		throwPosition = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
	}

	// Create grenade event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.GrenadeEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.round,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                bombPlanted,
		BombPlantTick:                plantTick, // Use actual plant tick from parser
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,
		ProjectileID:                 e.Projectile.UniqueID(),
		EntityID:                     nil, // Will be set below if available
		GrenadeType:                  grenadeType,
		ThrowerSteamID:               throwerSteamID,
		ThrowerName:                  throwerName,
		ThrowerTeam:                  throwerTeam,
		ThrowerClanName:              throwerClanName,
		ThrowerLastPlaceName:         throwerLastPlaceName,
		ThrowPosition:                throwPosition,
	}

	// Copy trajectory array from Projectile (not event) - capture all points including single points
	if e.Projectile != nil && len(e.Projectile.Trajectory) > 0 {
		event.Trajectory = make([]models.Position, len(e.Projectile.Trajectory))
		for i, trajPoint := range e.Projectile.Trajectory {
			event.Trajectory[i] = models.Position{X: trajPoint.Position.X, Y: trajPoint.Position.Y, Z: trajPoint.Position.Z}
		}
	}
	// No trajectory filtering - capture all data for silver layer processing

	// Set entity ID if available
	if e.Projectile.Entity != nil {
		entityID := e.Projectile.Entity.ID()
		event.EntityID = &entityID
	}

	// Store event and create mappings
	eventIndex := len(h.events)
	h.events = append(h.events, event)
	h.projectileIDToEvent[e.Projectile.UniqueID()] = eventIndex
	if event.EntityID != nil {
		h.entityIDToEvent[*event.EntityID] = eventIndex
	}
}

// HandleGrenadeProjectileDestroy finalizes trajectory data (bronze layer).
func (h *GrenadeEventHandlerBronze) HandleGrenadeProjectileDestroy(e events.GrenadeProjectileDestroy, tick int) {
	if eventIndex, exists := h.projectileIDToEvent[e.Projectile.UniqueID()]; exists {
		if eventIndex < len(h.events) {
			event := &h.events[eventIndex]
			// Update with final position from projectile - raw data only
			pos := e.Projectile.Position()
			event.ExplodePosition = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}

			// Only set ExplodeTick if not already set by specific explosion events
			// (e.g., SmokeStart, HeExplode, FlashExplode set the correct explosion time)
			// GrenadeProjectileDestroy fires later when the entity is cleaned up
			if event.ExplodeTick == 0 {
				event.ExplodeTick = tick
			}
		}
	}
}

// HandleExplosion updates existing grenade event with explosion data (bronze layer).
func (h *GrenadeEventHandlerBronze) HandleExplosion(entityID int, position models.Position, tick int) {
	if eventIndex, exists := h.entityIDToEvent[entityID]; exists {
		if eventIndex < len(h.events) {
			event := &h.events[eventIndex]
			event.ExplodePosition = position
			event.ExplodeTick = tick

			// Track as last exploded of this type for effect association
			if eventIndex < len(h.events) {
				grenadeType := getGrenadeTypeString(int32(event.GrenadeType))
				h.lastExplodedByType[grenadeType] = eventIndex
			}
		}
	}
}

// HandleEffectStart updates effect window start (bronze layer).
func (h *GrenadeEventHandlerBronze) HandleEffectStart(entityID int, tick int) {
	if eventIndex, exists := h.entityIDToEvent[entityID]; exists {
		if eventIndex < len(h.events) {
			h.events[eventIndex].StartTick = tick
		}
	}
}

// HandleEffectEnd updates effect window end (bronze layer).
func (h *GrenadeEventHandlerBronze) HandleEffectEnd(entityID int, tick int) {
	if eventIndex, exists := h.entityIDToEvent[entityID]; exists {
		if eventIndex < len(h.events) {
			h.events[eventIndex].EndTick = tick
		}
	}
}

// HandleEffectByType associates effect with most recent grenade of that type (bronze layer).
func (h *GrenadeEventHandlerBronze) HandleEffectByType(grenadeType string, isStart bool, tick int) {
	if lastEventIndex, exists := h.lastExplodedByType[grenadeType]; exists {
		if lastEventIndex < len(h.events) {
			if isStart {
				h.events[lastEventIndex].StartTick = tick
			} else {
				h.events[lastEventIndex].EndTick = tick
			}
		}
	}
}

// HandleInfernoEffect maps inferno start/expired to effect windows.
// When inferno entity IDs don't map to grenade entities, fall back to last exploded type.
func (h *GrenadeEventHandlerBronze) HandleInfernoEffect(inferno *common.Inferno, tick int, isStart bool) {
	if inferno == nil || inferno.Entity == nil {
		// Best-effort association: update most recent molotov/incendiary event.
		h.HandleEffectByType("Molotov", isStart, tick)
		h.HandleEffectByType("Incendiary", isStart, tick)
		return
	}

	entityID := inferno.Entity.ID()
	if isStart {
		h.HandleEffectStart(entityID, tick)
	} else {
		h.HandleEffectEnd(entityID, tick)
	}
}

// HandleFireGrenadeStart updates effect start for fire grenades.
func (h *GrenadeEventHandlerBronze) HandleFireGrenadeStart(entityID int, tick int) {
	h.HandleEffectStart(entityID, tick)
}

// HandleFireGrenadeExpired updates effect end for fire grenades.
func (h *GrenadeEventHandlerBronze) HandleFireGrenadeExpired(entityID int, tick int) {
	h.HandleEffectEnd(entityID, tick)
}

// HandleInfernoSnapshot tracks inferno appearance/disappearance across ticks.
func (h *GrenadeEventHandlerBronze) HandleInfernoSnapshot(infernos map[int]*common.Inferno, tick int) {
	current := make(map[int]struct{})
	for entityID, inferno := range infernos {
		if inferno == nil || inferno.Entity == nil {
			continue
		}

		current[entityID] = struct{}{}
		if _, exists := h.infernoActive[entityID]; !exists {
			h.HandleInfernoEffect(inferno, tick, true)
		}
	}

	for entityID := range h.infernoActive {
		if _, exists := current[entityID]; !exists {
			h.HandleEffectEnd(entityID, tick)
		}
	}

	h.infernoActive = current
}

// HandleDamageAssociation associates damage ticks with grenade events (bronze layer).
// REMOVED: Weapon name → grenade type mapping - now stores raw association
func (h *GrenadeEventHandlerBronze) HandleDamageAssociation(weaponName string, tick int) {
	// Store damage tick association without mapping to grenade type
	// Silver layer will handle the weapon name → grenade type mapping

	for i := range h.events {
		if h.events[i].ExplodeTick != 0 {
			// Associate damage if it occurred around explosion time
			// Silver layer will handle precise timing and weapon type mapping
			timeDiff := tick - h.events[i].ExplodeTick
			if timeDiff >= 0 && timeDiff <= 640 { // Within 5 seconds at 128 tick rate
				h.events[i].DamageTicks = append(h.events[i].DamageTicks, tick)
			}
		}
	}
}

// HandleGrenadeDamageAssociation associates grenade damage with specific grenade events.
// Enhanced logic with precise timing and proper grenade-specific behavior:
// - Weapon type filtering (only grenades)
// - Thrower-attacker matching
// - Grenade type matching
// - Precise timing windows per grenade type
// - Correct reference points (ExplodeTick vs StartTick/EndTick)
func (h *GrenadeEventHandlerBronze) HandleGrenadeDamageAssociation(weaponName string, weaponType common.EquipmentType, tick int, attackerSteamID uint64, tickRate int) {
	// Step 1: Filter to only grenade weapons
	if !isGrenadeWeapon(weaponType) {
		return
	}

	// Step 2: Find matching grenade events with strict criteria
	for i := range h.events {
		event := &h.events[i]

		// Step 3: Check thrower matches attacker (same player) - STRICT REQUIREMENT
		if event.ThrowerSteamID != attackerSteamID {
			continue // Different player - cannot be this grenade
		}

		// Step 4: Check weapon type matches grenade type
		if !isGrenadeTypeMatch(event.GrenadeType, weaponType) {
			continue // Different grenade type
		}

		// Step 5: Use grenade-type-specific timing logic
		if isWithinDamageWindow(event, weaponType, tick, tickRate) {
			// Check if this damage tick is already recorded to prevent duplicates
			if !h.isDamageTickAlreadyRecorded(event, tick) {
				event.DamageTicks = append(event.DamageTicks, tick)
			}
			break // Found matching grenade, stop searching
		}
	}
}

// isWithinDamageWindow checks if damage timing is appropriate for specific grenade type
func isWithinDamageWindow(event *models.GrenadeEventBronze, weaponType common.EquipmentType, tick int, tickRate int) bool {
	if tickRate <= 0 {
		tickRate = 64 // Default fallback
	}

	switch weaponType {
	case common.EqHE:
		// HE grenades: IMMEDIATE damage at explosion (within 1-2 ticks)
		if event.ExplodeTick == 0 {
			return false
		}
		timeDiff := tick - event.ExplodeTick
		return timeDiff >= 0 && timeDiff <= 2 // Immediate damage only

	case common.EqFlash:
		// Flashbangs: IMMEDIATE flash damage at explosion (within 1 tick)
		if event.ExplodeTick == 0 {
			return false
		}
		timeDiff := tick - event.ExplodeTick
		return timeDiff >= 0 && timeDiff <= 1

	case common.EqMolotov, common.EqIncendiary:
		// Molotov/Incendiary: Fire damage over time within effect window
		if event.StartTick == 0 || event.EndTick == 0 {
			// Fallback: use explosion tick if effect window not available
			if event.ExplodeTick == 0 {
				return false
			}
			timeDiff := tick - event.ExplodeTick
			return timeDiff >= 0 && timeDiff <= (tickRate*7) // 7 second burn
		}
		// Primary: use proper effect window
		return tick >= event.StartTick && tick <= event.EndTick

	case common.EqSmoke, common.EqDecoy:
		// Smoke/Decoy: Should not cause damage, but handle edge cases
		if event.ExplodeTick == 0 {
			return false
		}
		timeDiff := tick - event.ExplodeTick
		return timeDiff >= 0 && timeDiff <= 1 // Very tight window for edge cases

	default:
		return false
	}
}

// isDamageTickAlreadyRecorded prevents duplicate damage tick associations
func (h *GrenadeEventHandlerBronze) isDamageTickAlreadyRecorded(event *models.GrenadeEventBronze, tick int) bool {
	for _, existingTick := range event.DamageTicks {
		if existingTick == tick {
			return true
		}
	}
	return false
}

// isGrenadeWeapon checks if the weapon type is a grenade
func isGrenadeWeapon(weaponType common.EquipmentType) bool {
	switch weaponType {
	case common.EqHE, common.EqFlash, common.EqSmoke,
		common.EqMolotov, common.EqIncendiary, common.EqDecoy:
		return true
	default:
		return false
	}
}

// isGrenadeTypeMatch matches grenade enum types between thrown grenades and damage weapons
func isGrenadeTypeMatch(grenadeEventType common.EquipmentType, weaponType common.EquipmentType) bool {
	// Handle both direct matches and special cases (Molotov vs Incendiary)
	switch grenadeEventType {
	case common.EqHE:
		return weaponType == common.EqHE
	case common.EqFlash:
		return weaponType == common.EqFlash
	case common.EqSmoke:
		return weaponType == common.EqSmoke
	case common.EqDecoy:
		return weaponType == common.EqDecoy
	case common.EqMolotov, common.EqIncendiary:
		// Molotov/Incendiary can damage for both types (they use the same fire damage system)
		return weaponType == common.EqMolotov || weaponType == common.EqIncendiary
	default:
		return false
	}
}

// calculateMaxTimeDiff returns appropriate time window per grenade type based on tick rate
// Uses configurable tick_rate to calculate tick values instead of hardcoding
func calculateMaxTimeDiff(grenadeType common.EquipmentType, tickRate int) int {
	if tickRate <= 0 {
		tickRate = 64 // Default fallback
	}

	switch grenadeType {
	case common.EqHE:
		// HE explosion damage is immediate - very short window (0.5 seconds)
		return tickRate / 2
	case common.EqMolotov, common.EqIncendiary:
		// Fire damage over time - longer window (7 seconds for full molotov burn)
		return tickRate * 7
	case common.EqFlash:
		// Flash damage is immediate - short window (0.25 seconds)
		return tickRate / 4
	case common.EqSmoke, common.EqDecoy:
		// Smoke/Decoy don't do direct damage, but keep minimal window for edge cases
		return tickRate / 8
	default:
		// Default 1 second window for unknown grenade types
		return tickRate
	}
}

// SetRoundNumber updates round context and resets state.
func (h *GrenadeEventHandlerBronze) SetRoundNumber(round int) {
	h.round = round
	// Reset state for new round
	h.projectileIDToEvent = make(map[int64]int)
	h.entityIDToEvent = make(map[int]int)
	h.lastExplodedByType = make(map[string]int)
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *GrenadeEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// GetEvents returns recorded grenade events.
func (h *GrenadeEventHandlerBronze) GetEvents() []models.GrenadeEventBronze {
	return h.events
}

// GetEventCount returns the number of grenade events captured.
func (h *GrenadeEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}

// SetEventIDByEntityID attaches an event snapshot identifier to the grenade row linked by entity id.
func (h *GrenadeEventHandlerBronze) SetEventIDByEntityID(entityID int, eventID string) bool {
	if eventIndex, exists := h.entityIDToEvent[entityID]; exists {
		return h.setEventID(eventIndex, eventID)
	}
	return false
}

// SetEventIDByProjectileID attaches an event snapshot identifier to the grenade row linked by projectile id.
func (h *GrenadeEventHandlerBronze) SetEventIDByProjectileID(projectileID int64, eventID string) bool {
	if eventIndex, exists := h.projectileIDToEvent[projectileID]; exists {
		return h.setEventID(eventIndex, eventID)
	}
	return false
}

// SetEventIDByGrenadeType attaches an event snapshot identifier to the most recent exploded grenade of that type.
func (h *GrenadeEventHandlerBronze) SetEventIDByGrenadeType(grenadeType string, eventID string) bool {
	if eventIndex, exists := h.lastExplodedByType[grenadeType]; exists {
		return h.setEventID(eventIndex, eventID)
	}
	return false
}

// SetEventIDByOnlyRecentFireGrenade attaches an event snapshot identifier when
// exactly one recent Molotov/Incendiary candidate can be identified.
func (h *GrenadeEventHandlerBronze) SetEventIDByOnlyRecentFireGrenade(eventID string) bool {
	candidates := make(map[int]struct{}, 2)
	for _, grenadeType := range []string{"Molotov", "Incendiary"} {
		eventIndex, exists := h.lastExplodedByType[grenadeType]
		if !exists || !h.isValidEventIndex(eventIndex) {
			continue
		}
		candidates[eventIndex] = struct{}{}
	}

	if len(candidates) != 1 {
		return false
	}

	for eventIndex := range candidates {
		return h.setEventID(eventIndex, eventID)
	}
	return false
}

// Reset clears captured events and state.
func (h *GrenadeEventHandlerBronze) Reset() {
	h.events = h.events[:0]
	h.projectileIDToEvent = make(map[int64]int)
	h.entityIDToEvent = make(map[int]int)
	h.lastExplodedByType = make(map[string]int)
}

// getGrenadeTypeString converts equipment class code back to string for internal tracking.
// This is only used for internal state management, not for data storage.
func getGrenadeTypeString(classCode int32) string {
	switch classCode {
	case 7: // EqFlash
		return "Flash"
	case 4: // EqHE
		return "HE"
	case 8: // EqSmoke
		return "Smoke"
	case 10: // EqMolotov
		return "Molotov"
	case 14: // EqIncendiary
		return "Incendiary"
	case 15: // EqDecoy
		return "Decoy"
	default:
		return "Unknown"
	}
}

func (h *GrenadeEventHandlerBronze) setEventID(eventIndex int, eventID string) bool {
	if !h.isValidEventIndex(eventIndex) {
		return false
	}
	h.events[eventIndex].EventID = eventID
	return true
}

func (h *GrenadeEventHandlerBronze) isValidEventIndex(eventIndex int) bool {
	return eventIndex >= 0 && eventIndex < len(h.events)
}
