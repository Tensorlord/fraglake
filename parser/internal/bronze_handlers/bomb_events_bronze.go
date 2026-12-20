package bronze_handlers

import (
	"github.com/google/uuid"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
)

// BombEventHandlerBronze accumulates bomb lifecycle events (bronze layer - raw data only).
// This handler stores raw enum codes, all events without filtering, and raw values.
// All transformations are moved to the silver layer (Python/Spark).
type BombEventHandlerBronze struct {
	matchID         string
	round           int
	roundStartCount int
	clock           *roundclock.Clock
	bombClock       *bombclock.Clock
	events          []models.BombEventBronze

	// State tracking for creating start/end events
	carrier               uint64
	plantStartTick        int
	plantStartPlayer      uint64
	plantSiteCode         int32 // Bomb site code tracked during plant (for abort events)
	defuseStartTick       int
	defuseStartPlayer     uint64
	roundStartTick        int
	currentPlantAttemptID *string // UUID for current plant attempt (set on plant_start, used on plant/plant_aborted)
}

// NewBombEventHandlerBronze creates a bomb handler for the provided match (bronze layer).
func NewBombEventHandlerBronze(matchID string, clock *roundclock.Clock, bombClock *bombclock.Clock) *BombEventHandlerBronze {
	return &BombEventHandlerBronze{
		matchID:   matchID,
		clock:     clock,
		bombClock: bombClock,
		events:    make([]models.BombEventBronze, 0, 128),
	}
}

// HandleRoundStart records round start for time context.
func (h *BombEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// HandlePlantBegin records the start of a bomb plant action (bronze layer).
// Creates a separate event for plant start instead of calculating duration.
func (h *BombEventHandlerBronze) HandlePlantBegin(player *common.Player, tick int, roundTime float64, bombPlanted bool, bombTimeRemaining *float64, bombTimeSincePlant *float64, playerClanName string) {
	if player == nil {
		return
	}
	if !h.hasRoundContext() {
		return
	}

	// Generate new UUID for this plant attempt
	attemptID := uuid.New().String()
	h.currentPlantAttemptID = &attemptID

	// Store raw values without transformation
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.round,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     0.0, // Will be resolved by clock context if needed
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                bombPlanted,
		BombPlantTick:                nil, // Not planted yet
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,
		EventType:                    "plant_start",
		PlantAttemptID:               h.currentPlantAttemptID,
		PlayerSteamID:                &player.SteamID64,
		PlayerName:                   player.Name,
		PlayerTeam:                   player.Team,
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          playerLastPlaceName(player),
		Position:                     models.Position{X: 0, Y: 0, Z: 0}, // Will be set if available
		BombSiteCode:                 0,                                 // Unknown at start
		StartTick:                    &tick,
		EndTick:                      nil,
	}

	// Set position if player has entity
	if player != nil && player.Entity != nil {
		pos := player.Position()
		event.Position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
	}

	h.events = append(h.events, event)
	h.plantStartTick = tick
	h.plantStartPlayer = player.SteamID64
}

// HandlePlantAborted records when plant is aborted (bronze layer).
func (h *BombEventHandlerBronze) HandlePlantAborted(player *common.Player, tick int, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Create local copies for pointers (avoid sharing handler's fields)
	startTick := h.plantStartTick
	endTick := tick

	// Create plant_aborted event to track interrupted plants
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.round,
		GameTime:                     0.0,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                false,
		BombPlantTick:                nil,
		BombTimeRemaining:            nil,
		BombTimeSincePlant:           nil,
		EventType:                    "plant_aborted",
		PlantAttemptID:               h.currentPlantAttemptID,
		PlayerSteamID:                nil,
		PlayerName:                   "",
		PlayerTeam:                   0,
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          "",
		Position:                     models.Position{X: 0, Y: 0, Z: 0},
		BombSiteCode:                 0,
		StartTick:                    &startTick,
		EndTick:                      &endTick,
	}

	// Set player info if available
	if player != nil {
		event.PlayerSteamID = &player.SteamID64
		event.PlayerName = player.Name
		event.PlayerTeam = player.Team
		event.PlayerLastPlaceName = playerLastPlaceName(player)

		// Set position if entity available
		if player.Entity != nil {
			pos := player.Position()
			event.Position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
		}
	}

	h.events = append(h.events, event)

	// Reset plant tracking
	h.plantStartTick = 0
	h.plantStartPlayer = 0
	h.currentPlantAttemptID = nil
}

// HandlePlanted captures a completed plant event (bronze layer).
// Stores ONLY raw enum code (no string conversion).
func (h *BombEventHandlerBronze) HandlePlanted(e events.BombPlanted, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombTimeRemaining *float64, bombTimeSincePlant *float64, position models.Position, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Store ONLY raw bomb site code (rune as int32)
	bombSiteCode := int32(e.Site) // 'A'=65, 'B'=66, 0=Unknown
	playerSteamID := uint64(0)
	if e.Player != nil {
		playerSteamID = e.Player.SteamID64
	}

	// Create plant start event if we don't have one (missed BombPlantBegin event)
	if h.plantStartTick == 0 || h.plantStartPlayer != playerSteamID {
		h.plantStartTick = tick
		h.plantStartPlayer = playerSteamID
		// Generate UUID if missing
		if h.currentPlantAttemptID == nil {
			attemptID := uuid.New().String()
			h.currentPlantAttemptID = &attemptID
		}
	}

	// Create local copies of ticks for pointers (avoid sharing handler's fields)
	startTick := h.plantStartTick
	endTick := tick
	plantTick := tick

	// Create plant complete event
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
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
		BombPlantTick:                &plantTick,
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,
		EventType:                    "plant",
		PlantAttemptID:               h.currentPlantAttemptID,
		Position:                     position,
		BombSiteCode:                 bombSiteCode,
		StartTick:                    &startTick,
		EndTick:                      &endTick,
	}

	if e.Player != nil {
		event.PlayerSteamID = &e.Player.SteamID64
		event.PlayerName = e.Player.Name
		event.PlayerTeam = e.Player.Team
		event.PlayerClanName = playerClanName
		event.PlayerLastPlaceName = playerLastPlaceName(e.Player)
	}

	h.events = append(h.events, event)
	h.carrier = 0

	// Reset plant tracking (keep currentPlantAttemptID for defuse events)
	h.plantStartTick = 0
	h.plantStartPlayer = 0
}

// HandleDefuseStart records the beginning of a defuse action (bronze layer).
// Creates a separate event for defuse start instead of calculating duration.
func (h *BombEventHandlerBronze) HandleDefuseStart(player *common.Player, tick int, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, playerClanName string) {
	if player == nil {
		return
	}
	if !h.hasRoundContext() {
		return
	}

	// Use the actual bomb plant tick passed from parser
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Store raw values without transformation
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.round,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     0.0, // Will be resolved by clock context if needed
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                bombPlanted,
		BombPlantTick:                plantTick, // Use actual plant tick from parser
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,
		EventType:                    "defuse_start",
		PlantAttemptID:               h.currentPlantAttemptID, // Link defuse to plant
		PlayerSteamID:                &player.SteamID64,
		PlayerName:                   player.Name,
		PlayerTeam:                   player.Team,
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          playerLastPlaceName(player),
		Position:                     models.Position{X: 0, Y: 0, Z: 0}, // Will be set if available
		BombSiteCode:                 0,                                 // Unknown at defuse start
		StartTick:                    &tick,
		EndTick:                      nil,
	}

	// Set position if player has entity
	if player != nil && player.Entity != nil {
		pos := player.Position()
		event.Position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
	}

	h.events = append(h.events, event)
	h.defuseStartTick = tick
	h.defuseStartPlayer = player.SteamID64
}

// HandleDefuseAborted resets defuse tracking when cancelled (bronze layer).
func (h *BombEventHandlerBronze) HandleDefuseAborted(player *common.Player, tick int, bombPlanted bool, bombPlantTick int, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Use the actual bomb plant tick passed from parser
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Create local copies for pointers (avoid sharing handler's fields)
	startTick := h.defuseStartTick
	endTick := tick

	// Create defuse_aborted event to track interrupted defuses
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.round,
		GameTime:                     0.0,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                bombPlanted,
		BombPlantTick:                plantTick, // Use actual plant tick from parser
		BombTimeRemaining:            nil,
		BombTimeSincePlant:           nil,
		EventType:                    "defuse_aborted",
		PlantAttemptID:               h.currentPlantAttemptID,
		PlayerSteamID:                nil,
		PlayerName:                   "",
		PlayerTeam:                   0,
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          "",
		Position:                     models.Position{X: 0, Y: 0, Z: 0},
		BombSiteCode:                 0,
		StartTick:                    &startTick,
		EndTick:                      &endTick,
	}

	// Set player info if available
	if player != nil {
		event.PlayerSteamID = &player.SteamID64
		event.PlayerName = player.Name
		event.PlayerTeam = player.Team
		event.PlayerLastPlaceName = playerLastPlaceName(player)

		// Set position if entity available
		if player.Entity != nil {
			pos := player.Position()
			event.Position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
		}
	}

	h.events = append(h.events, event)

	// Reset defuse tracking
	h.defuseStartTick = 0
	h.defuseStartPlayer = 0
}

// HandleDefused appends a completed bomb defuse event (bronze layer).
// Stores ONLY raw enum code (no string conversion).
func (h *BombEventHandlerBronze) HandleDefused(e events.BombDefused, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, position models.Position, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Store ONLY raw bomb site code (rune as int32)
	bombSiteCode := int32(e.Site)

	// Use the actual bomb plant tick passed from parser
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Create local copies for pointers (avoid sharing handler's fields)
	startTick := h.defuseStartTick
	endTick := tick

	// Create defuse complete event
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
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
		EventType:                    "defuse",
		PlantAttemptID:               h.currentPlantAttemptID, // Link defuse to plant
		Position:                     position,
		BombSiteCode:                 bombSiteCode,
		StartTick:                    &startTick,
		EndTick:                      &endTick,
	}

	if e.Player != nil {
		event.PlayerSteamID = &e.Player.SteamID64
		event.PlayerName = e.Player.Name
		event.PlayerTeam = e.Player.Team
		event.PlayerClanName = playerClanName
		event.PlayerLastPlaceName = playerLastPlaceName(e.Player)
		h.carrier = e.Player.SteamID64
	}

	h.events = append(h.events, event)

	// Reset defuse tracking
	h.defuseStartTick = 0
	h.defuseStartPlayer = 0
}

// HandleExplode records the bomb explosion event (bronze layer).
// Stores ONLY raw enum code (no string conversion).
func (h *BombEventHandlerBronze) HandleExplode(e events.BombExplode, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, position models.Position, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Store ONLY raw bomb site code (rune as int32)
	bombSiteCode := int32(e.Site)

	// Use the actual bomb plant tick passed from parser
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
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
		EventType:                    "explode",
		Position:                     position,
		BombSiteCode:                 bombSiteCode,
	}

	if e.Player != nil {
		event.PlayerSteamID = &e.Player.SteamID64
		event.PlayerName = e.Player.Name
		event.PlayerTeam = e.Player.Team
		event.PlayerClanName = playerClanName
		event.PlayerLastPlaceName = playerLastPlaceName(e.Player)

	}

	h.events = append(h.events, event)
	h.carrier = 0
}

// HandleDropped records when bomb is dropped (bronze layer).
func (h *BombEventHandlerBronze) HandleDropped(e events.BombDropped, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, position models.Position, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Use the actual bomb plant tick passed from parser
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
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
		EventType:                    "drop",
		Position:                     position,
	}

	if e.Player != nil {
		event.PlayerSteamID = &e.Player.SteamID64
		event.PlayerName = e.Player.Name
		event.PlayerTeam = e.Player.Team
		event.PlayerClanName = playerClanName
		event.PlayerLastPlaceName = playerLastPlaceName(e.Player)

	}

	h.events = append(h.events, event)
	h.carrier = 0
}

// HandlePickup records bomb pickup and updates carrier tracking (bronze layer).
func (h *BombEventHandlerBronze) HandlePickup(e events.BombPickup, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, position models.Position, playerClanName string) {
	if !h.hasRoundContext() {
		return
	}

	// Use the actual bomb plant tick passed from parser
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.BombEventBronze{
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
		EventType:                    "pickup",
		Position:                     position,
	}

	if e.Player != nil {
		event.PlayerSteamID = &e.Player.SteamID64
		event.PlayerName = e.Player.Name
		event.PlayerTeam = e.Player.Team
		event.PlayerClanName = playerClanName
		event.PlayerLastPlaceName = playerLastPlaceName(e.Player)

		h.carrier = e.Player.SteamID64
	}

	h.events = append(h.events, event)
}

// SetRoundNumber updates round context and resets state.
func (h *BombEventHandlerBronze) SetRoundNumber(round int) {
	h.round = round
	h.plantStartTick = 0
	h.plantStartPlayer = 0
	h.defuseStartTick = 0
	h.defuseStartPlayer = 0
	h.carrier = 0
	h.currentPlantAttemptID = nil
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *BombEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

func (h *BombEventHandlerBronze) hasRoundContext() bool {
	return h.round > 0
}

// GetEvents returns recorded bomb events.
func (h *BombEventHandlerBronze) GetEvents() []models.BombEventBronze {
	return h.events
}

// GetEventCount returns the number of bomb events captured.
func (h *BombEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}

// SetLastEventID attaches an event snapshot identifier to the most recently appended event.
func (h *BombEventHandlerBronze) SetLastEventID(eventID string) {
	if len(h.events) == 0 {
		return
	}
	h.events[len(h.events)-1].EventID = eventID
}

// Reset clears captured events.
func (h *BombEventHandlerBronze) Reset() {
	h.events = h.events[:0]
	h.carrier = 0
	h.plantStartTick = 0
	h.plantStartPlayer = 0
	h.defuseStartTick = 0
	h.defuseStartPlayer = 0
	h.currentPlantAttemptID = nil
}
