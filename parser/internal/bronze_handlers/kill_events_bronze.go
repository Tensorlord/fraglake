package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/Tensorlord/fraglake/parser/internal/utils"
)

// KillEventHandlerBronze accumulates kill events (bronze layer - raw data only).
// This handler stores raw enum codes, all events (including those with nil victim for analysis),
// and raw values. All transformations are moved to the silver layer.
type KillEventHandlerBronze struct {
	matchID         string
	roundNum        int
	roundStartCount int
	clock           *roundclock.Clock
	bombClock       *bombclock.Clock
	events          []models.KillEventBronze

	roundStartTick int
}

// NewKillEventHandlerBronze creates a handler bound to the supplied match identifier (bronze layer).
func NewKillEventHandlerBronze(matchID string, clock *roundclock.Clock, bombClock *bombclock.Clock) *KillEventHandlerBronze {
	return &KillEventHandlerBronze{
		matchID:   matchID,
		clock:     clock,
		bombClock: bombClock,
		events:    make([]models.KillEventBronze, 0, 256),
	}
}

// HandleRoundStart records round start for time context.
func (h *KillEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// HandleKill transforms a demoinfocs kill event into raw bronze model and stores it.
// REMOVED: Victim filtering - now stores ALL events including those with nil victim
// REMOVED: Enum-to-string transformations - now stores raw enum codes
// REMOVED: Derived boolean flags - now stores raw values for calculation in silver layer
func (h *KillEventHandlerBronze) HandleKill(e events.Kill, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeLeft *float64, bombTimeSincePlant *float64, killerClanName string, victimClanName string) {
	// Store ALL kill events without filtering (removed: if e.Victim == nil)

	// Use the actual bomb plant tick passed from parser (not current kill tick!)
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Create kill event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	kill := models.KillEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.roundNum,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                bombPlanted,
		BombPlantTick:                plantTick, // Use actual plant tick from parser
		BombTimeRemaining:            bombTimeLeft,
		BombTimeSincePlant:           bombTimeSincePlant,
		PenetratedObjects:            e.PenetratedObjects, // Store raw penetration count
		Distance:                     float64(e.Distance),
	}

	// Store victim information - allow nil victim for analysis
	if e.Victim != nil {
		kill.VictimSteamID = e.Victim.SteamID64
		kill.VictimName = e.Victim.Name
		kill.VictimTeam = e.Victim.Team
		kill.VictimClanName = victimClanName
		kill.VictimLastPlaceName = playerLastPlaceName(e.Victim)
		kill.VictimArmor = e.Victim.Armor()
		kill.VictimHasHelmet = e.Victim.HasHelmet()
		kill.VictimHasDefuseKit = e.Victim.HasDefuseKit()
		kill.VictimArmorType = armorTypeLabel(kill.VictimArmor, kill.VictimHasHelmet)

		if hasEntity(e.Victim) {
			pos := e.Victim.Position()
			kill.VictimPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
			kill.VictimViewX = e.Victim.ViewDirectionX()
			kill.VictimViewY = e.Victim.ViewDirectionY()
		}
	} else {
		// Store nil victim information for analysis
		kill.VictimSteamID = 0
		kill.VictimName = "Unknown"
		kill.VictimTeam = 0 // Unknown team
		kill.VictimClanName = "Unknown"
		kill.VictimLastPlaceName = ""
	}

	// Store raw boolean flags from parser (not derived)
	kill.IsHeadshot = e.IsHeadshot
	kill.NoScope = e.NoScope
	kill.ThroughSmoke = e.ThroughSmoke
	kill.AssistedFlash = e.AssistedFlash
	kill.AttackerBlind = e.AttackerBlind

	// Store killer information with enhanced team data
	if killer := e.Killer; killer != nil {
		killerSteamID := killer.SteamID64
		kill.KillerSteamID = &killerSteamID
		kill.KillerName = killer.Name
		kill.KillerTeam = killer.Team
		kill.KillerClanName = killerClanName
		kill.KillerLastPlaceName = playerLastPlaceName(killer)
		kill.KillerArmor = killer.Armor()
		kill.KillerHasHelmet = killer.HasHelmet()
		kill.KillerHasDefuseKit = killer.HasDefuseKit()
		kill.KillerArmorType = armorTypeLabel(kill.KillerArmor, kill.KillerHasHelmet)

		if hasEntity(killer) {
			pos := killer.Position()
			kill.KillerPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
			kill.KillerViewX = killer.ViewDirectionX()
			kill.KillerViewY = killer.ViewDirectionY()
		}
	}

	// Store assister information
	if assister := e.Assister; assister != nil {
		assisterSteamID := assister.SteamID64
		kill.AssisterSteamID = &assisterSteamID
		kill.AssisterName = assister.Name
		kill.AssisterLastPlaceName = playerLastPlaceName(assister)
	}

	// Store raw weapon information without name/class transformation
	if weapon := e.Weapon; weapon != nil {
		// Store weapon entity ID if available
		if weapon.Entity != nil {
			id := int32(weapon.Entity.ID())
			kill.WeaponID = &id
		}

		// Store raw enum values
		kill.WeaponType = weapon.Type
		kill.WeaponClass = weapon.Class()
	}

	// Note: Derived classifications removed - will be calculated in silver layer:
	// IsWallbang, IsKnifeKill, IsSuicide, IsTeamKill, Weapon (string), WeaponClass (string)

	// Capture inventory snapshots for economic analysis
	if e.Killer != nil {
		killerInventory := utils.CaptureInventorySnapshot(e.Killer, tick, gameTime, h.roundNum, killerClanName)
		kill.KillerInventorySnapshot = killerInventory.Inventory
	}

	if e.Victim != nil {
		victimInventory := utils.CaptureInventorySnapshot(e.Victim, tick, gameTime, h.roundNum, victimClanName)
		kill.VictimInventorySnapshot = victimInventory.Inventory
	}

	h.events = append(h.events, kill)
}

// SetRoundNumber updates the round context used for newly captured events.
func (h *KillEventHandlerBronze) SetRoundNumber(roundNum int) {
	h.roundNum = roundNum
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *KillEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// GetEvents returns all captured kill events.
func (h *KillEventHandlerBronze) GetEvents() []models.KillEventBronze {
	return h.events
}

// SetLastEventID attaches an event snapshot identifier to the most recently appended event.
func (h *KillEventHandlerBronze) SetLastEventID(eventID string) {
	if len(h.events) == 0 {
		return
	}
	h.events[len(h.events)-1].EventID = eventID
}

// Reset clears collected events while keeping handler configuration.
func (h *KillEventHandlerBronze) Reset() {
	h.events = h.events[:0]
}

// GetEventCount reports the number of collected events.
func (h *KillEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}
