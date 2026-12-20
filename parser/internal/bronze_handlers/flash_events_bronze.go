package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
)

// FlashEventHandlerBronze accumulates flashbang exposure events (bronze layer - raw data only).
// This handler stores raw enum codes, raw duration values, and all events.
// All transformations (duration calculation, team flash detection) are moved to silver layer.
type FlashEventHandlerBronze struct {
	matchID         string
	round           int
	roundStartCount int
	clock           *roundclock.Clock
	bombClock       *bombclock.Clock
	events          []models.FlashEventBronze

	roundStartTick int
}

// NewFlashEventHandlerBronze creates a flash handler for the provided match (bronze layer).
func NewFlashEventHandlerBronze(matchID string, clock *roundclock.Clock, bombClock *bombclock.Clock) *FlashEventHandlerBronze {
	return &FlashEventHandlerBronze{
		matchID:   matchID,
		clock:     clock,
		bombClock: bombClock,
		events:    make([]models.FlashEventBronze, 0, 256),
	}
}

// HandleRoundStart records round start for time context.
func (h *FlashEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// HandlePlayerFlashed converts a PlayerFlashed event into raw bronze model and stores it.
// REMOVED: Duration calculation - now stores raw duration value from game
// REMOVED: Team flash detection - now stores raw team codes for calculation in silver layer
func (h *FlashEventHandlerBronze) HandlePlayerFlashed(e events.PlayerFlashed, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, flasherClanName string, flashedClanName string) {
	// Use the actual bomb plant tick passed from parser (not current flash tick!)
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Store raw flash duration value directly from player state to avoid nil or demo-provider panics in corrupt events.
	flashDurationRaw := 0.0
	if e.Player != nil {
		flashDurationRaw = float64(e.Player.FlashDuration)
	}

	// Create flash event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	flash := models.FlashEventBronze{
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
		FlashDurationRaw:             flashDurationRaw,
	}

	// Store flasher information without team classification
	if flasher := e.Attacker; flasher != nil {
		flash.FlasherSteamID = flasher.SteamID64
		flash.FlasherName = flasher.Name
		flash.FlasherTeam = flasher.Team
		flash.FlasherClanName = flasherClanName
		flash.FlasherLastPlaceName = playerLastPlaceName(flasher)

		if hasEntity(flasher) {
			pos := flasher.Position()
			flash.FlasherPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
		}
	}

	// Store flashed player information
	if flashed := e.Player; flashed != nil {
		flash.FlashedSteamID = flashed.SteamID64
		flash.FlashedName = flashed.Name
		flash.FlashedTeam = flashed.Team
		flash.FlashedClanName = flashedClanName
		flash.FlashedLastPlaceName = playerLastPlaceName(flashed)

		if hasEntity(flashed) {
			pos := flashed.Position()
			flash.FlashedPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
		}
	}

	// Note: Team flash detection removed - will be calculated in silver layer
	// Note: Duration calculation removed - silver layer will convert to seconds

	h.events = append(h.events, flash)
}

// SetRoundNumber updates round context and resets state.
func (h *FlashEventHandlerBronze) SetRoundNumber(round int) {
	h.round = round
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *FlashEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// GetEvents returns recorded flash events.
func (h *FlashEventHandlerBronze) GetEvents() []models.FlashEventBronze {
	return h.events
}

// GetEventCount returns the number of flash events captured.
func (h *FlashEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}

// SetLastEventID attaches an event snapshot identifier to the most recently appended event.
func (h *FlashEventHandlerBronze) SetLastEventID(eventID string) {
	if len(h.events) == 0 {
		return
	}
	h.events[len(h.events)-1].EventID = eventID
}

// Reset clears captured events.
func (h *FlashEventHandlerBronze) Reset() {
	h.events = h.events[:0]
}
