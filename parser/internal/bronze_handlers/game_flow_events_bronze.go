package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
)

// GameFlowEventHandlerBronze captures high-level game state transitions (bronze layer - raw data only).
// This handler stores raw enum codes, unsanitized values, and all timing data.
// All transformations (enum conversions, value sanitization) are moved to silver layer.
type GameFlowEventHandlerBronze struct {
	matchID         string
	clock           *roundclock.Clock
	events          []models.GameFlowEventBronze
	roundStartCount int

	roundStartTick int
}

// NewGameFlowEventHandlerBronze creates a game flow handler for the provided match (bronze layer).
func NewGameFlowEventHandlerBronze(matchID string, clock *roundclock.Clock) *GameFlowEventHandlerBronze {
	return &GameFlowEventHandlerBronze{
		matchID: matchID,
		clock:   clock,
		events:  make([]models.GameFlowEventBronze, 0, 128),
	}
}

// HandleRoundStart records round start for time context.
func (h *GameFlowEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *GameFlowEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// REMOVED: Phase enum → string conversions - now stores raw enum codes
// REMOVED: Value sanitization - now stores raw negative values
func (h *GameFlowEventHandlerBronze) HandleGamePhaseChanged(e events.GamePhaseChanged, tick int, gameTime float64) {
	// Store raw phase enum values instead of strings
	previousPhaseCode := e.OldGamePhase
	newPhaseCode := e.NewGamePhase

	// Create game phase event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.GameFlowEventBronze{
		Tick:            tick,
		MatchID:         h.matchID,
		RoundNum:        nil, // Phase changes are not round-specific
		RoundStartCount: 0,   // Global phase change, not tied to a round instance
		GameTime:        gameTime,
		RoundStartTick:  &h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		EventType:       "phase_change",
		PreviousPhase:    previousPhaseCode,
		NewPhase:         newPhaseCode,
		OldTeam:          0, // Not applicable for phase changes
		NewTeam:          0, // Not applicable for phase changes
		FreezeStartTick:  0, // Not applicable for phase changes
		FreezeEndTick:    0,  // Not applicable for phase changes
	}

	h.events = append(h.events, event)
}

// HandleTeamSideSwitch captures a team side switch event (bronze layer).
func (h *GameFlowEventHandlerBronze) HandleTeamSideSwitch(e events.TeamSideSwitch, tick int, gameTime float64, roundNum int) {
	// Note: TeamSideSwitch event doesn't contain team information
	// Teams switch sides (T becomes CT, CT becomes T) - this is handled in silver layer

	// Create side switch event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.GameFlowEventBronze{
		Tick:            tick,
		MatchID:         h.matchID,
		RoundNum:        &roundNum,
		RoundStartCount: h.roundStartCount,
		GameTime:        gameTime,
		RoundStartTick:  &h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		EventType:       "side_switch",
		PreviousPhase:   0, // Not applicable for side switches
		NewPhase:        0, // Not applicable for side switches
		OldTeam:         0, // Will be calculated in silver layer
		NewTeam:         0, // Will be calculated in silver layer
		FreezeStartTick:  0,  // Not applicable for side switches
		FreezeEndTick:    0,  // Not applicable for side switches
	}

	h.events = append(h.events, event)
}

// HandleRoundFreezetimeEnd captures freeze time end (bronze layer).
func (h *GameFlowEventHandlerBronze) HandleRoundFreezetimeEnd(tick int, gameTime float64, roundNum int) {
	// Create freeze time event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.GameFlowEventBronze{
		Tick:            tick,
		MatchID:         h.matchID,
		RoundNum:        &roundNum,
		RoundStartCount: h.roundStartCount,
		GameTime:        gameTime,
		RoundStartTick:  &h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		EventType:       "freeze_time",
		PreviousPhase:   0, // Not applicable for freeze time
		NewPhase:        0, // Not applicable for freeze time
		OldTeam:         0, // Not applicable for freeze time
		NewTeam:         0, // Not applicable for freeze time
		FreezeStartTick:  h.roundStartTick, // Freeze time starts with round start
		FreezeEndTick:    tick,
	}

	h.events = append(h.events, event)
}

// GetEvents returns all captured game flow events.
func (h *GameFlowEventHandlerBronze) GetEvents() []models.GameFlowEventBronze {
	return h.events
}

// GetEventCount returns the number of game flow events captured.
func (h *GameFlowEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}

// Reset clears captured events.
func (h *GameFlowEventHandlerBronze) Reset() {
	h.events = h.events[:0]
}

