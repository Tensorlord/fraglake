package bronze_handlers

import (
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

// FreezeTimeChangedHandlerBronze captures freeze time state changes.
// This provides accurate buy time vs post-buy time classification.
type FreezeTimeChangedHandlerBronze struct {
	matchID              string
	clock                *roundclock.Clock
	events               []models.FreezeTimeChangedBronze
	currentRound         int
	roundStartCount      int
	roundStartTick       int
	freezeTimeActive     bool
	freezeTimeStartRound int
}

// NewFreezeTimeChangedHandlerBronze creates a new freeze time changed handler.
func NewFreezeTimeChangedHandlerBronze(matchID string, clock *roundclock.Clock) *FreezeTimeChangedHandlerBronze {
	return &FreezeTimeChangedHandlerBronze{
		matchID: matchID,
		clock:   clock,
		events:  make([]models.FreezeTimeChangedBronze, 0, 48), // ~24 rounds * 2 state changes
	}
}

// SetRoundNumber updates the current round number.
func (h *FreezeTimeChangedHandlerBronze) SetRoundNumber(roundNum int) {
	h.currentRound = roundNum
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *FreezeTimeChangedHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// HandleRoundStart captures the round start tick for context.
func (h *FreezeTimeChangedHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// HandleRoundFreezetimeChanged captures freeze time state changes.
// This is called when freeze time starts or ends.
func (h *FreezeTimeChangedHandlerBronze) HandleRoundFreezetimeChanged(
	e events.RoundFreezetimeChanged,
	tick int,
	gameTime float64,
) {
	// Determine the round number for this event
	eventRoundNum := h.currentRound

	// When freeze time starts, store the round number
	// When freeze time ends, use the stored round number from when it started
	if e.NewIsFreezetime {
		// Freeze time is starting
		h.freezeTimeActive = true
		h.freezeTimeStartRound = h.currentRound
		eventRoundNum = h.currentRound
	} else {
		// Freeze time is ending
		if h.freezeTimeActive {
			// Use the round number from when freeze time started
			eventRoundNum = h.freezeTimeStartRound
			h.freezeTimeActive = false
		} else {
			// Freeze time ended without being properly started (edge case)
			eventRoundNum = h.currentRound
		}
	}

	event := models.FreezeTimeChangedBronze{
		Tick:            tick,
		MatchID:         h.matchID,
		RoundNum:        eventRoundNum,
		RoundStartCount: h.roundStartCount,
		GameTime:        gameTime,
		RoundStartTick:  h.roundStartTick,
		OldIsFreezetime: e.OldIsFreezetime,
		NewIsFreezetime: e.NewIsFreezetime,
	}

	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event.RoundTimeFromFreezeStart = roundFromStart
	event.RoundTimeFromFreezeEnd = roundFromFreezeEnd
	event.RoundTimeFromFreezeEndSource = roundSource

	h.events = append(h.events, event)
}

// GetEvents returns all captured freeze time changed events.
func (h *FreezeTimeChangedHandlerBronze) GetEvents() []models.FreezeTimeChangedBronze {
	return h.events
}

// GetEventCount returns the number of captured events.
func (h *FreezeTimeChangedHandlerBronze) GetEventCount() int {
	return len(h.events)
}

// SetLastEventID attaches an event snapshot identifier to the most recently appended event.
func (h *FreezeTimeChangedHandlerBronze) SetLastEventID(eventID string) {
	if len(h.events) == 0 {
		return
	}
	h.events[len(h.events)-1].EventID = eventID
}

// Reset clears all events (for testing or reuse).
func (h *FreezeTimeChangedHandlerBronze) Reset() {
	h.events = h.events[:0]
	h.currentRound = 0
	h.roundStartTick = 0
	h.freezeTimeActive = false
	h.freezeTimeStartRound = 0
}
