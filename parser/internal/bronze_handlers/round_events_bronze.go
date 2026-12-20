package bronze_handlers

import (
	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

// RoundEventHandlerBronze tracks round lifecycle and metadata (bronze layer - raw data only).
// This handler stores raw enum codes, raw values (no sanitization), and raw tick values.
// All transformations (duration calculations, enum conversions, sanitization) are moved to silver layer.
type RoundEventHandlerBronze struct {
	matchID         string
	roundNum        int // Current round number (set via SetRoundNumber)
	roundStartCount int
	events          []models.RoundEventBronze

	// State tracking for round lifecycle
	roundStates map[int]*roundStateBronze
	roundOrder  []int
}

// roundStateBronze tracks state for a single round (bronze layer).
type roundStateBronze struct {
	startTick int
	startTime float64
	summary   models.RoundEventBronze
	isStarted bool
}

// NewRoundEventHandlerBronze creates a round handler bound to the supplied match identifier (bronze layer).
func NewRoundEventHandlerBronze(matchID string) *RoundEventHandlerBronze {
	return &RoundEventHandlerBronze{
		matchID:     matchID,
		events:      make([]models.RoundEventBronze, 0, 64),
		roundStates: make(map[int]*roundStateBronze),
		roundOrder:  make([]int, 0, 64),
	}
}

// HandleRoundStart captures a round start event (bronze layer).
// REMOVED: Time limit sanitization - now stores raw negative values
// REMOVED: Objective string trimming - now stores raw string
// FIXED: Now uses roundNum from SetRoundNumber() instead of calculating independently
func (h *RoundEventHandlerBronze) HandleRoundStart(e events.RoundStart, tick int) {
	// Use stored round number (set via SetRoundNumber) instead of calculating
	roundNum := h.roundNum

	// Create round summary with raw data
	summary := models.RoundEventBronze{
		MatchID:         h.matchID,
		RoundNum:        roundNum,
		RoundStartCount: h.roundStartCount,
		StartTick:       tick,
		EndTick:         0,           // Will be set on round end
		Objective:       e.Objective, // Store raw string (not trimmed)
	}

	// Create round state
	state := &roundStateBronze{
		startTick: tick,
		startTime: 0.0, // Will be resolved if needed
		summary:   summary,
		isStarted: true,
	}

	h.roundStates[roundNum] = state
	h.roundOrder = append(h.roundOrder, roundNum)
}

// SetRoundNumber updates the round context for round events.
// This ensures consistency with other event handlers.
func (h *RoundEventHandlerBronze) SetRoundNumber(roundNum int) {
	h.roundNum = roundNum
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *RoundEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// HandleRoundEnd captures a round end event (bronze layer).
// REMOVED: Duration calculation - now stores separate start/end ticks
// REMOVED: Team enum → string conversions - now stores raw enum codes
// FIXED: Proper score tracking for both CT and T teams
// FIXED: Now uses stored roundNum instead of calculating
func (h *RoundEventHandlerBronze) HandleRoundEnd(e events.RoundEnd, tick int, gs dem.GameState) {
	// Use stored round number instead of calculating
	if h.roundNum == 0 {
		return
	}

	state, exists := h.roundStates[h.roundNum]
	if !exists {
		return
	}

	// Update summary with end information
	state.summary.EndTick = tick

	// Get scores and clan names from both teams using game state
	// This ensures we capture both CT and T scores correctly regardless of winner
	if gs != nil {
		if ctTeam := gs.TeamCounterTerrorists(); ctTeam != nil {
			state.summary.CTScore = ctTeam.Score()
			state.summary.CTClanName = ctTeam.ClanName()
		}
		if tTeam := gs.TeamTerrorists(); tTeam != nil {
			state.summary.TScore = tTeam.Score()
			state.summary.TClanName = tTeam.ClanName()
		}
	} else {
		// Fallback: try to use team states from event (less reliable)
		if e.WinnerState != nil && e.LoserState != nil {
			// Determine which team won
			if e.Winner == 3 { // TeamCounterTerrorists = 3
				state.summary.CTScore = e.WinnerState.Score()
				state.summary.CTClanName = e.WinnerState.ClanName()
				state.summary.TScore = e.LoserState.Score()
				state.summary.TClanName = e.LoserState.ClanName()
			} else if e.Winner == 2 { // TeamTerrorists = 2
				state.summary.TScore = e.WinnerState.Score()
				state.summary.TClanName = e.WinnerState.ClanName()
				state.summary.CTScore = e.LoserState.Score()
				state.summary.CTClanName = e.LoserState.ClanName()
			}
		}
	}

	// Store raw winner team enum value instead of string
	state.summary.WinnerTeam = e.Winner

	// Store raw round end reason enum value
	state.summary.RoundEndReason = e.Reason
}

// HandleRoundMVPAnnouncement captures an MVP announcement (bronze layer).
// REMOVED: MVP reason enum → string conversion - now stores raw enum code
func (h *RoundEventHandlerBronze) HandleRoundMVPAnnouncement(e events.RoundMVPAnnouncement) {
	// Use stored round number instead of calculating
	if h.roundNum == 0 {
		return
	}

	// MVP fields removed - they were stored separately but no longer needed
	if _, exists := h.roundStates[h.roundNum]; !exists {
		return
	}
}

// GetRoundSummaries returns recorded round summaries.
func (h *RoundEventHandlerBronze) GetRoundSummaries() []models.RoundEventBronze {
	summaries := make([]models.RoundEventBronze, 0, len(h.roundOrder))
	for _, roundNum := range h.roundOrder {
		if state, exists := h.roundStates[roundNum]; exists {
			summaries = append(summaries, state.summary)
		}
	}
	return summaries
}

// GetEvents returns all round events (same as summaries for backward compatibility).
func (h *RoundEventHandlerBronze) GetEvents() []models.RoundEventBronze {
	return h.GetRoundSummaries()
}

// GetEventCount returns the number of round events captured.
func (h *RoundEventHandlerBronze) GetEventCount() int {
	return len(h.roundStates)
}

// SetCurrentRoundEventID attaches an event snapshot identifier to the current round summary.
func (h *RoundEventHandlerBronze) SetCurrentRoundEventID(eventID string) {
	if h.roundNum == 0 {
		return
	}
	if state, exists := h.roundStates[h.roundNum]; exists {
		state.summary.EventID = eventID
	}
}

// Reset clears captured events and state.
func (h *RoundEventHandlerBronze) Reset() {
	h.events = h.events[:0]
	h.roundStates = make(map[int]*roundStateBronze)
	h.roundOrder = h.roundOrder[:0]
}

// Helper functions to convert enums to int32 (removed transformations)
