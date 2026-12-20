package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

func TestGameFlow_HandleGamePhaseChanged_CapturesRawEnumAndContext(t *testing.T) {
	handler := NewGameFlowEventHandlerBronze("match-1", nil)
	handler.HandleRoundStart(500)

	handler.HandleGamePhaseChanged(events.GamePhaseChanged{
		OldGamePhase: common.GamePhaseInit,
		NewGamePhase: common.GamePhaseStartGamePhase,
	}, 620, 12.5)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 game-flow event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.Tick != 620 || event.MatchID != "match-1" || event.GameTime != 12.5 {
		t.Fatalf("unexpected event context: tick=%d match=%q game_time=%f", event.Tick, event.MatchID, event.GameTime)
	}
	if event.EventType != "phase_change" {
		t.Fatalf("expected event type phase_change, got %q", event.EventType)
	}
	if event.RoundNum != nil {
		t.Fatalf("phase change should not be round-specific, got round_num=%v", *event.RoundNum)
	}
	if event.RoundStartTick == nil || *event.RoundStartTick != 500 {
		t.Fatalf("expected round start tick pointer to 500, got %v", event.RoundStartTick)
	}
	if event.PreviousPhase != common.GamePhaseInit || event.NewPhase != common.GamePhaseStartGamePhase {
		t.Fatalf("unexpected phase enums old=%v new=%v", event.PreviousPhase, event.NewPhase)
	}
	if event.OldTeam != 0 || event.NewTeam != 0 {
		t.Fatalf("expected team fields to remain unset (0), got old=%v new=%v", event.OldTeam, event.NewTeam)
	}
	if event.FreezeStartTick != 0 || event.FreezeEndTick != 0 {
		t.Fatalf("expected freeze ticks to remain unset, got start=%d end=%d", event.FreezeStartTick, event.FreezeEndTick)
	}
	if event.RoundTimeFromFreezeStart != nil || event.RoundTimeFromFreezeEnd != nil || event.RoundTimeFromFreezeEndSource != nil {
		t.Fatalf("expected nil round timing pointers without a clock")
	}
}

func TestGameFlow_HandleTeamSideSwitch_CapturesRoundContext(t *testing.T) {
	handler := NewGameFlowEventHandlerBronze("match-1", nil)
	handler.HandleRoundStart(900)

	handler.HandleTeamSideSwitch(events.TeamSideSwitch{}, 980, 30.0, 16)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 game-flow event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.Tick != 980 || event.MatchID != "match-1" || event.GameTime != 30.0 {
		t.Fatalf("unexpected event context: tick=%d match=%q game_time=%f", event.Tick, event.MatchID, event.GameTime)
	}
	if event.EventType != "side_switch" {
		t.Fatalf("expected event type side_switch, got %q", event.EventType)
	}
	if event.RoundNum == nil || *event.RoundNum != 16 {
		t.Fatalf("expected round_num=16, got %v", event.RoundNum)
	}
	if event.RoundStartTick == nil || *event.RoundStartTick != 900 {
		t.Fatalf("expected round start tick pointer to 900, got %v", event.RoundStartTick)
	}
	if event.PreviousPhase != 0 || event.NewPhase != 0 {
		t.Fatalf("expected phase fields to be unset (0), got old=%v new=%v", event.PreviousPhase, event.NewPhase)
	}
	if event.OldTeam != 0 || event.NewTeam != 0 {
		t.Fatalf("expected team fields to be unset (0), got old=%v new=%v", event.OldTeam, event.NewTeam)
	}
	if event.FreezeStartTick != 0 || event.FreezeEndTick != 0 {
		t.Fatalf("expected freeze ticks to remain unset, got start=%d end=%d", event.FreezeStartTick, event.FreezeEndTick)
	}
	if event.RoundTimeFromFreezeStart != nil || event.RoundTimeFromFreezeEnd != nil || event.RoundTimeFromFreezeEndSource != nil {
		t.Fatalf("expected nil round timing pointers without a clock")
	}
}

func TestGameFlow_HandleRoundFreezetimeEnd_CapturesFreezeWindow(t *testing.T) {
	handler := NewGameFlowEventHandlerBronze("match-1", nil)
	handler.HandleRoundStart(1000)

	handler.HandleRoundFreezetimeEnd(1150, 45.5, 8)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 game-flow event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.Tick != 1150 || event.MatchID != "match-1" || event.GameTime != 45.5 {
		t.Fatalf("unexpected event context: tick=%d match=%q game_time=%f", event.Tick, event.MatchID, event.GameTime)
	}
	if event.EventType != "freeze_time" {
		t.Fatalf("expected event type freeze_time, got %q", event.EventType)
	}
	if event.RoundNum == nil || *event.RoundNum != 8 {
		t.Fatalf("expected round_num=8, got %v", event.RoundNum)
	}
	if event.RoundStartTick == nil || *event.RoundStartTick != 1000 {
		t.Fatalf("expected round start tick pointer to 1000, got %v", event.RoundStartTick)
	}
	if event.FreezeStartTick != 1000 || event.FreezeEndTick != 1150 {
		t.Fatalf("expected freeze window [1000,1150], got [%d,%d]", event.FreezeStartTick, event.FreezeEndTick)
	}
	if event.PreviousPhase != 0 || event.NewPhase != 0 || event.OldTeam != 0 || event.NewTeam != 0 {
		t.Fatalf("expected phase/team fields to be unset, got phases=%v/%v teams=%v/%v", event.PreviousPhase, event.NewPhase, event.OldTeam, event.NewTeam)
	}
	if event.RoundTimeFromFreezeStart != nil || event.RoundTimeFromFreezeEnd != nil || event.RoundTimeFromFreezeEndSource != nil {
		t.Fatalf("expected nil round timing pointers without a clock")
	}
}

func TestGameFlow_ResetClearsCapturedEvents(t *testing.T) {
	handler := NewGameFlowEventHandlerBronze("match-1", nil)
	handler.HandleRoundStart(100)
	handler.HandleGamePhaseChanged(events.GamePhaseChanged{
		OldGamePhase: common.GamePhaseInit,
		NewGamePhase: common.GamePhasePregame,
	}, 120, 1.0)

	handler.Reset()

	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected no events after reset, got %d", got)
	}
	if len(handler.GetEvents()) != 0 {
		t.Fatalf("expected empty events after reset")
	}
}
