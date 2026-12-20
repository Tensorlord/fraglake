package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

func TestFreezeTimeChanged_UsesStartRoundWhenFreezeEndsAfterRoundNumberChanges(t *testing.T) {
	handler := NewFreezeTimeChangedHandlerBronze("match-1", nil)
	handler.SetRoundNumber(5)
	handler.HandleRoundStart(1000)

	handler.HandleRoundFreezetimeChanged(events.RoundFreezetimeChanged{
		OldIsFreezetime: false,
		NewIsFreezetime: true,
	}, 1010, 1.5)

	// Simulate parser round context advancing before freeze-time end event arrives.
	handler.SetRoundNumber(6)
	handler.HandleRoundFreezetimeChanged(events.RoundFreezetimeChanged{
		OldIsFreezetime: true,
		NewIsFreezetime: false,
	}, 1100, 10.0)

	if got := handler.GetEventCount(); got != 2 {
		t.Fatalf("expected 2 freeze-time events, got %d", got)
	}

	startEvent := handler.GetEvents()[0]
	endEvent := handler.GetEvents()[1]

	if startEvent.RoundNum != 5 {
		t.Fatalf("expected freeze start event in round 5, got %d", startEvent.RoundNum)
	}
	if endEvent.RoundNum != 5 {
		t.Fatalf("expected freeze end event to keep round 5 context, got %d", endEvent.RoundNum)
	}
	if startEvent.RoundStartTick != 1000 || endEvent.RoundStartTick != 1000 {
		t.Fatalf("expected round_start_tick=1000 for both events, got %d and %d", startEvent.RoundStartTick, endEvent.RoundStartTick)
	}
	if startEvent.OldIsFreezetime || !startEvent.NewIsFreezetime {
		t.Fatalf("expected raw start transition false->true, got %v->%v", startEvent.OldIsFreezetime, startEvent.NewIsFreezetime)
	}
	if !endEvent.OldIsFreezetime || endEvent.NewIsFreezetime {
		t.Fatalf("expected raw end transition true->false, got %v->%v", endEvent.OldIsFreezetime, endEvent.NewIsFreezetime)
	}
	if startEvent.Tick != 1010 || startEvent.GameTime != 1.5 || endEvent.Tick != 1100 || endEvent.GameTime != 10.0 {
		t.Fatalf("unexpected tick/game time context: start=%d/%f end=%d/%f", startEvent.Tick, startEvent.GameTime, endEvent.Tick, endEvent.GameTime)
	}
	if startEvent.MatchID != "match-1" || endEvent.MatchID != "match-1" {
		t.Fatalf("expected match_id to be preserved, got %q/%q", startEvent.MatchID, endEvent.MatchID)
	}
	if startEvent.RoundTimeFromFreezeStart != nil || startEvent.RoundTimeFromFreezeEnd != nil || startEvent.RoundTimeFromFreezeEndSource != nil {
		t.Fatalf("expected nil start timing pointers without a clock")
	}
	if endEvent.RoundTimeFromFreezeStart != nil || endEvent.RoundTimeFromFreezeEnd != nil || endEvent.RoundTimeFromFreezeEndSource != nil {
		t.Fatalf("expected nil end timing pointers without a clock")
	}
}

func TestFreezeTimeChanged_EndWithoutActiveFreezeUsesCurrentRound(t *testing.T) {
	handler := NewFreezeTimeChangedHandlerBronze("match-1", nil)
	handler.SetRoundNumber(9)
	handler.HandleRoundStart(2000)

	handler.HandleRoundFreezetimeChanged(events.RoundFreezetimeChanged{
		OldIsFreezetime: true,
		NewIsFreezetime: false,
	}, 2050, 3.0)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 freeze-time event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.RoundNum != 9 {
		t.Fatalf("expected edge-case freeze end to use current round 9, got %d", event.RoundNum)
	}
	if event.OldIsFreezetime != true || event.NewIsFreezetime != false {
		t.Fatalf("expected raw bool transition true->false, got %v->%v", event.OldIsFreezetime, event.NewIsFreezetime)
	}
}

func TestFreezeTimeChanged_ResetClearsStateAndEvents(t *testing.T) {
	handler := NewFreezeTimeChangedHandlerBronze("match-1", nil)
	handler.SetRoundNumber(1)
	handler.HandleRoundStart(100)
	handler.HandleRoundFreezetimeChanged(events.RoundFreezetimeChanged{
		OldIsFreezetime: false,
		NewIsFreezetime: true,
	}, 110, 0.5)

	handler.Reset()

	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected no events after reset, got %d", got)
	}

	handler.SetRoundNumber(2)
	handler.HandleRoundStart(200)
	handler.HandleRoundFreezetimeChanged(events.RoundFreezetimeChanged{
		OldIsFreezetime: true,
		NewIsFreezetime: false,
	}, 220, 2.0)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected fresh state after reset with one event, got %d", got)
	}
	if handler.GetEvents()[0].RoundNum != 2 {
		t.Fatalf("expected new event to use round 2 after reset, got %d", handler.GetEvents()[0].RoundNum)
	}
}
