package bronze_handlers

import (
	"testing"

	"github.com/golang/geo/r3"
	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	st "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/sendtables"
)

type teamStateEntityStub struct {
	id       int
	serial   int
	intProps map[string]int32
	strProps map[string]string
}

func (e *teamStateEntityStub) ServerClass() st.ServerClass                    { return nil }
func (e *teamStateEntityStub) ID() int                                        { return e.id }
func (e *teamStateEntityStub) SerialNum() int                                 { return e.serial }
func (e *teamStateEntityStub) Properties() []st.Property                      { return nil }
func (e *teamStateEntityStub) Property(string) st.Property                    { return nil }
func (e *teamStateEntityStub) BindProperty(string, any, st.PropertyValueType) {}
func (e *teamStateEntityStub) PropertyValue(name string) (st.PropertyValue, bool) {
	if v, ok := e.intProps[name]; ok {
		return st.PropertyValue{Any: v}, true
	}
	if v, ok := e.strProps[name]; ok {
		return st.PropertyValue{Any: v}, true
	}
	return st.PropertyValue{}, false
}
func (e *teamStateEntityStub) PropertyValueMust(name string) st.PropertyValue {
	if v, ok := e.PropertyValue(name); ok {
		return v
	}
	return st.PropertyValue{}
}
func (e *teamStateEntityStub) Position() r3.Vector              { return r3.Vector{} }
func (e *teamStateEntityStub) OnPositionUpdate(func(r3.Vector)) {}
func (e *teamStateEntityStub) OnDestroy(func())                 {}
func (e *teamStateEntityStub) Destroy()                         {}
func (e *teamStateEntityStub) OnCreateFinished(func())          {}

func newTeamStateWithScoreAndClan(team common.Team, score int, clan string) *common.TeamState {
	ts := common.NewTeamState(team, func(common.Team) []*common.Player { return nil }, nil)
	ts.Entity = &teamStateEntityStub{
		intProps: map[string]int32{
			"m_iScore": int32(score),
		},
		strProps: map[string]string{
			"m_szClanTeamname": clan,
		},
	}
	return &ts
}

type gameStateStub struct {
	ct *common.TeamState
	t  *common.TeamState
}

func (g *gameStateStub) IngameTick() int { return 0 }
func (g *gameStateStub) Team(team common.Team) *common.TeamState {
	if team == common.TeamCounterTerrorists {
		return g.ct
	}
	if team == common.TeamTerrorists {
		return g.t
	}
	return nil
}
func (g *gameStateStub) TeamCounterTerrorists() *common.TeamState              { return g.ct }
func (g *gameStateStub) TeamTerrorists() *common.TeamState                     { return g.t }
func (g *gameStateStub) Participants() dem.Participants                        { return nil }
func (g *gameStateStub) Rules() dem.GameRules                                  { return nil }
func (g *gameStateStub) Hostages() []*common.Hostage                           { return nil }
func (g *gameStateStub) GrenadeProjectiles() map[int]*common.GrenadeProjectile { return nil }
func (g *gameStateStub) Infernos() map[int]*common.Inferno                     { return nil }
func (g *gameStateStub) Weapons() map[int]*common.Equipment                    { return nil }
func (g *gameStateStub) Entities() map[int]st.Entity                           { return nil }
func (g *gameStateStub) Bomb() *common.Bomb                                    { return nil }
func (g *gameStateStub) TotalRoundsPlayed() int                                { return 0 }
func (g *gameStateStub) GamePhase() common.GamePhase                           { return common.GamePhaseInit }
func (g *gameStateStub) IsWarmupPeriod() bool                                  { return false }
func (g *gameStateStub) IsFreezetimePeriod() bool                              { return false }
func (g *gameStateStub) IsMatchStarted() bool                                  { return true }
func (g *gameStateStub) OvertimeCount() int                                    { return 0 }
func (g *gameStateStub) EntityByHandle(uint64) st.Entity                       { return nil }

var _ dem.GameState = (*gameStateStub)(nil)

func TestHandleRoundEnd_UsesGameStateScoresAndStoresRawWinnerReason(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")
	handler.SetRoundNumber(6)
	handler.HandleRoundStart(events.RoundStart{Objective: " defuse "}, 1200)

	ctTeam := newTeamStateWithScoreAndClan(common.TeamCounterTerrorists, 9, "CT-Alpha")
	tTeam := newTeamStateWithScoreAndClan(common.TeamTerrorists, 7, "T-Bravo")
	gs := &gameStateStub{ct: ctTeam, t: tTeam}

	handler.HandleRoundEnd(events.RoundEnd{
		Winner: common.TeamCounterTerrorists,
		Reason: events.RoundEndReasonBombDefused,
	}, 1400, gs)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 round summary, got %d", got)
	}

	summary := handler.GetEvents()[0]
	if summary.StartTick != 1200 || summary.EndTick != 1400 {
		t.Fatalf("unexpected start/end ticks: start=%d end=%d", summary.StartTick, summary.EndTick)
	}
	if summary.MatchID != "match-1" || summary.RoundNum != 6 {
		t.Fatalf("unexpected match/round context: match=%q round=%d", summary.MatchID, summary.RoundNum)
	}
	if summary.Objective != " defuse " {
		t.Fatalf("expected raw objective to be preserved, got %q", summary.Objective)
	}
	if summary.WinnerTeam != common.TeamCounterTerrorists {
		t.Fatalf("expected raw winner enum %v, got %v", common.TeamCounterTerrorists, summary.WinnerTeam)
	}
	if summary.RoundEndReason != events.RoundEndReasonBombDefused {
		t.Fatalf("expected raw reason enum %v, got %v", events.RoundEndReasonBombDefused, summary.RoundEndReason)
	}
	if summary.CTScore != 9 || summary.TScore != 7 {
		t.Fatalf("unexpected scores ct=%d t=%d", summary.CTScore, summary.TScore)
	}
	if summary.CTClanName != "CT-Alpha" || summary.TClanName != "T-Bravo" {
		t.Fatalf("unexpected clan names ct=%q t=%q", summary.CTClanName, summary.TClanName)
	}
}

func TestHandleRoundStart_InitializesPendingSummaryWithRawObjective(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")
	handler.SetRoundNumber(12)

	handler.HandleRoundStart(events.RoundStart{Objective: "  raw objective  "}, 2400)

	summaries := handler.GetRoundSummaries()
	if len(summaries) != 1 {
		t.Fatalf("expected 1 pending round summary, got %d", len(summaries))
	}

	summary := summaries[0]
	if summary.MatchID != "match-1" || summary.RoundNum != 12 {
		t.Fatalf("unexpected pending summary context: match=%q round=%d", summary.MatchID, summary.RoundNum)
	}
	if summary.StartTick != 2400 || summary.EndTick != 0 {
		t.Fatalf("expected pending start/end ticks 2400/0, got %d/%d", summary.StartTick, summary.EndTick)
	}
	if summary.Objective != "  raw objective  " {
		t.Fatalf("expected raw objective to be preserved, got %q", summary.Objective)
	}
}

func TestHandleRoundEnd_MissingGameStateFallsBackToWinnerLoserStates(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")
	handler.SetRoundNumber(4)
	handler.HandleRoundStart(events.RoundStart{Objective: "bomb"}, 800)

	winnerState := newTeamStateWithScoreAndClan(common.TeamTerrorists, 11, "T-Gamma")
	loserState := newTeamStateWithScoreAndClan(common.TeamCounterTerrorists, 10, "CT-Delta")

	handler.HandleRoundEnd(events.RoundEnd{
		Winner:      common.TeamTerrorists,
		Reason:      events.RoundEndReasonTargetBombed,
		WinnerState: winnerState,
		LoserState:  loserState,
	}, 920, nil)

	summary := handler.GetEvents()[0]
	if summary.TScore != 11 || summary.CTScore != 10 {
		t.Fatalf("expected fallback scores t=11 ct=10, got t=%d ct=%d", summary.TScore, summary.CTScore)
	}
	if summary.TClanName != "T-Gamma" || summary.CTClanName != "CT-Delta" {
		t.Fatalf("expected fallback clan names T-Gamma/CT-Delta, got %q/%q", summary.TClanName, summary.CTClanName)
	}
}

func TestHandleRoundEnd_MissingGameStateFallsBackForCTWinner(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")
	handler.SetRoundNumber(5)
	handler.HandleRoundStart(events.RoundStart{Objective: "hostage"}, 1000)

	winnerState := newTeamStateWithScoreAndClan(common.TeamCounterTerrorists, 12, "CT-Echo")
	loserState := newTeamStateWithScoreAndClan(common.TeamTerrorists, 8, "T-Foxtrot")

	handler.HandleRoundEnd(events.RoundEnd{
		Winner:      common.TeamCounterTerrorists,
		Reason:      events.RoundEndReasonCTWin,
		WinnerState: winnerState,
		LoserState:  loserState,
	}, 1120, nil)

	summary := handler.GetEvents()[0]
	if summary.CTScore != 12 || summary.TScore != 8 {
		t.Fatalf("expected fallback scores ct=12 t=8, got ct=%d t=%d", summary.CTScore, summary.TScore)
	}
	if summary.CTClanName != "CT-Echo" || summary.TClanName != "T-Foxtrot" {
		t.Fatalf("expected fallback clan names CT-Echo/T-Foxtrot, got %q/%q", summary.CTClanName, summary.TClanName)
	}
}

func TestGetRoundSummaries_PreservesRoundStartOrder(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")

	handler.SetRoundNumber(1)
	handler.HandleRoundStart(events.RoundStart{Objective: "A"}, 100)
	handler.SetRoundNumber(2)
	handler.HandleRoundStart(events.RoundStart{Objective: "B"}, 200)

	handler.SetRoundNumber(2)
	handler.HandleRoundEnd(events.RoundEnd{Winner: common.TeamTerrorists, Reason: events.RoundEndReasonTerroristsWin}, 260, nil)
	handler.SetRoundNumber(1)
	handler.HandleRoundEnd(events.RoundEnd{Winner: common.TeamCounterTerrorists, Reason: events.RoundEndReasonCTWin}, 180, nil)

	summaries := handler.GetRoundSummaries()
	if len(summaries) != 2 {
		t.Fatalf("expected 2 summaries, got %d", len(summaries))
	}
	if summaries[0].RoundNum != 1 || summaries[1].RoundNum != 2 {
		t.Fatalf("expected round order [1,2], got [%d,%d]", summaries[0].RoundNum, summaries[1].RoundNum)
	}
}

func TestRoundEventHandler_ResetClearsState(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")
	handler.SetRoundNumber(1)
	handler.HandleRoundStart(events.RoundStart{Objective: "A"}, 100)
	handler.HandleRoundEnd(events.RoundEnd{Winner: common.TeamCounterTerrorists, Reason: events.RoundEndReasonCTWin}, 170, nil)

	handler.Reset()

	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected no events after reset, got %d", got)
	}
	if len(handler.GetEvents()) != 0 {
		t.Fatalf("expected no summaries after reset")
	}
}

func TestRoundEventHandler_IgnoreRoundEndWhenRoundNotStarted(t *testing.T) {
	handler := NewRoundEventHandlerBronze("match-1")
	handler.SetRoundNumber(3)

	handler.HandleRoundEnd(events.RoundEnd{
		Winner: common.TeamCounterTerrorists,
		Reason: events.RoundEndReasonCTWin,
	}, 1000, nil)

	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected no events without matching round start, got %d", got)
	}
}
