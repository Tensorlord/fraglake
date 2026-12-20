package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

func TestBombLifecycle_AttemptLinkingTicksPlantPropagationAndRawSites(t *testing.T) {
	handler := NewBombEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(12)
	handler.HandleRoundStart(900)

	planter := testBombPlayer(76561198000000001, "Planter", common.TeamTerrorists)
	defuser := testBombPlayer(76561198000000002, "Defuser", common.TeamCounterTerrorists)
	remaining := 31.5
	sincePlant := 3.25

	handler.HandlePlantBegin(planter, 1000, 0, false, nil, nil, "T Clan")
	handler.HandlePlanted(
		events.BombPlanted{BombEvent: events.BombEvent{Player: planter, Site: events.BombsiteA}},
		1024,
		12.0,
		12.0,
		true,
		&remaining,
		&sincePlant,
		models.Position{X: 1, Y: 2, Z: 3},
		"T Clan",
	)
	handler.HandleDefuseStart(defuser, 1100, 0, true, 1024, &remaining, &sincePlant, "CT Clan")
	handler.HandleDefuseAborted(defuser, 1110, true, 1024, "CT Clan")
	handler.HandleDefuseStart(defuser, 1120, 0, true, 1024, &remaining, &sincePlant, "CT Clan")
	handler.HandleDefused(
		events.BombDefused{BombEvent: events.BombEvent{Player: defuser, Site: events.BombsiteB}},
		1140,
		25.0,
		25.0,
		true,
		1024,
		&remaining,
		&sincePlant,
		models.Position{X: 4, Y: 5, Z: 6},
		"CT Clan",
	)

	gotEvents := handler.GetEvents()
	if got := len(gotEvents); got != 6 {
		t.Fatalf("expected 6 lifecycle events, got %d: %#v", got, gotEvents)
	}

	wantTypes := []string{"plant_start", "plant", "defuse_start", "defuse_aborted", "defuse_start", "defuse"}
	for i, want := range wantTypes {
		if gotEvents[i].EventType != want {
			t.Fatalf("event[%d] type = %q, want %q", i, gotEvents[i].EventType, want)
		}
		if gotEvents[i].MatchID != "test-match" || gotEvents[i].RoundNum != 12 || gotEvents[i].RoundStartTick != 900 {
			t.Fatalf("event[%d] context mismatch: %+v", i, gotEvents[i])
		}
	}

	attemptID := requireBombAttemptID(t, gotEvents[0])
	for i := range gotEvents {
		if got := requireBombAttemptID(t, gotEvents[i]); got != attemptID {
			t.Fatalf("event[%d] attempt id = %q, want shared %q", i, got, attemptID)
		}
	}

	assertBombTicks(t, gotEvents[0], 1000, nil)
	assertBombTicks(t, gotEvents[1], 1000, intPtr(1024))
	assertBombTicks(t, gotEvents[2], 1100, nil)
	assertBombTicks(t, gotEvents[3], 1100, intPtr(1110))
	assertBombTicks(t, gotEvents[4], 1120, nil)
	assertBombTicks(t, gotEvents[5], 1120, intPtr(1140))

	assertOptionalInt(t, "plant bomb tick", gotEvents[1].BombPlantTick, 1024)
	assertOptionalInt(t, "defuse_start bomb tick", gotEvents[2].BombPlantTick, 1024)
	assertOptionalInt(t, "defuse_aborted bomb tick", gotEvents[3].BombPlantTick, 1024)
	assertOptionalInt(t, "defuse bomb tick", gotEvents[5].BombPlantTick, 1024)

	if gotEvents[1].BombSiteCode != int32(events.BombsiteA) {
		t.Fatalf("plant site code = %d, want %d", gotEvents[1].BombSiteCode, events.BombsiteA)
	}
	if gotEvents[5].BombSiteCode != int32(events.BombsiteB) {
		t.Fatalf("defuse site code = %d, want %d", gotEvents[5].BombSiteCode, events.BombsiteB)
	}
	if gotEvents[1].Position != (models.Position{X: 1, Y: 2, Z: 3}) {
		t.Fatalf("plant position = %+v", gotEvents[1].Position)
	}
	if gotEvents[5].Position != (models.Position{X: 4, Y: 5, Z: 6}) {
		t.Fatalf("defuse position = %+v", gotEvents[5].Position)
	}
	assertBombPlayer(t, gotEvents[0], planter, "T Clan")
	assertBombPlayer(t, gotEvents[5], defuser, "CT Clan")
}

func TestBombPlantAbortAndReset_EndsAttemptAndStartsFresh(t *testing.T) {
	handler := NewBombEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(5)
	player := testBombPlayer(76561198000000003, "Planter", common.TeamTerrorists)

	handler.HandlePlantBegin(player, 200, 0, false, nil, nil, "T Clan")
	handler.HandlePlantAborted(player, 215, "T Clan")
	handler.HandlePlantBegin(player, 300, 0, false, nil, nil, "T Clan")
	handler.HandlePlanted(
		events.BombPlanted{BombEvent: events.BombEvent{Player: player, Site: events.BombsiteB}},
		330,
		0,
		0,
		true,
		nil,
		nil,
		models.Position{X: 7, Y: 8, Z: 9},
		"T Clan",
	)

	gotEvents := handler.GetEvents()
	if got := len(gotEvents); got != 4 {
		t.Fatalf("expected 4 events, got %d", got)
	}
	firstAttempt := requireBombAttemptID(t, gotEvents[0])
	if got := requireBombAttemptID(t, gotEvents[1]); got != firstAttempt {
		t.Fatalf("abort attempt id = %q, want %q", got, firstAttempt)
	}
	secondAttempt := requireBombAttemptID(t, gotEvents[2])
	if secondAttempt == firstAttempt {
		t.Fatalf("new plant attempt reused aborted attempt id %q", firstAttempt)
	}
	if got := requireBombAttemptID(t, gotEvents[3]); got != secondAttempt {
		t.Fatalf("completed plant attempt id = %q, want %q", got, secondAttempt)
	}
	assertBombTicks(t, gotEvents[1], 200, intPtr(215))
	if gotEvents[1].BombSiteCode != 0 {
		t.Fatalf("plant_aborted site code = %d, want raw unknown 0", gotEvents[1].BombSiteCode)
	}

	handler.Reset()
	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected reset to clear events, got %d", got)
	}
	handler.HandlePlanted(
		events.BombPlanted{BombEvent: events.BombEvent{Player: player, Site: events.BombsiteA}},
		400,
		0,
		0,
		true,
		nil,
		nil,
		models.Position{},
		"T Clan",
	)
	afterReset := handler.GetEvents()
	if got := len(afterReset); got != 1 {
		t.Fatalf("expected one event after reset, got %d", got)
	}
	resetAttempt := requireBombAttemptID(t, afterReset[0])
	if resetAttempt == firstAttempt || resetAttempt == secondAttempt {
		t.Fatalf("reset did not clear attempt state; got reused attempt id %q", resetAttempt)
	}
	assertBombTicks(t, afterReset[0], 400, intPtr(400))
}

func TestBombTerminalAndCarryEvents_TableDriven(t *testing.T) {
	player := testBombPlayer(76561198000000004, "Carrier", common.TeamTerrorists)
	bombPlantTick := 1024
	remaining := 12.5
	sincePlant := 28.5

	tests := []struct {
		name         string
		call         func(*BombEventHandlerBronze)
		wantType     string
		wantPlayer   *common.Player
		wantPosition models.Position
		wantSiteCode int32
		wantPlant    *int
	}{
		{
			name: "pickup preserves player and plant tick",
			call: func(h *BombEventHandlerBronze) {
				h.HandlePickup(events.BombPickup{Player: player}, 1200, 30, 0, true, bombPlantTick, &remaining, &sincePlant, models.Position{X: 10, Y: 20, Z: 30}, "T Clan")
			},
			wantType:     "pickup",
			wantPlayer:   player,
			wantPosition: models.Position{X: 10, Y: 20, Z: 30},
			wantPlant:    &bombPlantTick,
		},
		{
			name: "drop tolerates nil player",
			call: func(h *BombEventHandlerBronze) {
				h.HandleDropped(events.BombDropped{Player: nil}, 1210, 31, 0, true, bombPlantTick, &remaining, &sincePlant, models.Position{X: 11, Y: 21, Z: 31}, "T Clan")
			},
			wantType:     "drop",
			wantPosition: models.Position{X: 11, Y: 21, Z: 31},
			wantPlant:    &bombPlantTick,
		},
		{
			name: "explode preserves raw site and nil player",
			call: func(h *BombEventHandlerBronze) {
				h.HandleExplode(events.BombExplode{BombEvent: events.BombEvent{Player: nil, Site: events.BombsiteB}}, 1220, 32, 0, true, bombPlantTick, &remaining, &sincePlant, models.Position{X: 12, Y: 22, Z: 32}, "")
			},
			wantType:     "explode",
			wantPosition: models.Position{X: 12, Y: 22, Z: 32},
			wantSiteCode: int32(events.BombsiteB),
			wantPlant:    &bombPlantTick,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := NewBombEventHandlerBronze("test-match", nil, nil)
			handler.SetRoundNumber(6)
			handler.HandleRoundStart(1000)

			tt.call(handler)

			if got := handler.GetEventCount(); got != 1 {
				t.Fatalf("expected one event, got %d", got)
			}
			event := handler.GetEvents()[0]
			if event.EventType != tt.wantType {
				t.Fatalf("event type = %q, want %q", event.EventType, tt.wantType)
			}
			if event.Position != tt.wantPosition {
				t.Fatalf("position = %+v, want %+v", event.Position, tt.wantPosition)
			}
			if event.BombSiteCode != tt.wantSiteCode {
				t.Fatalf("site code = %d, want %d", event.BombSiteCode, tt.wantSiteCode)
			}
			if tt.wantPlant == nil {
				if event.BombPlantTick != nil {
					t.Fatalf("bomb plant tick = %v, want nil", event.BombPlantTick)
				}
			} else {
				assertOptionalInt(t, "bomb plant tick", event.BombPlantTick, *tt.wantPlant)
			}
			if tt.wantPlayer == nil {
				if event.PlayerSteamID != nil || event.PlayerName != "" || event.PlayerTeam != common.TeamUnassigned {
					t.Fatalf("nil player fields not zero-valued: %+v", event)
				}
			} else {
				assertBombPlayer(t, event, tt.wantPlayer, "T Clan")
			}
			if event.BombTimeRemaining == nil || *event.BombTimeRemaining != remaining {
				t.Fatalf("bomb time remaining = %v, want %v", event.BombTimeRemaining, remaining)
			}
			if event.BombTimeSincePlant == nil || *event.BombTimeSincePlant != sincePlant {
				t.Fatalf("bomb time since plant = %v, want %v", event.BombTimeSincePlant, sincePlant)
			}
		})
	}
}

func TestBombHandlers_NilSafetyAndRoundContext_TableDriven(t *testing.T) {
	player := testBombPlayer(76561198000000005, "Player", common.TeamTerrorists)

	t.Run("skip all practical events without positive round context", func(t *testing.T) {
		handler := NewBombEventHandlerBronze("test-match", nil, nil)
		invokeAllBombHandlers(handler, player)

		if got := handler.GetEventCount(); got != 0 {
			t.Fatalf("expected no bomb events without positive round context, got %d: %#v", got, handler.GetEvents())
		}
	})

	tests := []struct {
		name      string
		exec      func(*BombEventHandlerBronze)
		wantCount int
		assert    func(*testing.T, []models.BombEventBronze)
	}{
		{
			name: "plant_begin_nil_player_skips_event",
			exec: func(h *BombEventHandlerBronze) {
				h.HandlePlantBegin(nil, 100, 0, false, nil, nil, "")
			},
			wantCount: 0,
		},
		{
			name: "plant_aborted_nil_player_records_empty_player_fields",
			exec: func(h *BombEventHandlerBronze) {
				h.HandlePlantAborted(nil, 110, "")
			},
			wantCount: 1,
			assert: func(t *testing.T, ev []models.BombEventBronze) {
				if ev[0].PlayerSteamID != nil || ev[0].PlayerName != "" || ev[0].PlayerTeam != common.TeamUnassigned {
					t.Fatalf("unexpected nil-player fields: %+v", ev[0])
				}
			},
		},
		{
			name: "planted_nil_player_creates_event",
			exec: func(h *BombEventHandlerBronze) {
				h.HandlePlanted(events.BombPlanted{BombEvent: events.BombEvent{Player: nil, Site: events.BombsiteA}}, 120, 0, 0, true, nil, nil, models.Position{}, "")
			},
			wantCount: 1,
			assert: func(t *testing.T, ev []models.BombEventBronze) {
				if ev[0].PlayerSteamID != nil {
					t.Fatalf("expected nil player steam id, got %v", ev[0].PlayerSteamID)
				}
				if ev[0].BombSiteCode != int32(events.BombsiteA) {
					t.Fatalf("expected raw site A code, got %d", ev[0].BombSiteCode)
				}
			},
		},
		{
			name: "defuse_start_nil_player_skips_event",
			exec: func(h *BombEventHandlerBronze) {
				h.HandleDefuseStart(nil, 130, 0, true, 120, nil, nil, "")
			},
			wantCount: 0,
		},
		{
			name: "defuse_aborted_nil_player_records_empty_player_fields",
			exec: func(h *BombEventHandlerBronze) {
				h.HandleDefuseAborted(nil, 140, true, 120, "")
			},
			wantCount: 1,
			assert: func(t *testing.T, ev []models.BombEventBronze) {
				if ev[0].PlayerSteamID != nil || ev[0].PlayerName != "" || ev[0].PlayerTeam != common.TeamUnassigned {
					t.Fatalf("unexpected nil-player fields: %+v", ev[0])
				}
				assertOptionalInt(t, "defuse_aborted bomb tick", ev[0].BombPlantTick, 120)
			},
		},
		{
			name: "defused_nil_player_creates_event",
			exec: func(h *BombEventHandlerBronze) {
				h.HandleDefused(events.BombDefused{BombEvent: events.BombEvent{Player: nil, Site: events.BombsiteB}}, 150, 0, 0, true, 120, nil, nil, models.Position{}, "")
			},
			wantCount: 1,
			assert: func(t *testing.T, ev []models.BombEventBronze) {
				if ev[0].PlayerSteamID != nil {
					t.Fatalf("expected nil player steam id, got %v", ev[0].PlayerSteamID)
				}
				if ev[0].BombSiteCode != int32(events.BombsiteB) {
					t.Fatalf("expected raw site B code, got %d", ev[0].BombSiteCode)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := NewBombEventHandlerBronze("test-match", nil, nil)
			handler.SetRoundNumber(1)
			tt.exec(handler)

			if got := handler.GetEventCount(); got != tt.wantCount {
				t.Fatalf("event count = %d, want %d", got, tt.wantCount)
			}
			if tt.assert != nil {
				tt.assert(t, handler.GetEvents())
			}
		})
	}
}

func invokeAllBombHandlers(handler *BombEventHandlerBronze, player *common.Player) {
	handler.HandlePlantBegin(player, 100, 0, false, nil, nil, "T")
	handler.HandlePlantAborted(player, 110, "T")
	handler.HandlePlanted(events.BombPlanted{BombEvent: events.BombEvent{Player: player, Site: events.BombsiteA}}, 120, 0, 0, true, nil, nil, models.Position{}, "T")
	handler.HandleDefuseStart(player, 130, 0, true, 120, nil, nil, "CT")
	handler.HandleDefuseAborted(player, 140, true, 120, "CT")
	handler.HandleDefused(events.BombDefused{BombEvent: events.BombEvent{Player: player, Site: events.BombsiteA}}, 150, 0, 0, true, 120, nil, nil, models.Position{}, "CT")
	handler.HandleExplode(events.BombExplode{BombEvent: events.BombEvent{Player: player, Site: events.BombsiteA}}, 160, 0, 0, true, 120, nil, nil, models.Position{}, "T")
	handler.HandleDropped(events.BombDropped{Player: player}, 170, 0, 0, false, 0, nil, nil, models.Position{}, "T")
	handler.HandlePickup(events.BombPickup{Player: player}, 180, 0, 0, false, 0, nil, nil, models.Position{}, "T")
}

func testBombPlayer(steamID uint64, name string, team common.Team) *common.Player {
	return &common.Player{
		SteamID64: steamID,
		Name:      name,
		Team:      team,
	}
}

func requireBombAttemptID(t *testing.T, event models.BombEventBronze) string {
	t.Helper()
	if event.PlantAttemptID == nil || *event.PlantAttemptID == "" {
		t.Fatalf("expected non-empty plant attempt id for event %+v", event)
	}
	return *event.PlantAttemptID
}

func assertBombTicks(t *testing.T, event models.BombEventBronze, wantStart int, wantEnd *int) {
	t.Helper()
	assertOptionalInt(t, "start tick", event.StartTick, wantStart)
	if wantEnd == nil {
		if event.EndTick != nil {
			t.Fatalf("%s end tick = %v, want nil", event.EventType, *event.EndTick)
		}
		return
	}
	assertOptionalInt(t, "end tick", event.EndTick, *wantEnd)
}

func assertOptionalInt(t *testing.T, field string, got *int, want int) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s = nil, want %d", field, want)
	}
	if *got != want {
		t.Fatalf("%s = %d, want %d", field, *got, want)
	}
}

func assertBombPlayer(t *testing.T, event models.BombEventBronze, want *common.Player, wantClan string) {
	t.Helper()
	if event.PlayerSteamID == nil {
		t.Fatalf("player steam id = nil, want %d", want.SteamID64)
	}
	if *event.PlayerSteamID != want.SteamID64 {
		t.Fatalf("player steam id = %d, want %d", *event.PlayerSteamID, want.SteamID64)
	}
	if event.PlayerName != want.Name {
		t.Fatalf("player name = %q, want %q", event.PlayerName, want.Name)
	}
	if event.PlayerTeam != want.Team {
		t.Fatalf("player team = %v, want %v", event.PlayerTeam, want.Team)
	}
	if event.PlayerClanName != wantClan {
		t.Fatalf("player clan = %q, want %q", event.PlayerClanName, wantClan)
	}
}

func intPtr(v int) *int {
	return &v
}
