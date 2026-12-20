package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

func TestHandlePlayerFlashed_NilAttackerAndFlashed_SafeDefaults(t *testing.T) {
	handler := NewFlashEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(6)

	remaining := 13.3
	sincePlant := 21.7
	plantTick := 1000
	handler.HandlePlayerFlashed(
		events.PlayerFlashed{
			Player:   nil,
			Attacker: nil,
		},
		1700,
		120.1,
		64.2,
		true,
		plantTick,
		&remaining,
		&sincePlant,
		"",
		"",
	)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.FlasherSteamID != 0 {
		t.Fatalf("expected flasher steam id 0, got %d", event.FlasherSteamID)
	}
	if event.FlashedSteamID != 0 {
		t.Fatalf("expected flashed steam id 0, got %d", event.FlashedSteamID)
	}
	if event.FlashDurationRaw != 0 {
		t.Fatalf("expected flash duration 0 for nil player, got %f", event.FlashDurationRaw)
	}
	if event.BombPlantTick == nil || *event.BombPlantTick != plantTick {
		t.Fatalf("expected bomb plant tick %d, got %v", plantTick, event.BombPlantTick)
	}
	if event.BombTimeRemaining == nil || *event.BombTimeRemaining != remaining {
		t.Fatalf("expected bomb time remaining %.1f, got %v", remaining, event.BombTimeRemaining)
	}
	if event.BombTimeSincePlant == nil || *event.BombTimeSincePlant != sincePlant {
		t.Fatalf("expected bomb time since plant %.1f, got %v", sincePlant, event.BombTimeSincePlant)
	}
}

func TestHandlePlayerFlashed_Players_CapturesTeamClanAndDuration(t *testing.T) {
	handler := NewFlashEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(6)

	flasher := &common.Player{
		SteamID64: 76561198000000005,
		Name:      "Flasher",
		Team:      common.TeamCounterTerrorists,
	}
	flashed := &common.Player{
		SteamID64:     76561198000000006,
		Name:          "Flashed",
		Team:          common.TeamTerrorists,
		FlashDuration: 2.25,
	}

	handler.HandlePlayerFlashed(
		events.PlayerFlashed{
			Player:   flashed,
			Attacker: flasher,
		},
		1710,
		121.0,
		65.0,
		false,
		0,
		nil,
		nil,
		"CT Clan",
		"T Clan",
	)

	event := handler.GetEvents()[0]
	if event.FlasherSteamID != flasher.SteamID64 {
		t.Fatalf("expected flasher steam id %d, got %d", flasher.SteamID64, event.FlasherSteamID)
	}
	if event.FlasherTeam != common.TeamCounterTerrorists {
		t.Fatalf("expected flasher team ct, got %v", event.FlasherTeam)
	}
	if event.FlasherClanName != "CT Clan" {
		t.Fatalf("expected flasher clan CT Clan, got %q", event.FlasherClanName)
	}
	if event.FlashedTeam != common.TeamTerrorists {
		t.Fatalf("expected flashed team t, got %v", event.FlashedTeam)
	}
	if event.FlashedClanName != "T Clan" {
		t.Fatalf("expected flashed clan T Clan, got %q", event.FlashedClanName)
	}
	if event.FlashDurationRaw != 2.25 {
		t.Fatalf("expected flash duration 2.25, got %f", event.FlashDurationRaw)
	}
}

func TestHandlePlayerFlashed_SameTeamFlashInputs_StoreRawTeamAndClanSemantics(t *testing.T) {
	handler := NewFlashEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(6)

	flasher := &common.Player{
		SteamID64: 76561198000000007,
		Name:      "Support",
		Team:      common.TeamCounterTerrorists,
	}
	flashed := &common.Player{
		SteamID64:     76561198000000008,
		Name:          "Anchor",
		Team:          common.TeamCounterTerrorists,
		FlashDuration: 4.0,
	}

	handler.HandlePlayerFlashed(
		events.PlayerFlashed{
			Player:   flashed,
			Attacker: flasher,
		},
		1720,
		122.0,
		66.0,
		false,
		0,
		nil,
		nil,
		"CT Clan",
		"CT Clan",
	)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.FlasherTeam != common.TeamCounterTerrorists || event.FlashedTeam != common.TeamCounterTerrorists {
		t.Fatalf("expected same raw team values to be stored, got flasher=%v flashed=%v", event.FlasherTeam, event.FlashedTeam)
	}
	if event.FlasherClanName != "CT Clan" || event.FlashedClanName != "CT Clan" {
		t.Fatalf("expected same clan values to be stored, got flasher=%q flashed=%q", event.FlasherClanName, event.FlashedClanName)
	}
	if event.FlashDurationRaw != 4.0 {
		t.Fatalf("expected raw flash duration 4.0, got %f", event.FlashDurationRaw)
	}
}
