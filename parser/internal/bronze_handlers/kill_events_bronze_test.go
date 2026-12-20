package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

func TestHandleKill_NilVictim_SafeFallbackAndBombTiming(t *testing.T) {
	handler := NewKillEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(10)

	remaining := 11.5
	sincePlant := 28.5
	plantTick := 1200
	handler.HandleKill(
		events.Kill{
			Victim:            nil,
			Killer:            nil,
			Weapon:            nil,
			PenetratedObjects: 1,
			Distance:          345.2,
		},
		1600,
		110.2,
		55.0,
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
	if event.KillerSteamID != nil {
		t.Fatalf("expected nil killer steam id, got %v", *event.KillerSteamID)
	}
	if event.VictimSteamID != 0 {
		t.Fatalf("expected victim steam id 0, got %d", event.VictimSteamID)
	}
	if event.VictimName != "Unknown" {
		t.Fatalf("expected victim name Unknown, got %q", event.VictimName)
	}
	if event.VictimClanName != "Unknown" {
		t.Fatalf("expected victim clan Unknown, got %q", event.VictimClanName)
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
	if event.WeaponType != common.EqUnknown {
		t.Fatalf("expected unknown weapon type for nil weapon, got %v", event.WeaponType)
	}
	if event.WeaponClass != common.EqClassUnknown {
		t.Fatalf("expected unknown weapon class for nil weapon, got %v", event.WeaponClass)
	}
}

func TestHandleKill_PlayersAndWeapon_CapturesTeamClanWeaponAndArmorFields(t *testing.T) {
	handler := NewKillEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(10)

	killer := &common.Player{
		SteamID64: 76561198000000003,
		Name:      "Killer",
		Team:      common.TeamTerrorists,
	}
	victim := &common.Player{
		SteamID64: 76561198000000004,
		Name:      "Victim",
		Team:      common.TeamCounterTerrorists,
	}
	weapon := common.NewEquipment(common.EqAK47)

	handler.HandleKill(
		events.Kill{
			Victim:            victim,
			Killer:            killer,
			Weapon:            weapon,
			IsHeadshot:        true,
			NoScope:           true,
			ThroughSmoke:      true,
			AssistedFlash:     true,
			AttackerBlind:     true,
			PenetratedObjects: 2,
			Distance:          412.0,
		},
		1610,
		111.0,
		55.8,
		false,
		0,
		nil,
		nil,
		"T Clan",
		"CT Clan",
	)

	event := handler.GetEvents()[0]
	if event.KillerSteamID == nil || *event.KillerSteamID != killer.SteamID64 {
		t.Fatalf("expected killer steam id %d, got %v", killer.SteamID64, event.KillerSteamID)
	}
	if event.KillerTeam != common.TeamTerrorists {
		t.Fatalf("expected killer team terrorists, got %v", event.KillerTeam)
	}
	if event.KillerClanName != "T Clan" {
		t.Fatalf("expected killer clan T Clan, got %q", event.KillerClanName)
	}
	if event.VictimTeam != common.TeamCounterTerrorists {
		t.Fatalf("expected victim team ct, got %v", event.VictimTeam)
	}
	if event.VictimClanName != "CT Clan" {
		t.Fatalf("expected victim clan CT Clan, got %q", event.VictimClanName)
	}
	if event.KillerArmorType != "none" {
		t.Fatalf("expected killer armor type none for zero armor, got %q", event.KillerArmorType)
	}
	if event.VictimArmorType != "none" {
		t.Fatalf("expected victim armor type none for zero armor, got %q", event.VictimArmorType)
	}
	if event.WeaponType != common.EqAK47 {
		t.Fatalf("expected weapon type EqAK47, got %v", event.WeaponType)
	}
	if event.WeaponClass == common.EqClassUnknown {
		t.Fatalf("expected known weapon class, got %v", event.WeaponClass)
	}
	if event.WeaponClass != common.EqClassRifle {
		t.Fatalf("expected weapon class rifle, got %v", event.WeaponClass)
	}
	if !event.IsHeadshot || !event.NoScope || !event.ThroughSmoke || !event.AssistedFlash || !event.AttackerBlind {
		t.Fatalf("expected raw kill flags to be stored, got headshot=%v noscope=%v smoke=%v assisted=%v blind=%v", event.IsHeadshot, event.NoScope, event.ThroughSmoke, event.AssistedFlash, event.AttackerBlind)
	}
	if event.PenetratedObjects != 2 {
		t.Fatalf("expected penetrated objects 2, got %d", event.PenetratedObjects)
	}
	if event.Distance != 412.0 {
		t.Fatalf("expected distance 412.0, got %f", event.Distance)
	}
}

func TestHandleKill_SuicideAndTeamKillInputs_AreStoredAsRawPlayers(t *testing.T) {
	tests := []struct {
		name   string
		killer *common.Player
		victim *common.Player
	}{
		{
			name: "suicide input",
			killer: &common.Player{
				SteamID64: 76561198000000005,
				Name:      "Self",
				Team:      common.TeamTerrorists,
			},
			victim: &common.Player{
				SteamID64: 76561198000000005,
				Name:      "Self",
				Team:      common.TeamTerrorists,
			},
		},
		{
			name: "same team input",
			killer: &common.Player{
				SteamID64: 76561198000000006,
				Name:      "Team Killer",
				Team:      common.TeamCounterTerrorists,
			},
			victim: &common.Player{
				SteamID64: 76561198000000007,
				Name:      "Teammate",
				Team:      common.TeamCounterTerrorists,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := NewKillEventHandlerBronze("test-match", nil, nil)
			handler.SetRoundNumber(10)

			handler.HandleKill(
				events.Kill{
					Victim: tt.victim,
					Killer: tt.killer,
					Weapon: common.NewEquipment(common.EqKnife),
				},
				1620,
				112.0,
				56.8,
				false,
				0,
				nil,
				nil,
				"Clan A",
				"Clan A",
			)

			if got := handler.GetEventCount(); got != 1 {
				t.Fatalf("expected 1 event, got %d", got)
			}

			event := handler.GetEvents()[0]
			if event.KillerSteamID == nil || *event.KillerSteamID != tt.killer.SteamID64 {
				t.Fatalf("expected killer steam id %d, got %v", tt.killer.SteamID64, event.KillerSteamID)
			}
			if event.VictimSteamID != tt.victim.SteamID64 {
				t.Fatalf("expected victim steam id %d, got %d", tt.victim.SteamID64, event.VictimSteamID)
			}
			if event.KillerTeam != tt.killer.Team || event.VictimTeam != tt.victim.Team {
				t.Fatalf("expected raw teams to be stored, got killer=%v victim=%v", event.KillerTeam, event.VictimTeam)
			}
			if event.KillerClanName != "Clan A" || event.VictimClanName != "Clan A" {
				t.Fatalf("expected raw clans to be stored, got killer=%q victim=%q", event.KillerClanName, event.VictimClanName)
			}
		})
	}
}
