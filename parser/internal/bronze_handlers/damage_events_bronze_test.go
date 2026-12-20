package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

func TestHandlePlayerHurt_WithoutRoundContext_IsSkipped(t *testing.T) {
	handler := NewDamageEventHandlerBronze("test-match", nil, nil)

	handler.HandlePlayerHurt(
		events.PlayerHurt{HealthDamageTaken: 1},
		53,
		0.14,
		0,
		false,
		0,
		nil,
		nil,
		"",
		"",
	)

	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected unrounded damage to be skipped, got %d events", got)
	}
}

func TestHandlePlayerHurt_NilAttackerAndVictim_SafeDefaultsAndBombTiming(t *testing.T) {
	handler := NewDamageEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(8)

	remaining := 17.2
	sincePlant := 22.8
	plantTick := 1400
	handler.HandlePlayerHurt(
		events.PlayerHurt{
			Player:            nil,
			Attacker:          nil,
			HealthDamage:      14,
			ArmorDamage:       0,
			HealthDamageTaken: 11,
			ArmorDamageTaken:  0,
			Health:            86,
			Armor:             25,
			HitGroup:          events.HitGroupHead,
		},
		1500,
		95.3,
		40.1,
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
	if event.IsBombPlanted != true {
		t.Fatalf("expected bomb planted flag true")
	}
	if event.AttackerSteamID != nil {
		t.Fatalf("expected nil attacker steam id, got %v", *event.AttackerSteamID)
	}
	if event.VictimSteamID != 0 {
		t.Fatalf("expected victim steam id 0, got %d", event.VictimSteamID)
	}
	if event.VictimName != "Unknown" {
		t.Fatalf("expected victim name Unknown, got %q", event.VictimName)
	}
	if event.VictimTeam != common.TeamUnassigned {
		t.Fatalf("expected victim TeamUnassigned, got %v", event.VictimTeam)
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
	if event.HealthDamage != 11 || event.ArmorDamage != 0 {
		t.Fatalf("expected effective damage 11/0, got %d/%d", event.HealthDamage, event.ArmorDamage)
	}
	if event.HealthRemaining != 86 || event.ArmorRemaining != 25 {
		t.Fatalf("expected remaining health/armor 86/25, got %d/%d", event.HealthRemaining, event.ArmorRemaining)
	}
	if event.HitGroup != int(events.HitGroupHead) {
		t.Fatalf("expected raw hit group %d, got %d", events.HitGroupHead, event.HitGroup)
	}
}

func TestHandlePlayerHurt_PlayerAndWeapon_CapturesTeamsClansAndWeaponFields(t *testing.T) {
	handler := NewDamageEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(8)

	attacker := &common.Player{
		SteamID64: 76561198000000001,
		Name:      "Attacker",
		Team:      common.TeamTerrorists,
	}
	victim := &common.Player{
		SteamID64: 76561198000000002,
		Name:      "Victim",
		Team:      common.TeamCounterTerrorists,
	}
	weapon := common.NewEquipment(common.EqAK47)

	handler.HandlePlayerHurt(
		events.PlayerHurt{
			Player:            victim,
			Attacker:          attacker,
			Weapon:            weapon,
			HealthDamage:      35,
			ArmorDamage:       12,
			HealthDamageTaken: 28,
			ArmorDamageTaken:  10,
			Health:            65,
			Armor:             88,
			HitGroup:          events.HitGroupChest,
		},
		1510,
		96.1,
		40.9,
		false,
		0,
		nil,
		nil,
		"T Clan",
		"CT Clan",
	)

	event := handler.GetEvents()[0]
	if event.AttackerSteamID == nil || *event.AttackerSteamID != attacker.SteamID64 {
		t.Fatalf("expected attacker steam id %d, got %v", attacker.SteamID64, event.AttackerSteamID)
	}
	if event.AttackerTeam != common.TeamTerrorists {
		t.Fatalf("expected attacker team terrorists, got %v", event.AttackerTeam)
	}
	if event.AttackerClanName != "T Clan" {
		t.Fatalf("expected attacker clan T Clan, got %q", event.AttackerClanName)
	}
	if event.VictimTeam != common.TeamCounterTerrorists {
		t.Fatalf("expected victim team ct, got %v", event.VictimTeam)
	}
	if event.VictimClanName != "CT Clan" {
		t.Fatalf("expected victim clan CT Clan, got %q", event.VictimClanName)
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
	if event.HealthDamage != 28 || event.ArmorDamage != 10 {
		t.Fatalf("expected effective damage 28/10, got %d/%d", event.HealthDamage, event.ArmorDamage)
	}
	if event.HealthRemaining != 65 || event.ArmorRemaining != 88 {
		t.Fatalf("expected remaining health/armor 65/88, got %d/%d", event.HealthRemaining, event.ArmorRemaining)
	}
	if event.HitGroup != int(events.HitGroupChest) {
		t.Fatalf("expected raw hit group %d, got %d", events.HitGroupChest, event.HitGroup)
	}
}

func TestHandlePlayerHurt_SelfDamage_IsStored(t *testing.T) {
	handler := NewDamageEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(8)

	player := &common.Player{
		SteamID64: 76561198000000003,
		Name:      "Self",
		Team:      common.TeamTerrorists,
	}

	handler.HandlePlayerHurt(
		events.PlayerHurt{
			Player:            player,
			Attacker:          player,
			HealthDamage:      12,
			ArmorDamage:       3,
			HealthDamageTaken: 12,
			ArmorDamageTaken:  3,
			Health:            88,
			Armor:             97,
			HitGroup:          events.HitGroupHead,
		},
		1510,
		96.1,
		40.9,
		false,
		0,
		nil,
		nil,
		"T Clan",
		"T Clan",
	)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 event, got %d", got)
	}
	event := handler.GetEvents()[0]
	if event.AttackerSteamID == nil || *event.AttackerSteamID != player.SteamID64 {
		t.Fatalf("expected self attacker steam id %d, got %v", player.SteamID64, event.AttackerSteamID)
	}
	if event.VictimSteamID != player.SteamID64 {
		t.Fatalf("expected self victim steam id %d, got %d", player.SteamID64, event.VictimSteamID)
	}
	if event.AttackerClanName != "T Clan" || event.VictimClanName != "T Clan" {
		t.Fatalf("expected self damage clans to be stored, got attacker=%q victim=%q", event.AttackerClanName, event.VictimClanName)
	}
}

func TestHandlePlayerHurt_SameClanDamage_IsStored(t *testing.T) {
	handler := NewDamageEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(8)

	attacker := &common.Player{
		SteamID64: 76561198000000001,
		Name:      "Attacker",
		Team:      common.TeamTerrorists,
	}
	victim := &common.Player{
		SteamID64: 76561198000000002,
		Name:      "Victim",
		Team:      common.TeamCounterTerrorists,
	}

	handler.HandlePlayerHurt(
		events.PlayerHurt{
			Player:            victim,
			Attacker:          attacker,
			HealthDamage:      20,
			ArmorDamage:       5,
			HealthDamageTaken: 20,
			ArmorDamageTaken:  5,
			Health:            80,
			Armor:             95,
			HitGroup:          events.HitGroupChest,
		},
		1511,
		96.2,
		41.0,
		false,
		0,
		nil,
		nil,
		"ALPHA",
		"ALPHA",
	)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 event, got %d", got)
	}
	event := handler.GetEvents()[0]
	if event.AttackerClanName != "ALPHA" || event.VictimClanName != "ALPHA" {
		t.Fatalf("expected same clan damage to retain clans, got attacker=%q victim=%q", event.AttackerClanName, event.VictimClanName)
	}
	if event.AttackerTeam != common.TeamTerrorists || event.VictimTeam != common.TeamCounterTerrorists {
		t.Fatalf("expected same clan damage to retain raw teams, got attacker=%v victim=%v", event.AttackerTeam, event.VictimTeam)
	}
}
