package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

func TestHandleWeaponFire_SamplingRate_CapturesExpectedEvents(t *testing.T) {
	handler := NewWeaponFireEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(3)
	handler.SetSampleRate(3)

	shooter := &common.Player{
		SteamID64: 76561198000000007,
		Name:      "Shooter",
		Team:      common.TeamTerrorists,
	}
	weapon := common.NewEquipment(common.EqAK47)

	for i := 0; i < 5; i++ {
		handler.HandleWeaponFire(
			events.WeaponFire{
				Shooter: shooter,
				Weapon:  weapon,
			},
			2000+i,
			130.0+float64(i),
			70.0+float64(i),
			false,
			0,
			nil,
			nil,
			"T Clan",
		)
	}

	if got := handler.GetEventCount(); got != 2 {
		t.Fatalf("expected 2 events with sample rate 3 over 5 events, got %d", got)
	}
	if handler.GetEvents()[0].Tick != 2000 || handler.GetEvents()[1].Tick != 2003 {
		t.Fatalf("expected sampled ticks [2000, 2003], got [%d, %d]", handler.GetEvents()[0].Tick, handler.GetEvents()[1].Tick)
	}
}

func TestHandleWeaponFire_NilWeapon_UsesUnknownAndPropagatesBombTiming(t *testing.T) {
	handler := NewWeaponFireEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(3)

	shooter := &common.Player{
		SteamID64: 76561198000000007,
		Name:      "Shooter",
		Team:      common.TeamTerrorists,
	}
	remaining := 9.4
	sincePlant := 30.6
	plantTick := 1111

	handler.HandleWeaponFire(
		events.WeaponFire{
			Shooter: shooter,
			Weapon:  nil,
		},
		2100,
		140.0,
		80.0,
		true,
		plantTick,
		&remaining,
		&sincePlant,
		"T Clan",
	)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.WeaponType != common.EqUnknown {
		t.Fatalf("expected weapon type EqUnknown, got %v", event.WeaponType)
	}
	if event.WeaponClass != common.EqClassUnknown {
		t.Fatalf("expected weapon class EqClassUnknown, got %v", event.WeaponClass)
	}
	if event.WeaponString != nil {
		t.Fatalf("expected nil weapon string for nil weapon, got %q", *event.WeaponString)
	}
	if event.AmmoInClip != -1 || event.AmmoReserve != -1 {
		t.Fatalf("expected ammo defaults -1/-1, got %d/%d", event.AmmoInClip, event.AmmoReserve)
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
	if event.ShooterSteamID != shooter.SteamID64 || event.ShooterName != shooter.Name {
		t.Fatalf("expected shooter identity %d/%q, got %d/%q", shooter.SteamID64, shooter.Name, event.ShooterSteamID, event.ShooterName)
	}
	if event.ShooterTeam != common.TeamTerrorists || event.ShooterClanName != "T Clan" {
		t.Fatalf("expected shooter team/clan to be stored, got team=%v clan=%q", event.ShooterTeam, event.ShooterClanName)
	}
}

func TestHandleWeaponFire_WeaponAndShooterFields_CapturesRawEnumStringAmmoAndClan(t *testing.T) {
	handler := NewWeaponFireEventHandlerBronze("test-match", nil, nil)
	handler.SetRoundNumber(3)

	shooter := &common.Player{
		SteamID64: 76561198000000008,
		Name:      "Rifler",
		Team:      common.TeamCounterTerrorists,
	}
	weapon := common.NewEquipment(common.EqAK47)

	handler.HandleWeaponFire(
		events.WeaponFire{
			Shooter: shooter,
			Weapon:  weapon,
		},
		2110,
		141.0,
		81.0,
		false,
		0,
		nil,
		nil,
		"CT Clan",
	)

	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 event, got %d", got)
	}

	event := handler.GetEvents()[0]
	if event.ShooterSteamID != shooter.SteamID64 || event.ShooterName != shooter.Name {
		t.Fatalf("expected shooter identity %d/%q, got %d/%q", shooter.SteamID64, shooter.Name, event.ShooterSteamID, event.ShooterName)
	}
	if event.ShooterTeam != common.TeamCounterTerrorists || event.ShooterClanName != "CT Clan" {
		t.Fatalf("expected shooter team/clan to be stored, got team=%v clan=%q", event.ShooterTeam, event.ShooterClanName)
	}
	if event.WeaponString == nil || *event.WeaponString != "AK-47" {
		t.Fatalf("expected weapon string AK-47, got %v", event.WeaponString)
	}
	if event.WeaponType != common.EqAK47 {
		t.Fatalf("expected weapon type EqAK47, got %v", event.WeaponType)
	}
	if event.WeaponClass != common.EqClassRifle {
		t.Fatalf("expected weapon class rifle, got %v", event.WeaponClass)
	}
	if event.AmmoInClip != 0 || event.AmmoReserve != 0 {
		t.Fatalf("expected nil-entity weapon ammo 0/0, got %d/%d", event.AmmoInClip, event.AmmoReserve)
	}
}

func TestHandleWeaponFire_NilShooter_DoesNotStoreEvent(t *testing.T) {
	handler := NewWeaponFireEventHandlerBronze("test-match", nil, nil)

	handler.HandleWeaponFire(
		events.WeaponFire{
			Shooter: nil,
			Weapon:  common.NewEquipment(common.EqAK47),
		},
		2120,
		142.0,
		82.0,
		false,
		0,
		nil,
		nil,
		"",
	)

	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("expected nil shooter to be skipped, got %d events", got)
	}
}
