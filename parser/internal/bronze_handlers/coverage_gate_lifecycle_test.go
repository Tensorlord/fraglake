package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

func TestBombHandler_AdditionalLifecycleBranches(t *testing.T) {
	h := NewBombEventHandlerBronze("match-1", nil, nil)
	h.SetRoundNumber(4)
	h.HandleRoundStart(400)

	h.HandleDefuseAborted(nil, 420, true, 410, "CT")
	h.HandleExplode(events.BombExplode{BombEvent: events.BombEvent{Site: events.BombsiteA}}, 430, 0, 0, true, 410, nil, nil, models.Position{}, "")
	h.HandleDropped(events.BombDropped{}, 440, 0, 0, false, 0, nil, nil, models.Position{}, "")
	h.HandlePickup(events.BombPickup{}, 450, 0, 0, false, 0, nil, nil, models.Position{}, "")

	if got := h.GetEventCount(); got != 4 {
		t.Fatalf("expected 4 bomb events, got %d", got)
	}

	h.Reset()
	if got := h.GetEventCount(); got != 0 {
		t.Fatalf("expected reset to clear bomb events, got %d", got)
	}
}

func TestHandlerRoundStartAndResetPaths(t *testing.T) {
	damage := NewDamageEventHandlerBronze("match-1", nil, nil)
	damage.HandleRoundStart(100)
	damage.HandlePlayerHurt(events.PlayerHurt{HealthDamage: 1}, 110, 0, 0, false, 0, nil, nil, "", "")
	damage.Reset()
	if got := damage.GetEventCount(); got != 0 {
		t.Fatalf("damage reset should clear events, got %d", got)
	}

	flash := NewFlashEventHandlerBronze("match-1", nil, nil)
	flash.HandleRoundStart(200)
	flash.HandlePlayerFlashed(events.PlayerFlashed{}, 210, 0, 0, false, 0, nil, nil, "", "")
	flash.Reset()
	if got := flash.GetEventCount(); got != 0 {
		t.Fatalf("flash reset should clear events, got %d", got)
	}

	kill := NewKillEventHandlerBronze("match-1", nil, nil)
	kill.HandleRoundStart(300)
	kill.HandleKill(events.Kill{}, 310, 0, 0, false, 0, nil, nil, "", "")
	kill.Reset()
	if got := kill.GetEventCount(); got != 0 {
		t.Fatalf("kill reset should clear events, got %d", got)
	}

	weapon := NewWeaponFireEventHandlerBronze("match-1", nil, nil)
	weapon.HandleRoundStart(500)
	weapon.HandleWeaponFire(events.WeaponFire{Shooter: &common.Player{}}, 510, 0, 0, false, 0, nil, nil, "")
	weapon.Reset()
	if got := weapon.GetEventCount(); got != 0 {
		t.Fatalf("weapon reset should clear events, got %d", got)
	}
}

func TestEconomyAndRoundNoopBranches(t *testing.T) {
	economy := NewEconomyEventHandlerBronze("match-1", nil)
	economy.SetRoundNumber(3)
	economy.HandleRoundStart(600)
	economy.HandleItemPickup(events.ItemPickup{}, 610, 0, 3, "")
	economy.Reset()
	if got := economy.GetEventCount(); got != 0 {
		t.Fatalf("economy reset should clear events, got %d", got)
	}

	round := NewRoundEventHandlerBronze("match-1")
	round.HandleRoundMVPAnnouncement(events.RoundMVPAnnouncement{})
	round.SetRoundNumber(7)
	round.HandleRoundMVPAnnouncement(events.RoundMVPAnnouncement{})
	round.HandleRoundStart(events.RoundStart{}, 700)
	round.HandleRoundMVPAnnouncement(events.RoundMVPAnnouncement{})
	if got := round.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 started round summary, got %d", got)
	}
}

func TestGrenadeHelperPathsAndUtilityFunctions(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	entityID := 88
	h.events = []models.GrenadeEventBronze{
		{ExplodeTick: 100, EntityID: &entityID, GrenadeType: common.EqHE},
	}
	h.entityIDToEvent[entityID] = 0

	h.HandleFireGrenadeStart(entityID, 110)
	h.HandleFireGrenadeExpired(entityID, 160)
	if h.events[0].StartTick != 110 || h.events[0].EndTick != 160 {
		t.Fatalf("expected fire effect window [110,160], got [%d,%d]", h.events[0].StartTick, h.events[0].EndTick)
	}

	h.HandleDamageAssociation("hegrenade", 101)
	if len(h.events[0].DamageTicks) != 1 || h.events[0].DamageTicks[0] != 101 {
		t.Fatalf("expected damage tick 101 to be associated, got %+v", h.events[0].DamageTicks)
	}

	if got := calculateMaxTimeDiff(common.EqHE, 128); got != 64 {
		t.Fatalf("unexpected HE max diff: %d", got)
	}
	if got := calculateMaxTimeDiff(common.EqMolotov, 64); got != 448 {
		t.Fatalf("unexpected molotov max diff: %d", got)
	}
	if got := calculateMaxTimeDiff(common.EqUnknown, 0); got != 64 {
		t.Fatalf("unexpected default max diff: %d", got)
	}
	if got := getGrenadeTypeString(1234); got != "Unknown" {
		t.Fatalf("unexpected unknown grenade type label: %q", got)
	}

	h.Reset()
	if got := h.GetEventCount(); got != 0 {
		t.Fatalf("expected grenade reset to clear events, got %d", got)
	}
}

func TestUtilityHelpers_BasicBranches(t *testing.T) {
	if got := armorTypeLabel(0, false); got != "none" {
		t.Fatalf("armorTypeLabel none = %q", got)
	}
	if got := armorTypeLabel(50, true); got != "kevlar+helmet" {
		t.Fatalf("armorTypeLabel kevlar+helmet = %q", got)
	}
	if got := armorTypeLabel(50, false); got != "kevlar" {
		t.Fatalf("armorTypeLabel kevlar = %q", got)
	}

	fromStart, fromFreeze, source := resolveRoundTimes(nil)
	if fromStart != nil || fromFreeze != nil || source != nil {
		t.Fatalf("expected nil round time pointers for nil clock")
	}

	if got := equipmentClassLabel(common.EqClassRifle); got == "" {
		t.Fatalf("equipmentClassLabel should not be empty")
	}

	weapons := ConvertRawWeapons([]*common.Equipment{nil, common.NewEquipment(common.EqAK47)})
	if len(weapons) != 1 {
		t.Fatalf("expected 1 converted weapon, got %d", len(weapons))
	}
}
