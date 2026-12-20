package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

type economyTestInvoker struct {
	name      string
	eventType string
	tick      int
	gameTime  float64
	call      func(*EconomyEventHandlerBronze, *common.Player, *common.Equipment)
}

func TestEconomyHandlers_EventShapeAndRawEquipment_TableDriven(t *testing.T) {
	player := testEconomyPlayer()
	weapon := common.NewEquipment(common.EqAK47)

	for _, invoker := range economyTestInvokers() {
		t.Run(invoker.name, func(t *testing.T) {
			handler := NewEconomyEventHandlerBronze("test-match", nil)
			handler.HandleRoundStart(700)

			invoker.call(handler, player, weapon)

			if got := handler.GetEventCount(); got != 1 {
				t.Fatalf("event count = %d, want 1", got)
			}
			event := handler.GetEvents()[0]
			assertEconomyContext(t, event, invoker, 7, 700)
			assertEconomyPlayer(t, event, player, "Clan")
			if event.ItemType != common.EqAK47 {
				t.Fatalf("item type = %v, want EqAK47", event.ItemType)
			}
			if event.ItemClass != common.EqClassRifle {
				t.Fatalf("item class = %v, want EqClassRifle", event.ItemClass)
			}
			assertInventory(t, event.InventorySnapshot, map[int]int{
				int(common.EqAK47):  1,
				int(common.EqFlash): 2,
				int(common.EqBomb):  1,
			})
		})
	}
}

func TestEconomyHandlers_NilPlayerAndNilWeapon_TableDriven(t *testing.T) {
	player := testEconomyPlayer()
	weapon := common.NewEquipment(common.EqAK47)

	for _, invoker := range economyTestInvokers() {
		t.Run(invoker.name+"_nil_player", func(t *testing.T) {
			handler := NewEconomyEventHandlerBronze("test-match", nil)
			invoker.call(handler, nil, weapon)

			if got := handler.GetEventCount(); got != 1 {
				t.Fatalf("event count = %d, want 1", got)
			}
			event := handler.GetEvents()[0]
			if event.EventType != invoker.eventType {
				t.Fatalf("event type = %q, want %q", event.EventType, invoker.eventType)
			}
			if event.PlayerSteamID != 0 {
				t.Fatalf("player steam id = %d, want 0", event.PlayerSteamID)
			}
			if event.PlayerName != "Unknown" {
				t.Fatalf("player name = %q, want Unknown", event.PlayerName)
			}
			if event.PlayerTeam != common.TeamUnassigned {
				t.Fatalf("player team = %v, want TeamUnassigned", event.PlayerTeam)
			}
			if event.PlayerClanName != "Clan" {
				t.Fatalf("player clan = %q, want Clan", event.PlayerClanName)
			}
			if len(event.InventorySnapshot) != 0 {
				t.Fatalf("nil player inventory = %+v, want empty", event.InventorySnapshot)
			}
		})

		t.Run(invoker.name+"_nil_weapon", func(t *testing.T) {
			handler := NewEconomyEventHandlerBronze("test-match", nil)
			invoker.call(handler, player, nil)

			if got := handler.GetEventCount(); got != 1 {
				t.Fatalf("event count = %d, want 1", got)
			}
			event := handler.GetEvents()[0]
			if event.ItemType != common.EqUnknown {
				t.Fatalf("item type = %v, want EqUnknown", event.ItemType)
			}
			if event.ItemClass != common.EqClassUnknown {
				t.Fatalf("item class = %v, want EqClassUnknown", event.ItemClass)
			}
			assertInventory(t, event.InventorySnapshot, map[int]int{
				int(common.EqAK47):  1,
				int(common.EqFlash): 2,
				int(common.EqBomb):  1,
			})
		})
	}
}

func TestEconomyHandlers_InventorySnapshotIntegrityAndIsolation(t *testing.T) {
	for _, invoker := range economyTestInvokers() {
		t.Run(invoker.name, func(t *testing.T) {
			handler := NewEconomyEventHandlerBronze("test-match", nil)
			player := testEconomyPlayer()
			weapon := common.NewEquipment(common.EqAK47)

			invoker.call(handler, player, weapon)
			player.Inventory[3] = common.NewEquipment(common.EqSmoke)
			delete(player.Inventory, 2)
			invoker.call(handler, player, weapon)

			if got := handler.GetEventCount(); got != 2 {
				t.Fatalf("event count = %d, want 2", got)
			}

			events := handler.GetEvents()
			assertInventory(t, events[0].InventorySnapshot, map[int]int{
				int(common.EqAK47):  1,
				int(common.EqFlash): 2,
				int(common.EqBomb):  1,
			})
			assertInventory(t, events[1].InventorySnapshot, map[int]int{
				int(common.EqAK47):  1,
				int(common.EqFlash): 1,
				int(common.EqSmoke): 1,
				int(common.EqBomb):  1,
			})

			events[0].InventorySnapshot[int(common.EqAWP)] = 99
			if _, exists := events[1].InventorySnapshot[int(common.EqAWP)]; exists {
				t.Fatalf("inventory snapshot map leaked between events")
			}
		})
	}
}

func TestEconomyHandler_ResetClearsEventsOnly(t *testing.T) {
	handler := NewEconomyEventHandlerBronze("test-match", nil)
	handler.HandleRoundStart(700)
	player := testEconomyPlayer()

	handler.HandleItemPickup(events.ItemPickup{Player: player, Weapon: common.NewEquipment(common.EqAK47)}, 800, 10.0, 7, "Clan")
	if got := handler.GetEventCount(); got != 1 {
		t.Fatalf("event count before reset = %d, want 1", got)
	}

	handler.Reset()
	if got := handler.GetEventCount(); got != 0 {
		t.Fatalf("event count after reset = %d, want 0", got)
	}

	handler.HandleItemDrop(events.ItemDrop{Player: player, Weapon: common.NewEquipment(common.EqBomb)}, 810, 11.0, 7, "Clan")
	event := handler.GetEvents()[0]
	if event.EventType != "drop" {
		t.Fatalf("event type after reset = %q, want drop", event.EventType)
	}
	if event.RoundStartTick != 700 {
		t.Fatalf("round start tick after reset = %d, want retained 700", event.RoundStartTick)
	}
}

func economyTestInvokers() []economyTestInvoker {
	return []economyTestInvoker{
		{
			name:      "pickup",
			eventType: "pickup",
			tick:      2500,
			gameTime:  100.0,
			call: func(h *EconomyEventHandlerBronze, player *common.Player, weapon *common.Equipment) {
				h.HandleItemPickup(events.ItemPickup{Player: player, Weapon: weapon}, 2500, 100.0, 7, "Clan")
			},
		},
		{
			name:      "drop",
			eventType: "drop",
			tick:      2501,
			gameTime:  101.0,
			call: func(h *EconomyEventHandlerBronze, player *common.Player, weapon *common.Equipment) {
				h.HandleItemDrop(events.ItemDrop{Player: player, Weapon: weapon}, 2501, 101.0, 7, "Clan")
			},
		},
		{
			name:      "equip",
			eventType: "equip",
			tick:      2502,
			gameTime:  102.0,
			call: func(h *EconomyEventHandlerBronze, player *common.Player, weapon *common.Equipment) {
				h.HandleItemEquip(events.ItemEquip{Player: player, Weapon: weapon}, 2502, 102.0, 7, "Clan")
			},
		},
	}
}

func testEconomyPlayer() *common.Player {
	return &common.Player{
		SteamID64: 76561198000000011,
		Name:      "Economy Player",
		Team:      common.TeamCounterTerrorists,
		Inventory: map[int]*common.Equipment{
			0: common.NewEquipment(common.EqAK47),
			1: common.NewEquipment(common.EqFlash),
			2: common.NewEquipment(common.EqFlash),
			4: common.NewEquipment(common.EqBomb),
		},
	}
}

func assertEconomyContext(t *testing.T, event models.EconomyEventBronze, invoker economyTestInvoker, roundNum int, roundStartTick int) {
	t.Helper()
	if event.Tick != invoker.tick {
		t.Fatalf("tick = %d, want %d", event.Tick, invoker.tick)
	}
	if event.MatchID != "test-match" {
		t.Fatalf("match id = %q, want test-match", event.MatchID)
	}
	if event.RoundNum != roundNum {
		t.Fatalf("round num = %d, want %d", event.RoundNum, roundNum)
	}
	if event.GameTime != invoker.gameTime {
		t.Fatalf("game time = %v, want %v", event.GameTime, invoker.gameTime)
	}
	if event.RoundStartTick != roundStartTick {
		t.Fatalf("round start tick = %d, want %d", event.RoundStartTick, roundStartTick)
	}
	if event.EventType != invoker.eventType {
		t.Fatalf("event type = %q, want %q", event.EventType, invoker.eventType)
	}
}

func assertEconomyPlayer(t *testing.T, event models.EconomyEventBronze, want *common.Player, wantClan string) {
	t.Helper()
	if event.PlayerSteamID != want.SteamID64 {
		t.Fatalf("player steam id = %d, want %d", event.PlayerSteamID, want.SteamID64)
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

func assertInventory(t *testing.T, got map[int]int, want map[int]int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("inventory len = %d, want %d: got %+v want %+v", len(got), len(want), got, want)
	}
	for item, count := range want {
		if got[item] != count {
			t.Fatalf("inventory[%d] = %d, want %d: got %+v", item, got[item], count, got)
		}
	}
}
