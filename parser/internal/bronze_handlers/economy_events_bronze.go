package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/Tensorlord/fraglake/parser/internal/utils"
)

// EconomyEventHandlerBronze transforms economy-related player actions (bronze layer - raw data only).
// This handler stores raw enum codes, all inventory snapshots without transformation.
// Equipment class enum transformations are moved to silver layer.
type EconomyEventHandlerBronze struct {
	matchID         string
	round           int
	roundStartCount int
	events          []models.EconomyEventBronze
	roundStartTick  int
	clock           *roundclock.Clock
}

// NewEconomyEventHandlerBronze creates a new economy event handler instance (bronze layer).
func NewEconomyEventHandlerBronze(matchID string, clock *roundclock.Clock) *EconomyEventHandlerBronze {
	return &EconomyEventHandlerBronze{
		matchID: matchID,
		events:  make([]models.EconomyEventBronze, 0, 512),
		clock:   clock,
	}
}

// HandleRoundStart records round start (bronze layer).
func (h *EconomyEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
	h.round++
}

// HandleItemPickup processes an item pickup event (bronze layer).
// Stores raw equipment class enum value instead of transformed string.
func (h *EconomyEventHandlerBronze) HandleItemPickup(e events.ItemPickup, tick int, gameTime float64, roundNum int, playerClanName string) {
	// Create economy event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	itemType, itemClass := economyItemInfo(e.Weapon)
	event := models.EconomyEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     roundNum,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		EventType:                    "pickup",
		PlayerSteamID:                playerSteamID(e.Player),
		PlayerName:                   playerName(e.Player),
		PlayerTeam:                   playerTeam(e.Player),
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          playerLastPlaceName(e.Player),
		ItemType:                     itemType,
		ItemClass:                    itemClass,
		InventorySnapshot:            make(map[int]int), // Will be populated below
	}

	// Capture inventory snapshot directly from Player.Inventory
	inventorySnapshot := utils.CaptureInventorySnapshot(e.Player, tick, gameTime, roundNum, playerClanName)
	event.InventorySnapshot = inventorySnapshot.Inventory

	h.events = append(h.events, event)
}

// HandleItemDrop processes an item drop event (bronze layer).
func (h *EconomyEventHandlerBronze) HandleItemDrop(e events.ItemDrop, tick int, gameTime float64, roundNum int, playerClanName string) {

	// Create economy event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	itemType, itemClass := economyItemInfo(e.Weapon)
	event := models.EconomyEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     roundNum,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		EventType:                    "drop",
		PlayerSteamID:                playerSteamID(e.Player),
		PlayerName:                   playerName(e.Player),
		PlayerTeam:                   playerTeam(e.Player),
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          playerLastPlaceName(e.Player),
		ItemType:                     itemType,
		ItemClass:                    itemClass,
		InventorySnapshot:            make(map[int]int), // Will be populated below
	}

	// Capture inventory snapshot directly from Player.Inventory
	inventorySnapshot := utils.CaptureInventorySnapshot(e.Player, tick, gameTime, roundNum, playerClanName)
	event.InventorySnapshot = inventorySnapshot.Inventory

	h.events = append(h.events, event)
}

// HandleItemEquip processes an item equip event (bronze layer).
func (h *EconomyEventHandlerBronze) HandleItemEquip(e events.ItemEquip, tick int, gameTime float64, roundNum int, playerClanName string) {
	// Create economy event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	itemType, itemClass := economyItemInfo(e.Weapon)
	event := models.EconomyEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     roundNum,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		EventType:                    "equip",
		PlayerSteamID:                playerSteamID(e.Player),
		PlayerName:                   playerName(e.Player),
		PlayerTeam:                   playerTeam(e.Player),
		PlayerClanName:               playerClanName,
		PlayerLastPlaceName:          playerLastPlaceName(e.Player),
		ItemType:                     itemType,
		ItemClass:                    itemClass,
		InventorySnapshot:            make(map[int]int), // Will be populated below
	}

	// Capture inventory snapshot directly from Player.Inventory (equip may change inventory state)
	inventorySnapshot := utils.CaptureInventorySnapshot(e.Player, tick, gameTime, roundNum, playerClanName)
	event.InventorySnapshot = inventorySnapshot.Inventory

	h.events = append(h.events, event)
}

// SetRoundNumber updates the round context for captured events.
func (h *EconomyEventHandlerBronze) SetRoundNumber(round int) {
	h.round = round
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *EconomyEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// GetEvents returns all collected economy events.
func (h *EconomyEventHandlerBronze) GetEvents() []models.EconomyEventBronze {
	return h.events
}

// Reset clears the accumulated events.
func (h *EconomyEventHandlerBronze) Reset() {
	h.events = h.events[:0]
}

// GetEventCount reports the number of collected events.
func (h *EconomyEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}

func economyItemInfo(weapon *common.Equipment) (common.EquipmentType, common.EquipmentClass) {
	if weapon == nil {
		return common.EqUnknown, common.EqClassUnknown
	}
	return weapon.Type, weapon.Class()
}

// Note: Manual inventory tracking removed - now uses direct Player.Inventory snapshots
// for maximum accuracy and simplicity.
