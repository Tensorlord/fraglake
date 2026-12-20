package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
)

// DamageEventHandlerBronze accumulates damage events during parsing (bronze layer - raw data only).
// This handler stores ALL damage events without filtering, raw enum codes, and raw values.
// All transformations (filtering, enum conversion, classifications) are moved to silver layer.
type DamageEventHandlerBronze struct {
	matchID         string
	roundNum        int
	roundStartCount int
	clock           *roundclock.Clock
	bombClock       *bombclock.Clock
	events          []models.DamageEventBronze

	roundStartTick int
}

// NewDamageEventHandlerBronze creates a new damage event handler instance (bronze layer).
func NewDamageEventHandlerBronze(matchID string, clock *roundclock.Clock, bombClock *bombclock.Clock) *DamageEventHandlerBronze {
	return &DamageEventHandlerBronze{
		matchID:   matchID,
		clock:     clock,
		bombClock: bombClock,
		events:    make([]models.DamageEventBronze, 0, 512),
	}
}

// HandleRoundStart records round start for time context.
func (h *DamageEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// HandlePlayerHurt converts a PlayerHurt event into bronze model and stores it.
// Bronze keeps raw damage events (including self / same-clan / world damage)
// so filtering can be done downstream in queries / silver layer.
func (h *DamageEventHandlerBronze) HandlePlayerHurt(e events.PlayerHurt, tick int, gameTime float64, roundTime float64, bombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, attackerClanName string, victimClanName string) {
	if h.roundNum <= 0 {
		return
	}

	// Use the actual bomb plant tick passed from parser (not current damage tick!)
	var plantTick *int
	if bombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Store raw hit group enum value as string representation of the integer
	hitGroup := int(e.HitGroup) // Store raw enum value as int

	// Create damage event with raw data
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	damage := models.DamageEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.roundNum,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                bombPlanted,
		BombPlantTick:                plantTick, // Use actual plant tick from parser
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,
		VictimSteamID:                playerSteamID(e.Player),
		VictimName:                   playerName(e.Player),
		VictimTeam:                   playerTeam(e.Player),
		VictimClanName:               victimClanName,
		VictimLastPlaceName:          playerLastPlaceName(e.Player),
		// Keep bronze contract field names while storing effective (taken) damage values.
		HealthDamage:    e.HealthDamageTaken,
		ArmorDamage:     e.ArmorDamageTaken,
		HealthRemaining: e.Health,
		ArmorRemaining:  e.Armor,
		HitGroup:        hitGroup,
	}

	// Store raw weapon information - weapon type and weapon class only
	// Assign directly to struct fields to ensure proper JSON serialization
	if e.Weapon != nil {
		damage.WeaponType = e.Weapon.Type
		damage.WeaponClass = e.Weapon.Class()
	}

	// Store attacker information (nullable for world/environment)
	if attacker := e.Attacker; attacker != nil {
		attackerSteamID := attacker.SteamID64
		damage.AttackerSteamID = &attackerSteamID
		damage.AttackerName = attacker.Name
		damage.AttackerTeam = attacker.Team
		damage.AttackerClanName = attackerClanName
		damage.AttackerLastPlaceName = playerLastPlaceName(attacker)

		if hasEntity(attacker) {
			pos := attacker.Position()
			damage.AttackerPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
		}
	}

	// Store victim position
	if hasEntity(e.Player) {
		pos := e.Player.Position()
		damage.VictimPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
	}

	h.events = append(h.events, damage)
}

// SetRoundNumber updates the round context for captured events.
func (h *DamageEventHandlerBronze) SetRoundNumber(roundNum int) {
	h.roundNum = roundNum
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *DamageEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// GetEvents returns all collected damage events.
func (h *DamageEventHandlerBronze) GetEvents() []models.DamageEventBronze {
	return h.events
}

// Reset clears the accumulated events.
func (h *DamageEventHandlerBronze) Reset() {
	h.events = h.events[:0]
}

// GetEventCount reports the number of collected events.
func (h *DamageEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}
