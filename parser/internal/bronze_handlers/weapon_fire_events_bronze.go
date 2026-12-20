package bronze_handlers

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
)

// WeaponFireEventHandlerBronze accumulates weapon fire events (bronze layer - raw data only).
// This handler stores raw enum codes, applies sampling as configured, and raw values.
// All transformations are moved to the silver layer.
type WeaponFireEventHandlerBronze struct {
	matchID         string
	roundNum        int
	roundStartCount int
	clock           *roundclock.Clock
	bombClock       *bombclock.Clock
	events          []models.WeaponFireEventBronze

	roundStartTick int
	sampleRate     int
	eventsSeen     int
}

// NewWeaponFireEventHandlerBronze creates a handler bound to the supplied match identifier (bronze layer).
func NewWeaponFireEventHandlerBronze(matchID string, clock *roundclock.Clock, bombClock *bombclock.Clock) *WeaponFireEventHandlerBronze {
	return &WeaponFireEventHandlerBronze{
		matchID:    matchID,
		clock:      clock,
		bombClock:  bombClock,
		events:     make([]models.WeaponFireEventBronze, 0, 1024),
		sampleRate: 1, // Default to capturing all events
	}
}

// SetSampleRate sets the sampling rate for weapon fire events (1 = capture all, 5 = capture every 5th).
func (h *WeaponFireEventHandlerBronze) SetSampleRate(rate int) {
	h.sampleRate = rate
}

// HandleRoundStart records round start for time context.
func (h *WeaponFireEventHandlerBronze) HandleRoundStart(tick int) {
	h.roundStartTick = tick
}

// SetRoundNumber updates the current round number.
func (h *WeaponFireEventHandlerBronze) SetRoundNumber(round int) {
	h.roundNum = round
}

// SetRoundStartCount updates the round-instance counter used for newly captured events.
func (h *WeaponFireEventHandlerBronze) SetRoundStartCount(count int) {
	h.roundStartCount = count
}

// HandleWeaponFire transforms a demoinfocs weapon fire event into raw bronze model and stores it.
// REMOVED: Weapon name transformations - now stores raw enum codes and weapon strings
// REMOVED: Equipment class transformations - now stores raw enum codes
func (h *WeaponFireEventHandlerBronze) HandleWeaponFire(e events.WeaponFire, tick int, gameTime float64, roundTime float64, isBombPlanted bool, bombPlantTick int, bombTimeRemaining *float64, bombTimeSincePlant *float64, shooterClanName string) {
	if e.Shooter == nil {
		return
	}

	// Apply sampling if configured
	h.eventsSeen++
	if h.sampleRate > 1 && (h.eventsSeen-1)%h.sampleRate != 0 {
		return // Skip this event based on sampling rate
	}

	// Use the actual bomb plant tick passed from parser (not current weapon fire tick!)
	var plantTick *int
	if isBombPlanted && bombPlantTick > 0 {
		plantTick = &bombPlantTick
	}

	// Store raw values without transformation
	roundFromStart, roundFromFreezeEnd, roundSource := resolveRoundTimes(h.clock)
	event := models.WeaponFireEventBronze{
		Tick:                         tick,
		MatchID:                      h.matchID,
		RoundNum:                     h.roundNum,
		RoundStartCount:              h.roundStartCount,
		GameTime:                     gameTime,
		RoundStartTick:               h.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                isBombPlanted,
		BombPlantTick:                plantTick, // Use actual plant tick from parser
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,

		// Store raw shooter information
		ShooterSteamID:       e.Shooter.SteamID64,
		ShooterName:          e.Shooter.Name,
		ShooterTeam:          e.Shooter.Team,
		ShooterClanName:      shooterClanName,
		ShooterLastPlaceName: playerLastPlaceName(e.Shooter),
		ShooterViewX:         e.Shooter.ViewDirectionX(),
		ShooterViewY:         e.Shooter.ViewDirectionY(),

		// Store raw weapon information
		WeaponType:  common.EqUnknown,
		WeaponClass: common.EqClassUnknown,

		// Store ammo information
		AmmoInClip:  -1, // Will be set if available
		AmmoReserve: -1, // Will be set if available
	}

	// Set position if shooter has entity
	if e.Shooter.Entity != nil {
		pos := e.Shooter.Position()
		event.ShooterPos = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
	}

	// Store weapon string if available
	if e.Weapon != nil {
		weaponString := e.Weapon.String()
		event.WeaponString = &weaponString
		event.WeaponType = e.Weapon.Type
		event.WeaponClass = e.Weapon.Class()

		// Try to get ammo information
		if e.Weapon.AmmoInMagazine() >= 0 {
			event.AmmoInClip = e.Weapon.AmmoInMagazine()
		}
		if e.Weapon.AmmoReserve() >= 0 {
			event.AmmoReserve = e.Weapon.AmmoReserve()
		}
	}

	h.events = append(h.events, event)
}

// GetEvents returns the captured weapon fire events.
func (h *WeaponFireEventHandlerBronze) GetEvents() []models.WeaponFireEventBronze {
	return h.events
}

// GetEventCount returns the number of weapon fire events captured.
func (h *WeaponFireEventHandlerBronze) GetEventCount() int {
	return len(h.events)
}

// Reset clears captured events.
func (h *WeaponFireEventHandlerBronze) Reset() {
	h.events = h.events[:0]
	h.eventsSeen = 0
}
