package models

import (
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
)

// TeamState captures aggregate information for a team at a specific tick.
type TeamState struct {
	Tick           int     `json:"tick"`             // Game tick number
	GameTime       float64 `json:"game_time"`        // Elapsed game time in seconds
	MatchID        string  `json:"match_id"`         // Match identifier
	RoundNum       int     `json:"round_num"`        // Current round number
	RoundStartTick int     `json:"round_start_tick"` // Tick when the current round started
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`      // Seconds since round start (nullable)
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`        // Seconds since freeze end (nullable)
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"` // "freeze_end" or "round_start" (nullable)

	Team common.Team `json:"team"` // Team code (0=Unassigned, 1=Spectator, 2=T, 3=CT)

	Score          int    `json:"score"`           // Current score for the team
	Money          int    `json:"money"`           // Total team money
	EquipmentValue int    `json:"equipment_value"` // Total equipment value (alive players only)
	ClanName       string `json:"clan_name"`       // Clan/team name
	AlivePlayers   int    `json:"alive_players"`   // Alive player count
}
