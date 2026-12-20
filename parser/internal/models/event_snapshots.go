package models

import "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"

// EventIndex stores event-linked snapshot metadata for downstream joins.
type EventIndex struct {
	EventID                      string   `json:"event_id"`
	MatchID                      string   `json:"match_id"`
	RoundNum                     int      `json:"round_num"`
	Tick                         int      `json:"tick"`
	GameTime                     float64  `json:"game_time"`
	RoundStartTick               int      `json:"round_start_tick"`
	RoundTimeFromFreezeStart     *float64 `json:"round_time_from_freeze_start"`
	RoundTimeFromFreezeEnd       *float64 `json:"round_time_from_freeze_end"`
	RoundTimeFromFreezeEndSource *string  `json:"round_time_from_freeze_end_source"`
	IsBombPlanted                bool     `json:"is_bomb_planted"`
	BombPlantTick                *int     `json:"bomb_plant_tick"`
	BombTimeRemaining            *float64 `json:"bomb_time_remaining"`
	BombTimeSincePlant           *float64 `json:"bomb_time_since_plant"`
	EventType                    string   `json:"event_type"`
	EventSubtype                 string   `json:"event_subtype"`
	SourceTable                  string   `json:"source_table"`
}

// PlayerEventState captures the same payload as PlayerState, linked to an owning event.
type PlayerEventState struct {
	EventID                      string          `json:"event_id"`
	EventType                    string          `json:"event_type"`
	EventSubtype                 string          `json:"event_subtype"`
	SourceTable                  string          `json:"source_table"`
	Tick                         int             `json:"tick"`
	GameTime                     float64         `json:"game_time"`
	MatchID                      string          `json:"match_id"`
	RoundNum                     int             `json:"round_num"`
	RoundTimeFromFreezeEnd       float64         `json:"round_time_from_freeze_end"`
	RoundTimeFromFreezeEndSource string          `json:"round_time_from_freeze_end_source"`
	Interpolated                 bool            `json:"interpolated,omitempty"`
	SteamID64                    uint64          `json:"steam_id_64"`
	Name                         string          `json:"player_name"`
	Team                         common.Team     `json:"team"`
	ClanName                     string          `json:"clan_name"`
	LastPlaceName                string          `json:"last_place_name"`
	Position                     Position        `json:"position"`
	ViewX                        float32         `json:"view_x"`
	ViewY                        float32         `json:"view_y"`
	Health                       int             `json:"health"`
	Armor                        int             `json:"armor"`
	ArmorType                    string          `json:"armor_type"`
	HasHelmet                    bool            `json:"has_helmet"`
	HasDefuseKit                 bool            `json:"has_defuse_kit"`
	Money                        int             `json:"money"`
	EquipmentValue               int             `json:"equipment_value"`
	ActiveWeapon                 string          `json:"active_weapon"`
	IsAlive                      bool            `json:"is_alive"`
	IsDucking                    bool            `json:"is_ducking"`
	IsScoped                     bool            `json:"is_scoped"`
	IsWalking                    bool            `json:"is_walking"`
	IsDefusing                   bool            `json:"is_defusing"`
	IsPlanting                   bool            `json:"is_planting"`
	Inventory                    PlayerInventory `json:"inventory,omitempty"`
}

// TeamEventState captures the same payload as TeamState, linked to an owning event.
type TeamEventState struct {
	EventID                      string      `json:"event_id"`
	EventType                    string      `json:"event_type"`
	EventSubtype                 string      `json:"event_subtype"`
	SourceTable                  string      `json:"source_table"`
	Tick                         int         `json:"tick"`
	GameTime                     float64     `json:"game_time"`
	MatchID                      string      `json:"match_id"`
	RoundNum                     int         `json:"round_num"`
	RoundStartTick               int         `json:"round_start_tick"`
	RoundTimeFromFreezeStart     *float64    `json:"round_time_from_freeze_start"`
	RoundTimeFromFreezeEnd       *float64    `json:"round_time_from_freeze_end"`
	RoundTimeFromFreezeEndSource *string     `json:"round_time_from_freeze_end_source"`
	Team                         common.Team `json:"team"`
	Score                        int         `json:"score"`
	Money                        int         `json:"money"`
	EquipmentValue               int         `json:"equipment_value"`
	ClanName                     string      `json:"clan_name"`
	AlivePlayers                 int         `json:"alive_players"`
}
