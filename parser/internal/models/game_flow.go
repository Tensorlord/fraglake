package models

// GamePhaseEvent tracks transitions between high-level game phases.
type GamePhaseEvent struct {
	Tick          int     `json:"tick"`
	GameTime      float64 `json:"game_time"`
	MatchID       string  `json:"match_id"`
	RoundNum      int     `json:"round_num"`
	PreviousPhase string  `json:"previous_phase,omitempty"`
	NewPhase      string  `json:"new_phase"`
}

// SideSwitchEvent captures instances where the teams swap sides (CT/T).
type SideSwitchEvent struct {
	Tick     int     `json:"tick"`
	GameTime float64 `json:"game_time"`
	MatchID  string  `json:"match_id"`
	RoundNum int     `json:"round_num"`
}

// FreezeTimeEvent records freeze-time windows at the start of rounds.
type FreezeTimeEvent struct {
	Tick            int     `json:"tick"`
	GameTime        float64 `json:"game_time"`
	MatchID         string  `json:"match_id"`
	RoundNum        int     `json:"round_num"`
	StartTick       int     `json:"start_tick"`
	EndTick         int     `json:"end_tick"`
	DurationTicks   int     `json:"duration_ticks"`
	StartGameTime   float64 `json:"start_game_time"`
	EndGameTime     float64 `json:"end_game_time"`
	DurationSeconds float64 `json:"duration_seconds"`
}
