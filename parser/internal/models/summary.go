package models

// RoundSummary contains aggregated statistics for a single round
type RoundSummary struct {
	// Identifiers
	MatchID  string `json:"match_id"`  // Match identifier
	RoundNum int    `json:"round_num"` // Round number

	// Timing
	StartTick int `json:"start_tick"` // Tick when round started
	EndTick   int `json:"end_tick"`   // Tick when round ended
	Duration  int `json:"duration"`   // Round duration in ticks
	// Configuration
	TimeLimitSeconds int    `json:"time_limit_seconds"`        // Round time limit in seconds
	RoundObjective   string `json:"round_objective,omitempty"` // Objective descriptor (e.g., "bomb")

	// Round outcome
	Winner    string `json:"winner"`     // "CT" or "T"
	WinReason string `json:"win_reason"` // "Elimination", "BombDefused", "BombExploded", "TimeExpired", etc.

	// Scores after this round
	ScoreCT int `json:"score_ct"` // CT score after round
	ScoreT  int `json:"score_t"`  // T score after round

	// Economy
	StartMoneyCT int `json:"start_money_ct"` // CT team total money at round start
	StartMoneyT  int `json:"start_money_t"`  // T team total money at round start
	EquipValueCT int `json:"equip_value_ct"` // CT team equipment value
	EquipValueT  int `json:"equip_value_t"`  // T team equipment value

	// Player statistics
	PlayerStats []PlayerRoundStats `json:"player_stats"` // Per-player stats for this round

	// Round events summary
	TotalKills    int `json:"total_kills"`    // Total kills in round
	TotalDamage   int `json:"total_damage"`   // Total damage dealt
	HeadshotKills int `json:"headshot_kills"` // Headshot kills
	WallbangKills int `json:"wallbang_kills"` // Wallbang kills

	// Opening kill
	OpeningKillTick      int    `json:"opening_kill_tick,omitempty"`       // Tick of first kill
	OpeningKillerSteamID uint64 `json:"opening_killer_steam_id,omitempty"` // Who got opening kill
	OpeningVictimSteamID uint64 `json:"opening_victim_steam_id,omitempty"` // Who died first

	// Bomb
	BombPlanted  bool   `json:"bomb_planted"`        // Was bomb planted
	BombSite     string `json:"bomb_site,omitempty"` // "A" or "B"
	BombDefused  bool   `json:"bomb_defused"`        // Was bomb defused
	BombExploded bool   `json:"bomb_exploded"`       // Did bomb explode

	// Clutch situation
	IsClutch      bool   `json:"is_clutch"`                // Was there a clutch (1vX)
	ClutchPlayer  uint64 `json:"clutch_player,omitempty"`  // SteamID of clutcher
	ClutchWon     bool   `json:"clutch_won"`               // Did clutcher win
	ClutchEnemies int    `json:"clutch_enemies,omitempty"` // How many enemies (1v1, 1v2, etc.)

	// MVP
	MVPSteamID uint64 `json:"mvp_steam_id,omitempty"` // Round MVP
	MVPReason  string `json:"mvp_reason,omitempty"`   // Why they got MVP
}

// PlayerRoundStats contains per-player statistics for a single round
type PlayerRoundStats struct {
	SteamID64     uint64 `json:"steam_id_64"`     // Player's Steam ID
	Name          string `json:"name"`            // Player's name
	Team          string `json:"team"`            // Player's team
	LastPlaceName string `json:"last_place_name"` // Player's last known place name

	// Combat stats
	Kills     int `json:"kills"`     // Kills this round
	Deaths    int `json:"deaths"`    // Deaths this round (0 or 1)
	Assists   int `json:"assists"`   // Assists this round
	Damage    int `json:"damage"`    // Total damage dealt
	Headshots int `json:"headshots"` // Headshot kills
	Wallbangs int `json:"wallbangs"` // Wallbang kills

	// Utility
	FlashAssists   int `json:"flash_assists"`   // Flash assists
	UtilityDamage  int `json:"utility_damage"`  // Damage from grenades
	GrenadesThrown int `json:"grenades_thrown"` // Total grenades thrown

	// Survival
	Survived bool `json:"survived"` // Did player survive the round

	// Opening duel
	GotOpeningKill  bool `json:"got_opening_kill"`  // Got first kill
	GotOpeningDeath bool `json:"got_opening_death"` // Died first

	// Economy
	MoneySpent     int `json:"money_spent"`     // Money spent this round
	EquipmentValue int `json:"equipment_value"` // Total equipment value
}

// MatchSummary contains aggregated statistics for the entire match
type MatchSummary struct {
	// Match info
	MatchID string `json:"match_id"` // Match identifier
	MapName string `json:"map_name"` // Map played

	// Final scores
	ScoreCT int    `json:"score_ct"` // CT final score
	ScoreT  int    `json:"score_t"`  // T final score
	Winner  string `json:"winner"`   // "CT" or "T"

	// Match duration
	TotalRounds int `json:"total_rounds"` // Total rounds played
	TotalTicks  int `json:"total_ticks"`  // Total ticks

	// Player statistics
	PlayerStats []PlayerMatchStats `json:"player_stats"` // Per-player match stats

	// Weapon statistics
	WeaponStats []WeaponStats `json:"weapon_stats"` // Per-weapon stats

	// Team statistics
	TeamCTStats TeamStats `json:"team_ct_stats"` // CT team stats
	TeamTStats  TeamStats `json:"team_t_stats"`  // T team stats
}

// PlayerMatchStats contains per-player statistics for the entire match
type PlayerMatchStats struct {
	// Player info
	SteamID64     uint64 `json:"steam_id_64"`     // Player's Steam ID
	Name          string `json:"name"`            // Player's name
	Team          string `json:"team"`            // Player's team
	LastPlaceName string `json:"last_place_name"` // Player's last known place name

	// Basic stats
	Kills   int `json:"kills"`   // Total kills
	Deaths  int `json:"deaths"`  // Total deaths
	Assists int `json:"assists"` // Total assists
	Score   int `json:"score"`   // In-game score
	MVPs    int `json:"mvps"`    // MVP count

	// Advanced combat stats
	Headshots       int     `json:"headshots"`        // Headshot kills
	HeadshotPercent float64 `json:"headshot_percent"` // Headshot %
	TotalDamage     int     `json:"total_damage"`     // Total damage dealt
	ADR             float64 `json:"adr"`              // Average Damage per Round
	KDRatio         float64 `json:"kd_ratio"`         // Kill/Death ratio

	// Opening duels
	OpeningKills    int     `json:"opening_kills"`     // First kills
	OpeningDeaths   int     `json:"opening_deaths"`    // First deaths
	OpeningKillRate float64 `json:"opening_kill_rate"` // Success rate

	// Utility
	FlashAssists   int `json:"flash_assists"`   // Total flash assists
	UtilityDamage  int `json:"utility_damage"`  // Grenade damage
	EnemiesFlashed int `json:"enemies_flashed"` // Enemies flashed

	// Clutches
	ClutchesWon  int `json:"clutches_won"`   // Clutches won
	ClutchesLost int `json:"clutches_lost"`  // Clutches lost
	Clutch1v1Won int `json:"clutch_1v1_won"` // 1v1 clutches won
	Clutch1v2Won int `json:"clutch_1v2_won"` // 1v2 clutches won
	Clutch1v3Won int `json:"clutch_1v3_won"` // 1v3 clutches won

	// KAST (Kill/Assist/Survive/Trade)
	KASTRounds  int     `json:"kast_rounds"`  // Rounds with K/A/S/T
	KASTPercent float64 `json:"kast_percent"` // KAST %

	// Economy
	TotalMoneySpent int     `json:"total_money_spent"` // Total money spent
	MoneyPerRound   float64 `json:"money_per_round"`   // Average money per round
}

// WeaponStats contains statistics for a specific weapon
type WeaponStats struct {
	Weapon      string `json:"weapon"`       // Weapon name
	WeaponClass string `json:"weapon_class"` // Weapon class

	Kills      int `json:"kills"`       // Total kills
	Headshots  int `json:"headshots"`   // Headshot kills
	Damage     int `json:"damage"`      // Total damage
	ShotsFired int `json:"shots_fired"` // Shots fired

	HeadshotPercent float64 `json:"headshot_percent"` // Headshot %
	AvgDamage       float64 `json:"avg_damage"`       // Average damage per hit
}

// TeamStats contains aggregated team statistics
type TeamStats struct {
	Team string `json:"team"` // "CT" or "T"

	// Round wins
	RoundsWon   int `json:"rounds_won"`    // Total rounds won
	RoundsLost  int `json:"rounds_lost"`   // Total rounds lost
	RoundsWonCT int `json:"rounds_won_ct"` // Rounds won as CT
	RoundsWonT  int `json:"rounds_won_t"`  // Rounds won as T

	// Win reasons
	WinsByElimination int `json:"wins_by_elimination"`  // Elimination wins
	WinsByBombDefuse  int `json:"wins_by_bomb_defuse"`  // Defuse wins (CT)
	WinsByBombExplode int `json:"wins_by_bomb_explode"` // Bomb explosion wins (T)
	WinsByTime        int `json:"wins_by_time"`         // Time expiration wins (CT)

	// Combat
	TotalKills     int `json:"total_kills"`      // Total kills
	TotalDeaths    int `json:"total_deaths"`     // Total deaths
	TotalAssists   int `json:"total_assists"`    // Total assists
	TotalDamage    int `json:"total_damage"`     // Total damage
	TeamKillDamage int `json:"team_kill_damage"` // Friendly fire damage

	// Opening duels
	OpeningKills       int     `json:"opening_kills"`         // Opening kills
	OpeningDeaths      int     `json:"opening_deaths"`        // Opening deaths
	OpeningDuelWinRate float64 `json:"opening_duel_win_rate"` // Opening duel success %

	// Clutches
	ClutchesWon  int `json:"clutches_won"`  // Clutches won
	ClutchesLost int `json:"clutches_lost"` // Clutches lost

	// Bomb (for T side)
	BombPlants     int `json:"bomb_plants"`     // Bomb plants
	BombDefuses    int `json:"bomb_defuses"`    // Bomb defuses
	BombExplosions int `json:"bomb_explosions"` // Bomb explosions

	// Economy
	TotalMoneySpent       int     `json:"total_money_spent"`         // Total money spent
	AvgMoneyPerRound      float64 `json:"avg_money_per_round"`       // Average money per round
	AvgEquipValuePerRound float64 `json:"avg_equip_value_per_round"` // Average equipment value
}
