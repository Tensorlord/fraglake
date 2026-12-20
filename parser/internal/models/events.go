package models

// KillEvent represents a player kill
type KillEvent struct {
	// Context
	Tick               int     `json:"tick"`                  // Game tick when kill occurred
	MatchID            string  `json:"match_id"`              // Match identifier
	RoundNum           int     `json:"round_num"`             // Round number
	GameTime           float64 `json:"game_time"`             // Game time in seconds
	RoundTime          float64 `json:"round_time"`            // Time elapsed in current round (seconds)
	IsBombPlanted      bool    `json:"is_bomb_planted"`       // Whether the bomb is currently planted
	BombTimeRemaining  float64 `json:"bomb_time_remaining"`   // Seconds left until detonation (0 when not planted)
	BombTimeSincePlant float64 `json:"bomb_time_since_plant"` // Seconds elapsed since the bomb was planted

	// Killer information
	KillerSteamID       uint64   `json:"killer_steam_id"`        // Killer's Steam ID
	KillerName          string   `json:"killer_name"`            // Killer's name
	KillerTeam          string   `json:"killer_team"`            // Killer's team ("CT" or "T")
	KillerLastPlaceName string   `json:"killer_last_place_name"` // Killer's last known place name
	KillerPos           Position `json:"killer_pos"`             // Killer's position
	KillerViewX         float32  `json:"killer_view_x"`          // Killer's view angle yaw
	KillerViewY         float32  `json:"killer_view_y"`          // Killer's view angle pitch

	// Victim information
	VictimSteamID       uint64   `json:"victim_steam_id"`        // Victim's Steam ID
	VictimName          string   `json:"victim_name"`            // Victim's name
	VictimTeam          string   `json:"victim_team"`            // Victim's team ("CT" or "T")
	VictimLastPlaceName string   `json:"victim_last_place_name"` // Victim's last known place name
	VictimPos           Position `json:"victim_pos"`             // Victim's position
	VictimViewX         float32  `json:"victim_view_x"`          // Victim's view angle yaw
	VictimViewY         float32  `json:"victim_view_y"`          // Victim's view angle pitch

	// Assister information (optional)
	AssisterSteamID       uint64 `json:"assister_steam_id,omitempty"`        // Assister's Steam ID (0 if none)
	AssisterName          string `json:"assister_name,omitempty"`            // Assister's name
	AssisterLastPlaceName string `json:"assister_last_place_name,omitempty"` // Assister's last known place name

	// Weapon and kill details
	Weapon           string `json:"weapon"`            // Weapon used (e.g., "AK-47")
	WeaponClass      string `json:"weapon_class"`      // Weapon class (e.g., "Rifle")
	IsHeadshot       bool   `json:"is_headshot"`       // Was it a headshot
	PenetrationCount int    `json:"penetration_count"` // Wallbang count (0 = no wallbang)

	// Special kill types
	IsWallbang     bool `json:"is_wallbang"`      // Kill through wall
	IsTeamKill     bool `json:"is_team_kill"`     // Killed teammate
	IsSuicide      bool `json:"is_suicide"`       // Killed self
	IsKnifeKill    bool `json:"is_knife_kill"`    // Knife kill
	IsNoscope      bool `json:"is_noscope"`       // Noscope sniper kill
	IsThroughSmoke bool `json:"is_through_smoke"` // Kill through smoke
	AssistedFlash  bool `json:"assisted_flash"`   // Kill was assisted by flash
	AttackerBlind  bool `json:"attacker_blind"`   // Attacker was blind during kill

	// Distance
	Distance float64 `json:"distance"` // Distance between killer and victim
}

// DamageEvent represents damage dealt to a player
type DamageEvent struct {
	// Context
	Tick               int     `json:"tick"`                  // Game tick when damage occurred
	MatchID            string  `json:"match_id"`              // Match identifier
	RoundNum           int     `json:"round_num"`             // Round number
	GameTime           float64 `json:"game_time"`             // Game time in seconds
	RoundTime          float64 `json:"round_time"`            // Time elapsed in current round (seconds)
	IsBombPlanted      bool    `json:"is_bomb_planted"`       // Whether the bomb is currently planted
	BombTimeRemaining  float64 `json:"bomb_time_remaining"`   // Seconds left until detonation (0 when not planted)
	BombTimeSincePlant float64 `json:"bomb_time_since_plant"` // Seconds elapsed since the bomb was planted

	// Attacker information
	AttackerSteamID       uint64   `json:"attacker_steam_id"`        // Attacker's Steam ID
	AttackerName          string   `json:"attacker_name"`            // Attacker's name
	AttackerTeam          string   `json:"attacker_team"`            // Attacker's team
	AttackerLastPlaceName string   `json:"attacker_last_place_name"` // Attacker's last known place name
	AttackerPos           Position `json:"attacker_pos"`             // Attacker's position

	// Victim information
	VictimSteamID       uint64   `json:"victim_steam_id"`        // Victim's Steam ID
	VictimName          string   `json:"victim_name"`            // Victim's name
	VictimTeam          string   `json:"victim_team"`            // Victim's team
	VictimLastPlaceName string   `json:"victim_last_place_name"` // Victim's last known place name
	VictimPos           Position `json:"victim_pos"`             // Victim's position

	// Damage details
	Weapon          string `json:"weapon"`           // Weapon used
	HealthDamage    int    `json:"health_damage"`    // Health damage dealt
	ArmorDamage     int    `json:"armor_damage"`     // Armor damage dealt
	HealthRemaining int    `json:"health_remaining"` // Victim's health after damage
	ArmorRemaining  int    `json:"armor_remaining"`  // Victim's armor after damage

	// Hit location
	HitGroup string `json:"hit_group"` // "Head", "Chest", "Stomach", "LeftArm", "RightArm", "LeftLeg", "RightLeg"

	// Flags
	IsTeamDamage bool `json:"is_team_damage"` // Damage to teammate
	IsFallDamage bool `json:"is_fall_damage"` // Fall damage
}

// GrenadeEvent represents a grenade throw and explosion/effect
type GrenadeEvent struct {
	// Context
	Tick               int     `json:"tick"`                  // Game tick when thrown
	MatchID            string  `json:"match_id"`              // Match identifier
	RoundNum           int     `json:"round_num"`             // Round number
	GameTime           float64 `json:"game_time"`             // Game time (seconds) when thrown
	RoundTime          float64 `json:"round_time"`            // Time elapsed in current round (seconds)
	IsBombPlanted      bool    `json:"is_bomb_planted"`       // Whether the bomb is currently planted
	BombTimeRemaining  float64 `json:"bomb_time_remaining"`   // Seconds left until detonation (0 when not planted)
	BombTimeSincePlant float64 `json:"bomb_time_since_plant"` // Seconds elapsed since the bomb was planted

	// Identifier for linking follow-up events
	ProjectileID int64 `json:"projectile_id"`

	// Thrower information
	ThrowerSteamID       uint64   `json:"thrower_steam_id"`        // Thrower's Steam ID
	ThrowerName          string   `json:"thrower_name"`            // Thrower's name
	ThrowerTeam          string   `json:"thrower_team"`            // Thrower's team
	ThrowerLastPlaceName string   `json:"thrower_last_place_name"` // Thrower's last known place name
	ThrowPosition        Position `json:"throw_position"`          // Position where grenade was thrown

	// Grenade details
	GrenadeType string `json:"grenade_type"` // "HE", "Flash", "Smoke", "Molotov", "Incendiary", "Decoy"

	// Effect/explosion details
	ExplodePosition Position `json:"explode_position,omitempty"` // Where it exploded/landed
	ExplodeTick     int      `json:"explode_tick,omitempty"`     // When it exploded

	// Trajectory
	Trajectory []Position `json:"trajectory,omitempty"` // Path of grenade (optional)

	// Effect duration (for smokes/molotovs)
	StartTick int `json:"start_tick,omitempty"` // When effect started
	EndTick   int `json:"end_tick,omitempty"`   // When effect ended

	// Related damage ticks (HE/Incendiary aftermath)
	DamageTicks []int `json:"damage_ticks,omitempty"`
}

// FlashEvent represents a player being flashed
type FlashEvent struct {
	// Context
	Tick               int     `json:"tick"`                  // Game tick
	MatchID            string  `json:"match_id"`              // Match identifier
	RoundNum           int     `json:"round_num"`             // Round number
	GameTime           float64 `json:"game_time"`             // Game time in seconds
	RoundTime          float64 `json:"round_time"`            // Time elapsed in current round (seconds)
	IsBombPlanted      bool    `json:"is_bomb_planted"`       // Whether the bomb is currently planted
	BombTimeRemaining  float64 `json:"bomb_time_remaining"`   // Seconds left until detonation (0 when not planted)
	BombTimeSincePlant float64 `json:"bomb_time_since_plant"` // Seconds elapsed since the bomb was planted

	// Flasher (attacker) information
	FlasherSteamID       uint64   `json:"flasher_steam_id"`        // Flasher's Steam ID
	FlasherName          string   `json:"flasher_name"`            // Flasher's name
	FlasherTeam          string   `json:"flasher_team"`            // Flasher's team
	FlasherLastPlaceName string   `json:"flasher_last_place_name"` // Flasher's last known place name
	FlasherPos           Position `json:"flasher_pos"`             // Flasher's position

	// Flashed (victim) information
	FlashedSteamID       uint64   `json:"flashed_steam_id"`        // Victim's Steam ID
	FlashedName          string   `json:"flashed_name"`            // Victim's name
	FlashedTeam          string   `json:"flashed_team"`            // Victim's team
	FlashedLastPlaceName string   `json:"flashed_last_place_name"` // Flashed player's last known place name
	FlashedPos           Position `json:"flashed_pos"`             // Victim's position

	// Flash details
	Duration float64 `json:"duration"` // Flash duration in seconds

	// Flags
	IsTeamFlash bool `json:"is_team_flash"` // Flashed a teammate
}

// BombEvent represents bomb-related events
type BombEvent struct {
	// Context
	Tick               int     `json:"tick"`                  // Game tick
	MatchID            string  `json:"match_id"`              // Match identifier
	RoundNum           int     `json:"round_num"`             // Round number
	GameTime           float64 `json:"game_time"`             // Game time in seconds
	RoundTime          float64 `json:"round_time"`            // Time elapsed in current round (seconds)
	IsBombPlanted      bool    `json:"is_bomb_planted"`       // Whether the bomb is currently planted
	BombTimeRemaining  float64 `json:"bomb_time_remaining"`   // Seconds left until detonation (0 when not planted)
	BombTimeSincePlant float64 `json:"bomb_time_since_plant"` // Seconds elapsed since the bomb was planted

	// Event type
	EventType string `json:"event_type"` // "plant", "defuse", "explode", "pickup", "drop"

	// Player information
	PlayerSteamID       uint64 `json:"player_steam_id,omitempty"`        // Player's Steam ID
	PlayerName          string `json:"player_name,omitempty"`            // Player's name
	PlayerTeam          string `json:"player_team,omitempty"`            // Player's team
	PlayerLastPlaceName string `json:"player_last_place_name,omitempty"` // Player's last known place name

	// Position
	Position Position `json:"position"` // Where the event occurred

	// Site
	Site string `json:"site,omitempty"` // "A" or "B"

	// Timing (for plant/defuse)
	StartTick int `json:"start_tick,omitempty"` // When action started
	EndTick   int `json:"end_tick,omitempty"`   // When action completed
}

// WeaponFireEvent represents a weapon being fired
type WeaponFireEvent struct {
	// Context
	Tick               int     `json:"tick"`                  // Game tick
	MatchID            string  `json:"match_id"`              // Match identifier
	RoundNum           int     `json:"round_num"`             // Round number
	GameTime           float64 `json:"game_time"`             // Game time in seconds
	RoundTime          float64 `json:"round_time"`            // Time elapsed in current round (seconds)
	IsBombPlanted      bool    `json:"is_bomb_planted"`       // Whether the bomb is currently planted
	BombTimeRemaining  float64 `json:"bomb_time_remaining"`   // Seconds left until detonation (0 when not planted)
	BombTimeSincePlant float64 `json:"bomb_time_since_plant"` // Seconds elapsed since the bomb was planted

	// Shooter information
	ShooterSteamID       uint64   `json:"shooter_steam_id"`        // Shooter's Steam ID
	ShooterName          string   `json:"shooter_name"`            // Shooter's name
	ShooterTeam          string   `json:"shooter_team"`            // Shooter's team
	ShooterLastPlaceName string   `json:"shooter_last_place_name"` // Shooter's last known place name
	ShooterPos           Position `json:"shooter_pos"`             // Shooter's position
	ShooterViewX         float32  `json:"shooter_view_x"`          // View angle yaw
	ShooterViewY         float32  `json:"shooter_view_y"`          // View angle pitch

	// Weapon details
	Weapon      string `json:"weapon"`       // Weapon name
	WeaponClass string `json:"weapon_class"` // Weapon class

	// Ammo
	AmmoInClip  int `json:"ammo_in_clip"` // Rounds left in the magazine after the shot
	AmmoReserve int `json:"ammo_reserve"` // Reserve ammo
}
