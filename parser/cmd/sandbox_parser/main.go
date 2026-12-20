package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

type roundClock struct {
	startTick int
	startTime time.Duration
	ready     bool
}

type killDebug struct {
	Tick               int          `json:"tick"`
	GameTimeSeconds    float64      `json:"game_time_seconds"`
	RoundTimeStart     *float64     `json:"round_time_from_start_seconds,omitempty"`
	RoundTimeFreezeEnd *float64     `json:"round_time_from_freeze_end_seconds,omitempty"`
	RoundNumber        int          `json:"round_number,omitempty"`
	Weapon             string       `json:"weapon"`
	IsHeadshot         bool         `json:"is_headshot"`
	Killer             *playerDebug `json:"killer,omitempty"`
	Victim             *playerDebug `json:"victim,omitempty"`
}

type playerDebug struct {
	SteamID64 uint64   `json:"steam_id_64"`
	Name      string   `json:"name"`
	Team      string   `json:"team"`
	Armor     int      `json:"armor"`
	HasHelmet bool     `json:"has_helmet"`
	HasDefuse bool     `json:"has_defuse"`
	Weapons   []string `json:"weapons"`
}

type bombDebug struct {
	Event              string       `json:"event"`
	Tick               int          `json:"tick"`
	GameTimeSeconds    float64      `json:"game_time_seconds"`
	RoundTimeStart     *float64     `json:"round_time_from_start_seconds,omitempty"`
	RoundTimeFreezeEnd *float64     `json:"round_time_from_freeze_end_seconds,omitempty"`
	RoundNumber        int          `json:"round_number,omitempty"`
	Site               string       `json:"site"`
	Player             *playerDebug `json:"player,omitempty"`
}

type playerRef struct {
	SteamID64 uint64 `json:"steam_id_64"`
	Name      string `json:"name"`
	Team      string `json:"team"`
	Clan      string `json:"clan,omitempty"`
}

type damageDebug struct {
	Tick               int        `json:"tick"`
	GameTimeSeconds    float64    `json:"game_time_seconds"`
	RoundTimeStart     *float64   `json:"round_time_from_start_seconds,omitempty"`
	RoundTimeFreezeEnd *float64   `json:"round_time_from_freeze_end_seconds,omitempty"`
	RoundNumber        int        `json:"round_number,omitempty"`
	Attacker           *playerRef `json:"attacker,omitempty"`
	Victim             *playerRef `json:"victim,omitempty"`
	Weapon             string     `json:"weapon"`
	WeaponString       string     `json:"weapon_string"`
	Health             int        `json:"health"`
	Armor              int        `json:"armor"`
	HealthDamage       int        `json:"health_damage"`
	ArmorDamage        int        `json:"armor_damage"`
	HealthDamageTaken  int        `json:"health_damage_taken"`
	ArmorDamageTaken   int        `json:"armor_damage_taken"`
	HitGroup           string     `json:"hit_group"`
}

type infernoDebug struct {
	Event              string   `json:"event"`
	Tick               int      `json:"tick"`
	GameTimeSeconds    float64  `json:"game_time_seconds"`
	RoundTimeStart     *float64 `json:"round_time_from_start_seconds,omitempty"`
	RoundTimeFreezeEnd *float64 `json:"round_time_from_freeze_end_seconds,omitempty"`
	RoundNumber        int      `json:"round_number,omitempty"`
	GrenadeType        string   `json:"grenade_type"`
	LastExplodeTick    *int     `json:"last_explode_tick,omitempty"`
	InfernoEntityID    *int     `json:"inferno_entity_id,omitempty"`
}

type grenadeThrowDebug struct {
	Event              string     `json:"event"`
	Tick               int        `json:"tick"`
	GameTimeSeconds    float64    `json:"game_time_seconds"`
	RoundTimeStart     *float64   `json:"round_time_from_start_seconds,omitempty"`
	RoundTimeFreezeEnd *float64   `json:"round_time_from_freeze_end_seconds,omitempty"`
	RoundNumber        int        `json:"round_number,omitempty"`
	GrenadeType        string     `json:"grenade_type"`
	ProjectileID       int64      `json:"projectile_id"`
	Trajectory         []position `json:"trajectory,omitempty"`
	Trajectory2        []position `json:"trajectory2,omitempty"`
}

type position struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
	Z float64 `json:"z"`
}

func main() {
	demoPath := flag.String("demo", "", "Path to .dem file")
	eventsFlag := flag.String("events", "kill", "Comma-separated events to print: kill,damage,round,bomb,inferno,grenade")
	limit := flag.Int("limit", 50, "Max events to print per event type")
	flag.Parse()

	if *demoPath == "" {
		fmt.Fprintln(os.Stderr, "-demo is required")
		os.Exit(1)
	}

	enabled := map[string]bool{}
	for _, item := range strings.Split(*eventsFlag, ",") {
		item = strings.TrimSpace(strings.ToLower(item))
		if item != "" {
			enabled[item] = true
		}
	}

	file, err := os.Open(*demoPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to open demo: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	parser := dem.NewParser(file)
	defer parser.Close()

	var roundStart roundClock
	var freezeEnd roundClock
	killCount := 0
	damageCount := 0
	roundCount := 0
	bombCount := 0
	infernoCount := 0
	grenadeCount := 0
	currentRound := 0
	projectileTypeByID := map[int64]common.EquipmentType{}
	lastExplodedByType := map[string]int{}

	parser.RegisterEventHandler(func(e events.RoundStart) {
		tick, now := currentTickAndTime(parser)
		roundStart = roundClock{startTick: tick, startTime: now, ready: true}
		currentRound++
		if enabled["round"] && roundCount < *limit {
			roundCount++
			out := map[string]interface{}{
				"event":    "round_start",
				"tick":     tick,
				"time_sec": now.Seconds(),
				"round":    currentRound,
			}
			printJSON(out)
		}
	})

	parser.RegisterEventHandler(func(events.RoundFreezetimeEnd) {
		tick, now := currentTickAndTime(parser)
		freezeEnd = roundClock{startTick: tick, startTime: now, ready: true}
		if enabled["round"] && roundCount < *limit {
			roundCount++
			out := map[string]interface{}{
				"event":    "round_freezetime_end",
				"tick":     tick,
				"time_sec": now.Seconds(),
			}
			printJSON(out)
		}
	})

	parser.RegisterEventHandler(func(e events.Kill) {
		if !enabled["kill"] || killCount >= *limit {
			return
		}

		tick, now := currentTickAndTime(parser)

		var roundFromStart *float64
		if roundStart.ready {
			v := (now - roundStart.startTime).Seconds()
			if v < 0 {
				v = 0
			}
			roundFromStart = &v
		}

		var roundFromFreeze *float64
		if freezeEnd.ready {
			v := (now - freezeEnd.startTime).Seconds()
			if v < 0 {
				v = 0
			}
			roundFromFreeze = &v
		}

		kill := killDebug{
			Tick:               tick,
			GameTimeSeconds:    now.Seconds(),
			RoundTimeStart:     roundFromStart,
			RoundTimeFreezeEnd: roundFromFreeze,
			RoundNumber:        currentRound,
			Weapon:             safeWeaponString(e.Weapon),
			IsHeadshot:         e.IsHeadshot,
		}

		if e.Killer != nil {
			kill.Killer = buildPlayerDebug(e.Killer)
		}
		if e.Victim != nil {
			kill.Victim = buildPlayerDebug(e.Victim)
		}

		killCount++
		printJSON(kill)
	})

	parser.RegisterEventHandler(func(e events.PlayerHurt) {
		if !enabled["damage"] || damageCount >= *limit {
			return
		}
		if e.Attacker == nil || e.Player == nil {
			return
		}
		if isSelfDamage(e.Attacker, e.Player) {
			return
		}
		if isSameClanDamage(e.Attacker, e.Player) {
			return
		}

		tick, now := currentTickAndTime(parser)
		roundFromStart, roundFromFreeze := roundTimes(now, roundStart, freezeEnd)

		out := damageDebug{
			Tick:               tick,
			GameTimeSeconds:    now.Seconds(),
			RoundTimeStart:     roundFromStart,
			RoundTimeFreezeEnd: roundFromFreeze,
			RoundNumber:        currentRound,
			Attacker:           buildPlayerRef(e.Attacker),
			Victim:             buildPlayerRef(e.Player),
			Weapon:             safeWeaponString(e.Weapon),
			WeaponString:       e.WeaponString,
			Health:             e.Health,
			Armor:              e.Armor,
			HealthDamage:       e.HealthDamage,
			ArmorDamage:        e.ArmorDamage,
			HealthDamageTaken:  e.HealthDamageTaken,
			ArmorDamageTaken:   e.ArmorDamageTaken,
			HitGroup:           hitGroupString(e.HitGroup),
		}

		damageCount++
		printJSON(out)
	})

	parser.RegisterEventHandler(func(e events.BombPlanted) {
		if !enabled["bomb"] || bombCount >= *limit {
			return
		}

		tick, now := currentTickAndTime(parser)
		roundFromStart, roundFromFreeze := roundTimes(now, roundStart, freezeEnd)

		out := bombDebug{
			Event:              "bomb_planted",
			Tick:               tick,
			GameTimeSeconds:    now.Seconds(),
			RoundTimeStart:     roundFromStart,
			RoundTimeFreezeEnd: roundFromFreeze,
			RoundNumber:        currentRound,
			Site:               siteString(e.Site),
		}
		if e.Player != nil {
			out.Player = buildPlayerDebug(e.Player)
		}

		bombCount++
		printJSON(out)
	})

	parser.RegisterEventHandler(func(e events.BombDefused) {
		if !enabled["bomb"] || bombCount >= *limit {
			return
		}

		tick, now := currentTickAndTime(parser)
		roundFromStart, roundFromFreeze := roundTimes(now, roundStart, freezeEnd)

		out := bombDebug{
			Event:              "bomb_defused",
			Tick:               tick,
			GameTimeSeconds:    now.Seconds(),
			RoundTimeStart:     roundFromStart,
			RoundTimeFreezeEnd: roundFromFreeze,
			RoundNumber:        currentRound,
			Site:               siteString(e.Site),
		}
		if e.Player != nil {
			out.Player = buildPlayerDebug(e.Player)
		}

		bombCount++
		printJSON(out)
	})

	// Track grenade projectile types to associate destroy/explode to grenade type.
	parser.RegisterEventHandler(func(e events.GrenadeProjectileThrow) {
		if e.Projectile == nil || e.Projectile.WeaponInstance == nil {
			return
		}
		projectileTypeByID[e.Projectile.UniqueID()] = e.Projectile.WeaponInstance.Type

		if !enabled["grenade"] || grenadeCount >= *limit {
			return
		}

		tick, now := currentTickAndTime(parser)
		roundFromStart, roundFromFreeze := roundTimes(now, roundStart, freezeEnd)

		out := grenadeThrowDebug{
			Event:              "grenade_throw",
			Tick:               tick,
			GameTimeSeconds:    now.Seconds(),
			RoundTimeStart:     roundFromStart,
			RoundTimeFreezeEnd: roundFromFreeze,
			RoundNumber:        currentRound,
			GrenadeType:        grenadeTypeString(e.Projectile.WeaponInstance.Type),
			ProjectileID:       e.Projectile.UniqueID(),
			Trajectory:         copyTrajectory(e.Projectile.Trajectory),
			Trajectory2:        extractTrajectory2Positions(e.Projectile),
		}

		grenadeCount++
		printJSON(out)
	})

	// Use projectile destroy as a fallback explosion marker (matches bronze handler behavior).
	parser.RegisterEventHandler(func(e events.GrenadeProjectileDestroy) {
		if e.Projectile == nil {
			return
		}
		grenadeType, ok := projectileTypeByID[e.Projectile.UniqueID()]
		if !ok {
			return
		}
		tick, _ := currentTickAndTime(parser)
		if name := grenadeTypeString(grenadeType); name != "" {
			lastExplodedByType[name] = tick
		}
	})

	// Capture explosion-like events for accurate "last exploded" tracking.
	parser.RegisterEventHandler(func(e events.HeExplode) {
		tick, _ := currentTickAndTime(parser)
		lastExplodedByType["HE"] = tick
	})

	parser.RegisterEventHandler(func(e events.FlashExplode) {
		tick, _ := currentTickAndTime(parser)
		lastExplodedByType["Flash"] = tick
	})

	parser.RegisterEventHandler(func(e events.SmokeStart) {
		tick, _ := currentTickAndTime(parser)
		lastExplodedByType["Smoke"] = tick
	})

	parser.RegisterEventHandler(func(e events.DecoyStart) {
		tick, _ := currentTickAndTime(parser)
		lastExplodedByType["Decoy"] = tick
	})

	// Inferno start/expired (Molotov/Incendiary) based on last explosion marker.
	parser.RegisterEventHandler(func(e events.InfernoStart) {
		if !enabled["inferno"] || infernoCount >= *limit {
			return
		}

		tick, now := currentTickAndTime(parser)
		roundFromStart, roundFromFreeze := roundTimes(now, roundStart, freezeEnd)
		var infernoID *int
		if e.Inferno != nil {
			id := e.Inferno.Entity.ID()
			infernoID = &id
		}

		for _, grenadeType := range []string{"Molotov", "Incendiary"} {
			var lastExplode *int
			if v, ok := lastExplodedByType[grenadeType]; ok {
				val := v
				lastExplode = &val
			}

			out := infernoDebug{
				Event:              "inferno_start",
				Tick:               tick,
				GameTimeSeconds:    now.Seconds(),
				RoundTimeStart:     roundFromStart,
				RoundTimeFreezeEnd: roundFromFreeze,
				RoundNumber:        currentRound,
				GrenadeType:        grenadeType,
				LastExplodeTick:    lastExplode,
				InfernoEntityID:    infernoID,
			}

			infernoCount++
			printJSON(out)
			if infernoCount >= *limit {
				break
			}
		}
	})

	parser.RegisterEventHandler(func(e events.InfernoExpired) {
		if !enabled["inferno"] || infernoCount >= *limit {
			return
		}

		tick, now := currentTickAndTime(parser)
		roundFromStart, roundFromFreeze := roundTimes(now, roundStart, freezeEnd)
		var infernoID *int
		if e.Inferno != nil {
			id := e.Inferno.Entity.ID()
			infernoID = &id
		}

		for _, grenadeType := range []string{"Molotov", "Incendiary"} {
			var lastExplode *int
			if v, ok := lastExplodedByType[grenadeType]; ok {
				val := v
				lastExplode = &val
			}

			out := infernoDebug{
				Event:              "inferno_expired",
				Tick:               tick,
				GameTimeSeconds:    now.Seconds(),
				RoundTimeStart:     roundFromStart,
				RoundTimeFreezeEnd: roundFromFreeze,
				RoundNumber:        currentRound,
				GrenadeType:        grenadeType,
				LastExplodeTick:    lastExplode,
				InfernoEntityID:    infernoID,
			}

			infernoCount++
			printJSON(out)
			if infernoCount >= *limit {
				break
			}
		}
	})

	if err := parser.ParseToEnd(); err != nil {
		fmt.Fprintf(os.Stderr, "parse error: %v\n", err)
		os.Exit(1)
	}
}

func currentTickAndTime(parser dem.Parser) (int, time.Duration) {
	tick := parser.CurrentFrame()
	if gs := parser.GameState(); gs != nil {
		tick = gs.IngameTick()
	}
	return tick, parser.CurrentTime()
}

func buildPlayerDebug(p *common.Player) *playerDebug {
	weapons := p.Weapons()
	names := make([]string, 0, len(weapons))
	for _, w := range weapons {
		if w != nil {
			names = append(names, w.String())
		}
	}

	team := fmt.Sprintf("%d", int(p.Team))
	return &playerDebug{
		SteamID64: p.SteamID64,
		Name:      p.Name,
		Team:      team,
		Armor:     p.Armor(),
		HasHelmet: p.HasHelmet(),
		HasDefuse: p.HasDefuseKit(),
		Weapons:   names,
	}
}

func buildPlayerRef(p *common.Player) *playerRef {
	if p == nil {
		return nil
	}
	return &playerRef{
		SteamID64: p.SteamID64,
		Name:      p.Name,
		Team:      fmt.Sprintf("%d", int(p.Team)),
		Clan:      clanName(p),
	}
}

func isSelfDamage(attacker *common.Player, victim *common.Player) bool {
	if attacker == nil || victim == nil {
		return false
	}
	if attacker == victim {
		return true
	}
	if attacker.SteamID64 != 0 && victim.SteamID64 != 0 && attacker.SteamID64 == victim.SteamID64 {
		return true
	}
	return false
}

func isSameClanDamage(attacker *common.Player, victim *common.Player) bool {
	if attacker == nil || victim == nil {
		return false
	}

	attackerClan := strings.TrimSpace(strings.ToLower(clanName(attacker)))
	victimClan := strings.TrimSpace(strings.ToLower(clanName(victim)))
	if attackerClan != "" && victimClan != "" && attackerClan == victimClan {
		return true
	}

	// Fallback for demos where clan names are missing: stable team IDs survive side swaps.
	attackerTeamID := stableTeamID(attacker)
	victimTeamID := stableTeamID(victim)
	return attackerTeamID != 0 && victimTeamID != 0 && attackerTeamID == victimTeamID
}

func clanName(p *common.Player) string {
	if p == nil || p.TeamState == nil {
		return ""
	}
	return strings.TrimSpace(p.TeamState.ClanName())
}

func stableTeamID(p *common.Player) int {
	if p == nil || p.TeamState == nil {
		return 0
	}
	return p.TeamState.ID()
}

func roundTimes(now time.Duration, roundStart roundClock, freezeEnd roundClock) (*float64, *float64) {
	var roundFromStart *float64
	if roundStart.ready {
		v := (now - roundStart.startTime).Seconds()
		if v < 0 {
			v = 0
		}
		roundFromStart = &v
	}

	var roundFromFreeze *float64
	if freezeEnd.ready {
		v := (now - freezeEnd.startTime).Seconds()
		if v < 0 {
			v = 0
		}
		roundFromFreeze = &v
	}

	return roundFromStart, roundFromFreeze
}

func safeWeaponString(w *common.Equipment) string {
	if w == nil {
		return ""
	}
	return w.String()
}

func siteString(site events.Bombsite) string {
	switch site {
	case events.BombsiteA:
		return "A"
	case events.BombsiteB:
		return "B"
	default:
		return "unknown"
	}
}

func grenadeTypeString(eq common.EquipmentType) string {
	switch eq {
	case common.EqMolotov:
		return "Molotov"
	case common.EqIncendiary:
		return "Incendiary"
	case common.EqHE:
		return "HE"
	case common.EqFlash:
		return "Flash"
	case common.EqSmoke:
		return "Smoke"
	case common.EqDecoy:
		return "Decoy"
	default:
		return ""
	}
}

func hitGroupString(hitGroup events.HitGroup) string {
	switch hitGroup {
	case events.HitGroupHead:
		return "head"
	case events.HitGroupChest:
		return "chest"
	case events.HitGroupStomach:
		return "stomach"
	case events.HitGroupLeftArm:
		return "left_arm"
	case events.HitGroupRightArm:
		return "right_arm"
	case events.HitGroupLeftLeg:
		return "left_leg"
	case events.HitGroupRightLeg:
		return "right_leg"
	case events.HitGroupNeck:
		return "neck"
	case events.HitGroupGear:
		return "gear"
	case events.HitGroupGeneric:
		return "generic"
	default:
		return "unknown"
	}
}

func copyTrajectory(entries []common.TrajectoryEntry) []position {
	if len(entries) == 0 {
		return nil
	}
	out := make([]position, len(entries))
	for i, entry := range entries {
		out[i] = position{
			X: entry.Position.X,
			Y: entry.Position.Y,
			Z: entry.Position.Z,
		}
	}
	return out
}

func extractTrajectory2Positions(projectile *common.GrenadeProjectile) []position {
	if projectile == nil {
		return nil
	}

	val := reflect.ValueOf(projectile)
	if val.Kind() == reflect.Pointer {
		if val.IsNil() {
			return nil
		}
		val = val.Elem()
	}
	if !val.IsValid() || val.Kind() != reflect.Struct {
		return nil
	}

	field := val.FieldByName("Trajectory2")
	if !field.IsValid() || field.Kind() != reflect.Slice || field.Len() == 0 {
		return nil
	}

	out := make([]position, 0, field.Len())
	for i := 0; i < field.Len(); i++ {
		entry := field.Index(i)
		if entry.Kind() == reflect.Pointer {
			if entry.IsNil() {
				continue
			}
			entry = entry.Elem()
		}
		if !entry.IsValid() || entry.Kind() != reflect.Struct {
			continue
		}

		posField := entry.FieldByName("Position")
		if !posField.IsValid() {
			continue
		}
		if posField.Kind() == reflect.Pointer {
			if posField.IsNil() {
				continue
			}
			posField = posField.Elem()
		}
		if !posField.IsValid() || posField.Kind() != reflect.Struct {
			continue
		}

		x, okX := float64FromField(posField.FieldByName("X"))
		y, okY := float64FromField(posField.FieldByName("Y"))
		z, okZ := float64FromField(posField.FieldByName("Z"))
		if !okX || !okY || !okZ {
			continue
		}

		out = append(out, position{X: x, Y: y, Z: z})
	}

	if len(out) == 0 {
		return nil
	}
	return out
}

func float64FromField(v reflect.Value) (float64, bool) {
	if !v.IsValid() {
		return 0, false
	}
	switch v.Kind() {
	case reflect.Float32, reflect.Float64:
		return v.Convert(reflect.TypeOf(float64(0))).Float(), true
	default:
		return 0, false
	}
}

func printJSON(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		fmt.Fprintf(os.Stderr, "json error: %v\n", err)
		return
	}
	fmt.Println(string(data))
}
