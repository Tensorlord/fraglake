// afk_parser parses a CS2 demo and reports, for every player:
//  1. AFK state    - per-round idle verdicts and continuous-stillness streaks
//  2. Disconnects  - whether/when the player disconnected and if they returned
//  3. Short-handed rounds - which rounds were played XvY with fewer than 5
//     active players per team (disconnected or AFK players count as absent)
//
// AFK detection uses three signals, all measured only while the round is live
// (after RoundFreezetimeEnd, before RoundEnd) and the player is alive:
//
//	a) Round movement: total distance traveled during the round. A round is an
//	   "idle round" if movement is below -afk-move-units AND the player had no
//	   combat activity (no shots, nades, jumps, damage dealt, kills).
//	b) Stillness streak: the longest unbroken period without a position change
//	   larger than -still-epsilon units. Catches players who walk somewhere and
//	   then go AFK mid-round.
//	c) Combat activity: shots fired / nades thrown / jumps / damage / kills.
//	   A camper may not move, but a camper still shoots - requiring zero combat
//	   activity alongside low movement avoids flagging legitimate anchors.
//
// A player is reported AFK if they have at least one idle round, or a stillness
// streak of at least -afk-still-seconds while alive.
package main

import (
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/msg"
)

// vec is a plain 3D position; avoids depending on the r3 vector package directly.
type vec struct{ x, y, z float64 }

func vecOf(p *common.Player) vec {
	pos := p.Position()
	return vec{pos.X, pos.Y, pos.Z}
}

func (v vec) dist(o vec) float64 {
	dx, dy, dz := v.x-o.x, v.y-o.y, v.z-o.z
	return math.Sqrt(dx*dx + dy*dy + dz*dz)
}

func (v vec) isZero() bool { return v.x == 0 && v.y == 0 && v.z == 0 }

const (
	defaultAfkStillSeconds = 20.0
	defaultAfkMoveUnits    = 300.0
	defaultStillEpsilon    = 15.0
)

type disconnectRecord struct {
	Round       int
	Tick        int
	Rejoined    bool
	RejoinTick  int
	RejoinRound int  // currentRound at rejoin; 0 = never rejoined
	MatchEnd    bool // disconnect happened at the very end of the demo (match over)
}

type roundActivity struct {
	aliveTicks     int
	moveDistance   float64
	shotsFired     int
	nadesThrown    int
	jumps          int
	damageDealt    int
	kills          int
	stillTicks     int
	longestStill   int
	curStillStreak int
}

// wasIdleRound reports whether the round looks like the player was AFK:
// barely moved and did nothing combat-relevant while alive.
func (ra *roundActivity) wasIdleRound(minMoveUnits float64, tickRate float64) bool {
	if ra.aliveTicks == 0 {
		return false // never alive during live phase (dead at freeze end / not present)
	}
	aliveSeconds := float64(ra.aliveTicks) / tickRate
	if aliveSeconds < 10 {
		return false // died almost immediately; too little data to judge
	}
	noCombat := ra.shotsFired == 0 && ra.nadesThrown == 0 && ra.jumps == 0 &&
		ra.damageDealt == 0 && ra.kills == 0
	return noCombat && ra.moveDistance < minMoveUnits
}

type playerTracker struct {
	steamID64   uint64
	name        string
	team        string
	connected   bool
	disconnects []*disconnectRecord

	// live-round sampling state
	lastPos        vec
	hasPos         bool
	lastSampleTick int

	rounds     map[int]*roundActivity
	roundsSeen map[int]bool
}

func (pt *playerTracker) activity(round int) *roundActivity {
	ra, ok := pt.rounds[round]
	if !ok {
		ra = &roundActivity{}
		pt.rounds[round] = ra
	}
	return ra
}

func (pt *playerTracker) idleRounds(minMove float64, tickRate float64) []int {
	var out []int
	for round, ra := range pt.rounds {
		if ra.wasIdleRound(minMove, tickRate) {
			out = append(out, round)
		}
	}
	sort.Ints(out)
	return out
}

func (pt *playerTracker) longestStillSeconds(tickRate float64) float64 {
	max := 0
	for _, ra := range pt.rounds {
		if ra.longestStill > max {
			max = ra.longestStill
		}
	}
	return float64(max) / tickRate
}

func (pt *playerTracker) totalStillSeconds(tickRate float64) float64 {
	total := 0
	for _, ra := range pt.rounds {
		total += ra.stillTicks
	}
	return float64(total) / tickRate
}

// roundRoster is the per-round snapshot of which humans were on each team
// at RoundFreezetimeEnd (live start). A player missing from a later roster
// was simply not connected at that moment.
type roundRoster struct {
	warmup bool     // gs.IsWarmupPeriod() at snapshot time
	t      []uint64 // human SteamIDs on T at live start
	ct     []uint64 // human SteamIDs on CT at live start
}

// roundVerdict reports how many humans each team effectively fielded in a
// round, counting disconnected and AFK players as absent.
type roundVerdict struct {
	round       int
	tCount      int
	ctCount     int
	tReasons    []string // per absent T player, sorted by name
	ctReasons   []string // per absent CT player, sorted by name
	shortHanded bool
}

// humanMembers filters bot stand-ins (SteamID64 == 0) out of a team snapshot.
func humanMembers(members []*common.Player) []uint64 {
	out := make([]uint64, 0, len(members))
	for _, p := range members {
		if p == nil || p.SteamID64 == 0 {
			continue
		}
		out = append(out, p.SteamID64)
	}
	return out
}

// dcAbsentForRound returns the first disconnect record that makes the player
// absent for the round: a real (non-match-end) disconnect that was not closed
// by a rejoin within the same round. Records are appended chronologically, so
// round numbers are non-decreasing.
func dcAbsentForRound(pt *playerTracker, round int) (*disconnectRecord, bool) {
	for _, d := range pt.disconnects {
		if d.MatchEnd {
			continue
		}
		if d.Round > round {
			break
		}
		if d.Round == round && !(d.Rejoined && d.RejoinRound == round) {
			return d, true
		}
	}
	return nil, false
}

func dcReason(d *disconnectRecord, pt *playerTracker) string {
	s := fmt.Sprintf("%s dc tick %d", pt.name, d.Tick)
	if d.Rejoined {
		s += fmt.Sprintf(" (rejoined r%d)", d.RejoinRound)
	} else {
		s += " (never returned)"
	}
	return s
}

type sideVerdict struct {
	count   int
	reasons []string
}

// computeSideVerdict computes a team side's effective human count for one
// round: roster size, minus roster members absent via disconnect or idle
// verdict, plus players who were disconnected during freezetime (not in the
// roster) but rejoined within the same round's live phase.
func computeSideVerdict(members []uint64, round int, trackers map[uint64]*playerTracker,
	idleByPlayer map[uint64]map[int]bool) sideVerdict {

	inRoster := map[uint64]bool{}
	for _, id := range members {
		inRoster[id] = true
	}

	absent := map[uint64]string{} // steamID -> human-readable reason
	for _, id := range members {
		pt := trackers[id]
		if pt == nil {
			continue
		}
		if d, ok := dcAbsentForRound(pt, round); ok {
			absent[id] = dcReason(d, pt) // disconnect takes precedence over idle
			continue
		}
		if idleByPlayer[id][round] {
			absent[id] = pt.name + " idle"
		}
	}

	// Players who disconnected during freezetime (absent from the roster
	// snapshot) but rejoined within this round's live phase count as present.
	restored := 0
	for id, pt := range trackers {
		if inRoster[id] {
			continue
		}
		for _, d := range pt.disconnects {
			if d.Round > round {
				break
			}
			if d.Round == round && d.Rejoined && d.RejoinRound == round {
				restored++
				break
			}
		}
	}

	reasons := make([]string, 0, len(absent))
	for _, reason := range absent {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons) // reasons start with the player name; deterministic
	return sideVerdict{count: len(members) - len(absent) + restored, reasons: reasons}
}

// computeRoundVerdicts derives the per-round short-handed report from the
// roster snapshots and the per-player trackers. Warmup rounds are skipped.
func computeRoundVerdicts(rosters map[int]*roundRoster, trackers map[uint64]*playerTracker,
	minMoveUnits, tickRate float64) []roundVerdict {

	idleByPlayer := map[uint64]map[int]bool{}
	for id, pt := range trackers {
		if rounds := pt.idleRounds(minMoveUnits, tickRate); len(rounds) > 0 {
			idleByPlayer[id] = map[int]bool{}
			for _, r := range rounds {
				idleByPlayer[id][r] = true
			}
		}
	}

	roundNums := make([]int, 0, len(rosters))
	for r := range rosters {
		roundNums = append(roundNums, r)
	}
	sort.Ints(roundNums)

	verdicts := make([]roundVerdict, 0, len(roundNums))
	for _, r := range roundNums {
		roster := rosters[r]
		if roster.warmup {
			continue
		}
		t := computeSideVerdict(roster.t, r, trackers, idleByPlayer)
		ct := computeSideVerdict(roster.ct, r, trackers, idleByPlayer)
		v := roundVerdict{
			round:  r,
			tCount: t.count, ctCount: ct.count,
			tReasons: t.reasons, ctReasons: ct.reasons,
			shortHanded: t.count < 5 || ct.count < 5,
		}
		verdicts = append(verdicts, v)
	}
	return verdicts
}

// formatVerdict renders one round's verdict row, e.g. "5v5" or
// "4v5 - T: bob dc tick 24100 (never returned); CT full".
func formatVerdict(v roundVerdict) string {
	s := fmt.Sprintf("%dv%d", v.tCount, v.ctCount)
	if !v.shortHanded {
		return s
	}
	side := func(label string, count int, reasons []string) string {
		if count < 5 {
			if len(reasons) > 0 {
				return label + ": " + strings.Join(reasons, "; ")
			}
			return fmt.Sprintf("%s: %d players", label, count) // e.g. corrupt demo, no names
		}
		return label + " full"
	}
	return s + " - " + strings.Join([]string{side("T", v.tCount, v.tReasons), side("CT", v.ctCount, v.ctReasons)}, "; ")
}

func main() {
	demoPath := flag.String("demo", "", "Path to .dem file")
	afkStillSeconds := flag.Float64("afk-still-seconds", defaultAfkStillSeconds,
		"Longest no-movement streak (seconds, while alive) that marks a player AFK")
	afkMoveUnits := flag.Float64("afk-move-units", defaultAfkMoveUnits,
		"Round movement below this (with zero combat activity) marks an idle round")
	stillEpsilon := flag.Float64("still-epsilon", defaultStillEpsilon,
		"Position change smaller than this counts as 'not moving'")
	flag.Parse()

	if *demoPath == "" {
		fmt.Fprintln(os.Stderr, "-demo is required")
		os.Exit(1)
	}

	file, err := os.Open(*demoPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to open demo: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	parser := dem.NewParser(file)
	defer parser.Close()

	var mapName string
	parser.RegisterNetMessageHandler(func(m *msg.CSVCMsg_ServerInfo) {
		mapName = m.GetMapName()
	})

	var (
		currentRound int
		live         bool // between RoundFreezetimeEnd and RoundEnd
		trackers     = map[uint64]*playerTracker{}
		rosters      = map[int]*roundRoster{} // per-round team snapshots at live start
	)

	trackerFor := func(p *common.Player) *playerTracker {
		if p == nil {
			return nil
		}
		key := p.SteamID64
		if key == 0 {
			return nil // bots: skip (human disconnects spawn bot stand-ins)
		}
		pt, ok := trackers[key]
		if !ok {
			pt = &playerTracker{
				steamID64:  key,
				connected:  true,
				rounds:     map[int]*roundActivity{},
				roundsSeen: map[int]bool{},
			}
			trackers[key] = pt
		}
		if p.Name != "" {
			pt.name = p.Name
		}
		if team := teamName(p); team != "" {
			pt.team = team
		}
		return pt
	}

	parser.RegisterEventHandler(func(events.RoundStart) {
		currentRound++
		live = false
	})

	parser.RegisterEventHandler(func(events.RoundFreezetimeEnd) {
		live = true
		gs := parser.GameState()
		// Snapshot positions and the team rosters at the moment the round goes
		// live. TeamTerrorists/TeamCounterTerrorists .Members() (unlike
		// Participants().Playing()) separates the sides; both only include
		// currently connected players.
		roster := &roundRoster{warmup: gs.IsWarmupPeriod()}
		snapshotSide := func(members []*common.Player, dst *[]uint64) {
			for _, p := range members {
				if pt := trackerFor(p); pt != nil {
					pt.lastPos = vecOf(p)
					pt.hasPos = true
					pt.lastSampleTick = gs.IngameTick()
					pt.roundsSeen[currentRound] = true
					*dst = append(*dst, p.SteamID64)
				}
			}
		}
		snapshotSide(gs.TeamTerrorists().Members(), &roster.t)
		snapshotSide(gs.TeamCounterTerrorists().Members(), &roster.ct)
		rosters[currentRound] = roster
	})

	// Movement sampling: every frame, for every alive player.
	parser.RegisterEventHandler(func(events.FrameDone) {
		gs := parser.GameState()
		if !live || gs.IsWarmupPeriod() {
			return
		}
		tick := gs.IngameTick()

		// First pass: collect per-player movement this frame.
		type sample struct {
			pt    *playerTracker
			pos   vec
			dist  float64
			delta int
		}
		var samples []sample
		for _, p := range gs.Participants().Playing() {
			if p == nil || !p.IsAlive() {
				continue
			}
			pt := trackerFor(p)
			if pt == nil || !pt.connected {
				continue // skip bots and stale pawns left behind by disconnected players
			}
			pos := vecOf(p)
			if pos.isZero() {
				continue // pawn entity not networked; a frozen (0,0,0) would fake stillness
			}
			if !pt.hasPos {
				pt.lastPos = pos
				pt.hasPos = true
				pt.lastSampleTick = tick
				continue
			}
			deltaTicks := tick - pt.lastSampleTick
			if deltaTicks <= 0 {
				continue
			}
			samples = append(samples, sample{pt: pt, pos: pos, dist: pos.dist(pt.lastPos), delta: deltaTicks})
		}

		// Global-pause guard: if nobody moved, the game is paused (timeout /
		// halftime tech freeze). Skip the frame entirely - a pause must not
		// count as individual AFK stillness.
		if len(samples) == 0 {
			return
		}
		anyoneMoved := false
		for _, s := range samples {
			if s.dist >= *stillEpsilon {
				anyoneMoved = true
				break
			}
		}
		if !anyoneMoved && len(samples) > 1 {
			for _, s := range samples {
				s.pt.lastPos = s.pos
				s.pt.lastSampleTick = tick
			}
			return
		}

		for _, s := range samples {
			ra := s.pt.activity(currentRound)
			ra.aliveTicks += s.delta
			if s.dist < *stillEpsilon {
				ra.stillTicks += s.delta
				ra.curStillStreak += s.delta
				if ra.curStillStreak > ra.longestStill {
					ra.longestStill = ra.curStillStreak
				}
			} else {
				ra.moveDistance += s.dist
				ra.curStillStreak = 0
			}
			s.pt.lastPos = s.pos
			s.pt.lastSampleTick = tick
		}
	})

	parser.RegisterEventHandler(func(e events.WeaponFire) {
		if !live {
			return
		}
		if pt := trackerFor(e.Shooter); pt != nil {
			pt.activity(currentRound).shotsFired++
		}
	})

	parser.RegisterEventHandler(func(e events.GrenadeProjectileThrow) {
		if !live {
			return
		}
		if pt := trackerFor(e.Projectile.Thrower); pt != nil {
			pt.activity(currentRound).nadesThrown++
		}
	})

	parser.RegisterEventHandler(func(e events.PlayerJump) {
		if !live {
			return
		}
		if pt := trackerFor(e.Player); pt != nil {
			pt.activity(currentRound).jumps++
		}
	})

	parser.RegisterEventHandler(func(e events.PlayerHurt) {
		if !live {
			return
		}
		if pt := trackerFor(e.Attacker); pt != nil && e.Attacker != e.Player {
			pt.activity(currentRound).damageDealt += e.HealthDamage
		}
	})

	parser.RegisterEventHandler(func(e events.Kill) {
		if !live {
			return
		}
		if pt := trackerFor(e.Killer); pt != nil {
			pt.activity(currentRound).kills++
		}
	})

	parser.RegisterEventHandler(func(e events.PlayerDisconnected) {
		pt := trackerFor(e.Player)
		if pt == nil {
			return
		}
		pt.connected = false
		pt.disconnects = append(pt.disconnects, &disconnectRecord{
			Round: currentRound,
			Tick:  parser.GameState().IngameTick(),
		})
	})

	parser.RegisterEventHandler(func(e events.PlayerConnect) {
		pt := trackerFor(e.Player)
		if pt == nil {
			return
		}
		pt.connected = true
		// Close the most recent open disconnect, if any.
		for i := len(pt.disconnects) - 1; i >= 0; i-- {
			if !pt.disconnects[i].Rejoined {
				pt.disconnects[i].Rejoined = true
				pt.disconnects[i].RejoinTick = parser.GameState().IngameTick()
				pt.disconnects[i].RejoinRound = currentRound
				break
			}
		}
	})

	parser.RegisterEventHandler(func(events.RoundEnd) {
		live = false
	})

	if err := parser.ParseToEnd(); err != nil {
		fmt.Fprintf(os.Stderr, "parse error: %v\n", err)
		os.Exit(1)
	}

	tickRate := parser.TickRate()
	if tickRate <= 0 {
		tickRate = 64
	}

	// Classify disconnects within 15s of the final tick as match-end quits,
	// not rage quits - demos end with a mass disconnect of all players.
	finalTick := parser.GameState().IngameTick()
	for _, pt := range trackers {
		for _, d := range pt.disconnects {
			if finalTick-d.Tick < int(tickRate*15) {
				d.MatchEnd = true
			}
		}
	}

	printReport(trackers, rosters, tickRate, *afkStillSeconds, *afkMoveUnits, mapName)
}

func printReport(trackers map[uint64]*playerTracker, rosters map[int]*roundRoster,
	tickRate, afkStillSeconds, afkMoveUnits float64, mapName string) {
	ordered := make([]*playerTracker, 0, len(trackers))
	for _, pt := range trackers {
		ordered = append(ordered, pt)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].team != ordered[j].team {
			return ordered[i].team < ordered[j].team
		}
		return ordered[i].name < ordered[j].name
	})

	fmt.Printf("Map: %s\n\n", mapName)
	fmt.Printf("%-22s %-4s %-18s %-6s %s\n", "PLAYER", "TEAM", "DISCONNECTED", "AFK", "DETAIL")
	fmt.Println(strings.Repeat("-", 100))

	for _, pt := range ordered {
		realDC, open, matchEnd := 0, 0, false
		for _, d := range pt.disconnects {
			if d.MatchEnd {
				matchEnd = true
				continue
			}
			realDC++
			if !d.Rejoined {
				open++
			}
		}
		dc := "no"
		if realDC > 0 {
			if open > 0 {
				dc = fmt.Sprintf("YES (%dx, did not return)", realDC)
			} else {
				dc = fmt.Sprintf("yes (%dx, returned)", realDC)
			}
		}
		if matchEnd {
			dc += " [+match end]"
		}

		idle := pt.idleRounds(afkMoveUnits, tickRate)
		longest := pt.longestStillSeconds(tickRate)
		afk := len(idle) > 0 || longest >= afkStillSeconds

		var detail []string
		if len(idle) > 0 {
			detail = append(detail, fmt.Sprintf("idle rounds %v", idle))
		}
		if longest > 0 {
			detail = append(detail, fmt.Sprintf("longest still %.1fs", longest))
		}
		if total := pt.totalStillSeconds(tickRate); total > 0 {
			detail = append(detail, fmt.Sprintf("total still %.1fs", total))
		}
		for _, d := range pt.disconnects {
			when := fmt.Sprintf("r%d", d.Round)
			switch {
			case d.MatchEnd:
				detail = append(detail, fmt.Sprintf("dc %s (match end)", when))
			case d.Rejoined:
				detail = append(detail, fmt.Sprintf("dc %s, rejoined", when))
			default:
				detail = append(detail, fmt.Sprintf("dc %s, never returned", when))
			}
		}

		afkStr := "no"
		if afk {
			afkStr = "YES"
		}
		fmt.Printf("%-22s %-4s %-18s %-6s %s\n",
			truncate(pt.name, 22), truncate(pt.team, 4), dc, afkStr, strings.Join(detail, "; "))
	}

	// Per-round team sizes: a player counts as absent for a round if they were
	// disconnected during it (and did not rejoin within the same round) or are
	// judged AFK for it.
	verdicts := computeRoundVerdicts(rosters, trackers, afkMoveUnits, tickRate)
	shortT, shortCT := 0, 0
	for _, v := range verdicts {
		if v.tCount < 5 {
			shortT++
		}
		if v.ctCount < 5 {
			shortCT++
		}
	}
	var warmupRounds []int
	for r, roster := range rosters {
		if roster.warmup {
			warmupRounds = append(warmupRounds, r)
		}
	}
	sort.Ints(warmupRounds)

	fmt.Printf("\nShort-handed rounds: %d of %d (T short %d, CT short %d)",
		shortT+shortCT, len(verdicts), shortT, shortCT)
	if len(warmupRounds) == 1 {
		fmt.Printf("; warmup round r%d omitted", warmupRounds[0])
	} else if len(warmupRounds) > 1 {
		fmt.Printf("; warmup rounds r%d-r%d omitted", warmupRounds[0], warmupRounds[len(warmupRounds)-1])
	}
	fmt.Printf("\n\n%-5s  %s  %s  %s\n", "ROUND", "T", "CT", "VERDICT")
	for _, v := range verdicts {
		fmt.Printf("%-5d  %d  %d  %s\n", v.round, v.tCount, v.ctCount, formatVerdict(v))
	}
}

func teamName(p *common.Player) string {
	switch p.Team {
	case common.TeamTerrorists:
		return "T"
	case common.TeamCounterTerrorists:
		return "CT"
	default:
		return ""
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "~"
}
