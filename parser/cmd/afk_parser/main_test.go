package main

import (
	"strconv"
	"strings"
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
)

const (
	testTickRate = 64.0
	testMinMove  = 300.0
)

// mkTracker builds a player tracker with the given disconnect records.
func mkTracker(steamID uint64, name, team string, dcs ...*disconnectRecord) *playerTracker {
	pt := &playerTracker{
		steamID64:  steamID,
		name:       name,
		team:       team,
		connected:  true,
		rounds:     map[int]*roundActivity{},
		roundsSeen: map[int]bool{},
	}
	pt.disconnects = dcs
	return pt
}

// mkIdle marks the player as idle (AFK) for the round: ~10.9s alive at 64 tps,
// zero combat, 50 units moved - below the 300-unit idle threshold.
func mkIdle(pt *playerTracker, round int) {
	pt.rounds[round] = &roundActivity{aliveTicks: 700, moveDistance: 50}
}

// mkFullTeams returns trackers for 10 players: SteamIDs 1-5 on T, 6-10 on CT.
func mkFullTeams() map[uint64]*playerTracker {
	trackers := map[uint64]*playerTracker{}
	for i := 1; i <= 5; i++ {
		trackers[uint64(i)] = mkTracker(uint64(i), "p"+itoa(i), "T")
		trackers[uint64(i+5)] = mkTracker(uint64(i+5), "c"+itoa(i), "CT")
	}
	return trackers
}

func itoa(n int) string { return strconv.Itoa(n) }

func fullRoster() *roundRoster {
	return &roundRoster{t: []uint64{1, 2, 3, 4, 5}, ct: []uint64{6, 7, 8, 9, 10}}
}

func verdictsFor(trackers map[uint64]*playerTracker, rosters map[int]*roundRoster) []roundVerdict {
	return computeRoundVerdicts(rosters, trackers, testMinMove, testTickRate)
}

func TestHumanMembers(t *testing.T) {
	members := []*common.Player{
		{SteamID64: 76561198000000001, Name: "real1"},
		{SteamID64: 0, Name: "bot-stand-in"},
		nil,
		{SteamID64: 76561198000000002, Name: "real2"},
	}
	got := humanMembers(members)
	if len(got) != 2 || got[0] != 76561198000000001 || got[1] != 76561198000000002 {
		t.Fatalf("expected 2 human SteamIDs, got %v", got)
	}
}

func TestComputeRoundVerdicts_FullRounds(t *testing.T) {
	vs := verdictsFor(mkFullTeams(), map[int]*roundRoster{1: fullRoster()})
	if len(vs) != 1 || vs[0].shortHanded || vs[0].tCount != 5 || vs[0].ctCount != 5 {
		t.Fatalf("expected a single full 5v5 verdict, got %+v", vs)
	}
}

func TestComputeRoundVerdicts_MidRoundDisconnect(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{{Round: 1, Tick: 24000}}
	vs := verdictsFor(trackers, map[int]*roundRoster{1: fullRoster()})
	v := vs[0]
	if v.tCount != 4 || v.ctCount != 5 || !v.shortHanded {
		t.Fatalf("expected 4v5 short-handed, got %+v", v)
	}
	if len(v.tReasons) != 1 || !strings.Contains(v.tReasons[0], "p1 dc tick 24000") ||
		!strings.Contains(v.tReasons[0], "(never returned)") {
		t.Fatalf("expected dc reason with tick and never-returned, got %v", v.tReasons)
	}
}

func TestComputeRoundVerdicts_RejoinSameRound(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{
		{Round: 1, Tick: 24000, Rejoined: true, RejoinTick: 25000, RejoinRound: 1},
	}
	v := verdictsFor(trackers, map[int]*roundRoster{1: fullRoster()})[0]
	if v.shortHanded || v.tCount != 5 {
		t.Fatalf("same-round rejoin should count as present, got %+v", v)
	}
}

func TestComputeRoundVerdicts_RejoinNextRound(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{
		{Round: 1, Tick: 24000, Rejoined: true, RejoinTick: 40000, RejoinRound: 2},
	}
	rosters := map[int]*roundRoster{
		1: fullRoster(),
		2: {t: []uint64{2, 3, 4, 5}, ct: []uint64{6, 7, 8, 9, 10}},
	}
	vs := verdictsFor(trackers, rosters)
	r1 := vs[0]
	if r1.tCount != 4 || !r1.shortHanded || !strings.Contains(r1.tReasons[0], "(rejoined r2)") {
		t.Fatalf("round 1 should be 4v5 with 'rejoined r2', got %+v", r1)
	}
	r2 := vs[1]
	if r2.tCount != 4 || len(r2.tReasons) != 0 {
		t.Fatalf("round 2 roster excludes the rejoined player, got %+v", r2)
	}
}

func TestComputeRoundVerdicts_MatchEndExcluded(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{{Round: 22, Tick: 300000, MatchEnd: true}}
	v := verdictsFor(trackers, map[int]*roundRoster{22: fullRoster()})[0]
	if v.shortHanded || v.tCount != 5 {
		t.Fatalf("match-end disconnect must not flag the round, got %+v", v)
	}
}

func TestComputeRoundVerdicts_FreezetimeDisconnectNoDoubleCount(t *testing.T) {
	trackers := mkFullTeams()
	// Disconnected during freezetime: already absent from the roster snapshot,
	// so the count is 4 (base), not 3 (base minus absent-roster-member).
	trackers[1].disconnects = []*disconnectRecord{{Round: 1, Tick: 5000}}
	roster := &roundRoster{t: []uint64{2, 3, 4, 5}, ct: []uint64{6, 7, 8, 9, 10}}
	v := verdictsFor(trackers, map[int]*roundRoster{1: roster})[0]
	if v.tCount != 4 || len(v.tReasons) != 0 {
		t.Fatalf("expected 4 with no named reasons, got %+v", v)
	}
}

func TestComputeRoundVerdicts_FreezetimeDisconnectRejoinMidRound(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{
		{Round: 1, Tick: 5000, Rejoined: true, RejoinTick: 9000, RejoinRound: 1},
	}
	roster := &roundRoster{t: []uint64{2, 3, 4, 5}, ct: []uint64{6, 7, 8, 9, 10}}
	v := verdictsFor(trackers, map[int]*roundRoster{1: roster})[0]
	if v.shortHanded || v.tCount != 5 {
		t.Fatalf("freezetime dc + mid-round rejoin should restore 5, got %+v", v)
	}
}

func TestComputeRoundVerdicts_IdleAbsent(t *testing.T) {
	trackers := mkFullTeams()
	mkIdle(trackers[6], 1)
	v := verdictsFor(trackers, map[int]*roundRoster{1: fullRoster()})[0]
	if v.ctCount != 4 || !v.shortHanded || len(v.ctReasons) != 1 || v.ctReasons[0] != "c1 idle" {
		t.Fatalf("expected CT 4v5 with 'c1 idle', got %+v", v)
	}
}

func TestComputeRoundVerdicts_DcPrecedenceOverIdle(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{{Round: 1, Tick: 24000}}
	mkIdle(trackers[1], 1)
	v := verdictsFor(trackers, map[int]*roundRoster{1: fullRoster()})[0]
	if v.tCount != 4 || len(v.tReasons) != 1 || !strings.Contains(v.tReasons[0], "dc tick 24000") {
		t.Fatalf("dc must take precedence and be counted once, got %+v", v)
	}
}

func TestComputeRoundVerdicts_WarmupSkipped(t *testing.T) {
	vs := verdictsFor(mkFullTeams(), map[int]*roundRoster{
		1: {warmup: true, t: []uint64{1, 2, 3, 4, 5}, ct: []uint64{6, 7, 8, 9, 10}},
		2: fullRoster(),
	})
	if len(vs) != 1 || vs[0].round != 2 {
		t.Fatalf("warmup round must be skipped, got %+v", vs)
	}
}

func TestComputeRoundVerdicts_LaterRoundsShrink(t *testing.T) {
	trackers := mkFullTeams()
	trackers[1].disconnects = []*disconnectRecord{{Round: 1, Tick: 24000}}
	rosters := map[int]*roundRoster{
		1: fullRoster(),
		2: {t: []uint64{2, 3, 4, 5}, ct: []uint64{6, 7, 8, 9, 10}},
	}
	vs := verdictsFor(trackers, rosters)
	r2 := vs[1]
	if r2.tCount != 4 || len(r2.tReasons) != 0 {
		t.Fatalf("later roster excludes the never-returned player via base count, got %+v", r2)
	}
}

func TestFormatVerdict(t *testing.T) {
	cases := []struct {
		name string
		v    roundVerdict
		want string
	}{
		{
			name: "full",
			v:    roundVerdict{tCount: 5, ctCount: 5},
			want: "5v5",
		},
		{
			name: "one short",
			v: roundVerdict{
				tCount: 4, ctCount: 5, shortHanded: true,
				tReasons: []string{"bob dc tick 24100 (never returned)"},
			},
			want: "4v5 - T: bob dc tick 24100 (never returned); CT full",
		},
		{
			name: "both short",
			v: roundVerdict{
				tCount: 4, ctCount: 4, shortHanded: true,
				tReasons:  []string{"bob dc tick 24100 (never returned)"},
				ctReasons: []string{"alice idle"},
			},
			want: "4v4 - T: bob dc tick 24100 (never returned); CT: alice idle",
		},
		{
			name: "zero roster",
			v:    roundVerdict{tCount: 0, ctCount: 5, shortHanded: true},
			want: "0v5 - T: 0 players; CT full",
		},
	}
	for _, c := range cases {
		if got := formatVerdict(c.v); got != c.want {
			t.Errorf("%s: formatVerdict = %q, want %q", c.name, got, c.want)
		}
	}
}
