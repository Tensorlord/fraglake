package bombclock

import (
	"errors"
	"testing"
	"time"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	dp "github.com/markus-wa/godispatch"
)

type testParser struct {
	dem.Parser
	now      time.Duration
	gs       dem.GameState
	handlers []any
}

func (p *testParser) CurrentTime() time.Duration { return p.now }
func (p *testParser) GameState() dem.GameState   { return p.gs }
func (p *testParser) RegisterEventHandler(handler any) dp.HandlerIdentifier {
	p.handlers = append(p.handlers, handler)
	return nil
}

type testGameState struct {
	dem.GameState
	rules dem.GameRules
}

func (s *testGameState) Rules() dem.GameRules { return s.rules }

type testRules struct {
	dem.GameRules
	bombTime time.Duration
	err      error
}

func (r *testRules) BombTime() (time.Duration, error) { return r.bombTime, r.err }

func TestTimeAPIsRequireBombToBePlanted(t *testing.T) {
	c := New()

	if remaining, ok := c.TimeRemaining(); ok || remaining != 0 {
		t.Fatalf("expected no remaining time before plant, got %s (ok=%v)", remaining, ok)
	}
	if elapsed, ok := c.TimeSincePlant(); ok || elapsed != 0 {
		t.Fatalf("expected no elapsed time before plant, got %s (ok=%v)", elapsed, ok)
	}
	if duration, ok := c.Duration(); ok || duration != 0 {
		t.Fatalf("expected no duration before plant, got %s (ok=%v)", duration, ok)
	}
	if c.IsPlanted() {
		t.Fatalf("expected IsPlanted=false before plant")
	}
}

func TestCaptureUsesRuleBombTimeWhenAvailable(t *testing.T) {
	p := &testParser{
		now: 12 * time.Second,
		gs:  &testGameState{rules: &testRules{bombTime: 35 * time.Second}},
	}
	c := New()
	c.parser = p

	c.capture()

	duration, ok := c.Duration()
	if !ok {
		t.Fatalf("expected duration to be valid after plant")
	}
	if duration != 35*time.Second {
		t.Fatalf("duration = %s, want %s", duration, 35*time.Second)
	}
}

func TestCaptureFallsBackWhenRulesUnavailableOrInvalid(t *testing.T) {
	tests := []struct {
		name string
		gs   dem.GameState
	}{
		{name: "nil game state", gs: nil},
		{name: "nil rules", gs: &testGameState{}},
		{name: "rules error", gs: &testGameState{rules: &testRules{err: errors.New("boom")}}},
		{name: "rules zero duration", gs: &testGameState{rules: &testRules{bombTime: 0}}},
		{name: "rules negative duration", gs: &testGameState{rules: &testRules{bombTime: -1 * time.Second}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &testParser{now: 2 * time.Second, gs: tt.gs}
			c := New()
			c.parser = p

			c.capture()

			duration, ok := c.Duration()
			if !ok {
				t.Fatalf("expected duration to be valid")
			}
			if duration != fallbackBombDuration {
				t.Fatalf("duration = %s, want %s", duration, fallbackBombDuration)
			}
		})
	}
}

func TestTimeRemainingAndElapsedClampBounds(t *testing.T) {
	p := &testParser{now: 10 * time.Second, gs: &testGameState{rules: &testRules{bombTime: 20 * time.Second}}}
	c := New()
	c.parser = p
	c.capture()

	p.now = 35 * time.Second
	remaining, ok := c.TimeRemaining()
	if !ok {
		t.Fatalf("expected remaining to be valid")
	}
	if remaining != 0 {
		t.Fatalf("remaining = %s, want 0", remaining)
	}

	elapsed, ok := c.TimeSincePlant()
	if !ok {
		t.Fatalf("expected elapsed to be valid")
	}
	if elapsed != 25*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 25*time.Second)
	}

	p.now = 5 * time.Second
	remaining, ok = c.TimeRemaining()
	if !ok {
		t.Fatalf("expected remaining to be valid")
	}
	if remaining != 20*time.Second {
		t.Fatalf("remaining = %s, want %s", remaining, 20*time.Second)
	}

	elapsed, ok = c.TimeSincePlant()
	if !ok {
		t.Fatalf("expected elapsed to be valid")
	}
	if elapsed != 0 {
		t.Fatalf("elapsed = %s, want 0", elapsed)
	}
}

func TestResetClearsState(t *testing.T) {
	p := &testParser{now: 3 * time.Second, gs: &testGameState{rules: &testRules{bombTime: 25 * time.Second}}}
	c := New()
	c.parser = p
	c.capture()

	c.Reset()

	if c.IsPlanted() {
		t.Fatalf("expected IsPlanted=false after reset")
	}
	if remaining, ok := c.TimeRemaining(); ok || remaining != 0 {
		t.Fatalf("expected no remaining after reset, got %s (ok=%v)", remaining, ok)
	}
	if elapsed, ok := c.TimeSincePlant(); ok || elapsed != 0 {
		t.Fatalf("expected no elapsed after reset, got %s (ok=%v)", elapsed, ok)
	}
	if duration, ok := c.Duration(); ok || duration != 0 {
		t.Fatalf("expected no duration after reset, got %s (ok=%v)", duration, ok)
	}
}

func TestRegisterCapturesBombLifecycleHandlers(t *testing.T) {
	p := &testParser{
		now: 6 * time.Second,
		gs:  &testGameState{rules: &testRules{bombTime: 35 * time.Second}},
	}
	c := New()

	c.Register(nil)
	if len(p.handlers) != 0 {
		t.Fatalf("expected nil register to not add handlers, got %d", len(p.handlers))
	}

	c.Register(p)
	if len(p.handlers) != 4 {
		t.Fatalf("expected 4 bomb lifecycle handlers, got %d", len(p.handlers))
	}

	plant, ok := p.handlers[0].(func(events.BombPlanted))
	if !ok {
		t.Fatalf("first handler type mismatch: %T", p.handlers[0])
	}
	defused, ok := p.handlers[1].(func(events.BombDefused))
	if !ok {
		t.Fatalf("second handler type mismatch: %T", p.handlers[1])
	}
	explode, ok := p.handlers[2].(func(events.BombExplode))
	if !ok {
		t.Fatalf("third handler type mismatch: %T", p.handlers[2])
	}
	roundStart, ok := p.handlers[3].(func(events.RoundStart))
	if !ok {
		t.Fatalf("fourth handler type mismatch: %T", p.handlers[3])
	}

	plant(events.BombPlanted{})
	if !c.IsPlanted() {
		t.Fatalf("expected planted=true after bomb planted event")
	}

	p.now = 10 * time.Second
	remaining, ok := c.TimeRemaining()
	if !ok || remaining != 31*time.Second {
		t.Fatalf("remaining = %s, ok=%v, want 31s/true", remaining, ok)
	}

	defused(events.BombDefused{})
	if c.IsPlanted() {
		t.Fatalf("expected planted=false after defuse event")
	}

	plant(events.BombPlanted{})
	explode(events.BombExplode{})
	if c.IsPlanted() {
		t.Fatalf("expected planted=false after explode event")
	}

	plant(events.BombPlanted{})
	roundStart(events.RoundStart{})
	if c.IsPlanted() {
		t.Fatalf("expected planted=false after round start event")
	}
}
