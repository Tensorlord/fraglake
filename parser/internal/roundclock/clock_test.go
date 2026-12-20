package roundclock

import (
	"testing"
	"time"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	dp "github.com/markus-wa/godispatch"
)

type testParser struct {
	dem.Parser
	frame    int
	now      time.Duration
	gs       dem.GameState
	handlers []any
}

func (p *testParser) CurrentFrame() int          { return p.frame }
func (p *testParser) CurrentTime() time.Duration { return p.now }
func (p *testParser) GameState() dem.GameState   { return p.gs }
func (p *testParser) RegisterEventHandler(handler any) dp.HandlerIdentifier {
	p.handlers = append(p.handlers, handler)
	return nil
}

type testGameState struct {
	dem.GameState
	ingameTick int
}

func (s *testGameState) IngameTick() int { return s.ingameTick }

func TestElapsedRequiresSampleAndParser(t *testing.T) {
	c := New()

	if _, _, ok := c.Elapsed(); ok {
		t.Fatalf("expected elapsed to be invalid without parser/sample")
	}

	if _, _, ok := c.ElapsedFromStart(); ok {
		t.Fatalf("expected elapsed-from-start to be invalid without parser/sample")
	}

	if _, _, ok, source := c.ElapsedFromFreezeEndOrStart(); ok || source != "" {
		t.Fatalf("expected elapsed-from-freeze-or-start to be invalid without parser/sample")
	}
}

func TestElapsedFromRoundStartUsesIngameTickWhenAvailable(t *testing.T) {
	p := &testParser{frame: 100, now: 10 * time.Second, gs: &testGameState{ingameTick: 120}}
	c := New()
	c.parser = p

	c.captureRoundStart()

	p.frame = 140
	p.now = 16 * time.Second
	p.gs = &testGameState{ingameTick: 170}

	ticks, elapsed, ok := c.ElapsedFromStart()
	if !ok {
		t.Fatalf("expected elapsed-from-start to be valid")
	}
	if ticks != 50 {
		t.Fatalf("ticks = %d, want 50", ticks)
	}
	if elapsed != 6*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 6*time.Second)
	}
}

func TestElapsedFromRoundStartFallsBackToCurrentFrame(t *testing.T) {
	p := &testParser{frame: 100, now: 10 * time.Second}
	c := New()
	c.parser = p

	c.captureRoundStart()

	p.frame = 145
	p.now = 16 * time.Second

	ticks, elapsed, ok := c.ElapsedFromStart()
	if !ok {
		t.Fatalf("expected elapsed-from-start to be valid")
	}
	if ticks != 45 {
		t.Fatalf("ticks = %d, want 45", ticks)
	}
	if elapsed != 6*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 6*time.Second)
	}
}

func TestElapsedUsesFreezeEndWhenCaptured(t *testing.T) {
	p := &testParser{frame: 100, now: 20 * time.Second, gs: &testGameState{ingameTick: 100}}
	c := New()
	c.parser = p

	c.captureRoundStart()

	p.frame = 130
	p.now = 25 * time.Second
	p.gs = &testGameState{ingameTick: 130}
	c.captureFreezeEnd()

	p.frame = 150
	p.now = 28 * time.Second
	p.gs = &testGameState{ingameTick: 150}

	ticks, elapsed, ok := c.Elapsed()
	if !ok {
		t.Fatalf("expected elapsed to be valid")
	}
	if ticks != 20 {
		t.Fatalf("ticks = %d, want 20", ticks)
	}
	if elapsed != 3*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 3*time.Second)
	}

	ticks, elapsed, ok, source := c.ElapsedFromFreezeEndOrStart()
	if !ok {
		t.Fatalf("expected elapsed-from-freeze-or-start to be valid")
	}
	if source != "freeze_end" {
		t.Fatalf("source = %q, want freeze_end", source)
	}
	if ticks != 20 {
		t.Fatalf("ticks = %d, want 20", ticks)
	}
	if elapsed != 3*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 3*time.Second)
	}
}

func TestElapsedClampsNegativeValues(t *testing.T) {
	p := &testParser{frame: 200, now: 10 * time.Second, gs: &testGameState{ingameTick: 200}}
	c := New()
	c.parser = p
	c.captureRoundStart()

	p.frame = 190
	p.now = 9 * time.Second
	p.gs = &testGameState{ingameTick: 190}

	ticks, elapsed, ok := c.ElapsedFromStart()
	if !ok {
		t.Fatalf("expected elapsed-from-start to be valid")
	}
	if ticks != 0 {
		t.Fatalf("ticks = %d, want 0", ticks)
	}
	if elapsed != 0 {
		t.Fatalf("elapsed = %s, want 0", elapsed)
	}
}

func TestElapsedFromFreezeEndOrStartFallsBackToRoundStart(t *testing.T) {
	p := &testParser{frame: 100, now: 30 * time.Second, gs: &testGameState{ingameTick: 100}}
	c := New()
	c.parser = p
	c.captureRoundStart()

	p.frame = 125
	p.now = 35 * time.Second
	p.gs = &testGameState{ingameTick: 125}

	ticks, elapsed, ok, source := c.ElapsedFromFreezeEndOrStart()
	if !ok {
		t.Fatalf("expected elapsed-from-freeze-or-start to be valid")
	}
	if source != "round_start" {
		t.Fatalf("source = %q, want round_start", source)
	}
	if ticks != 25 {
		t.Fatalf("ticks = %d, want 25", ticks)
	}
	if elapsed != 5*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 5*time.Second)
	}
}

func TestResetClearsState(t *testing.T) {
	p := &testParser{frame: 100, now: 10 * time.Second, gs: &testGameState{ingameTick: 100}}
	c := New()
	c.parser = p
	c.captureRoundStart()

	c.Reset()

	if _, _, ok := c.Elapsed(); ok {
		t.Fatalf("expected elapsed to be invalid after reset")
	}
	if _, _, ok := c.ElapsedFromStart(); ok {
		t.Fatalf("expected elapsed-from-start to be invalid after reset")
	}
	if _, _, ok, source := c.ElapsedFromFreezeEndOrStart(); ok || source != "" {
		t.Fatalf("expected elapsed-from-freeze-or-start to be invalid after reset")
	}
}

func TestRegisterCapturesRoundLifecycleHandlers(t *testing.T) {
	p := &testParser{frame: 10, now: 2 * time.Second, gs: &testGameState{ingameTick: 10}}
	c := New()

	c.Register(nil)
	if len(p.handlers) != 0 {
		t.Fatalf("expected nil register to not add handlers, got %d", len(p.handlers))
	}

	c.Register(p)
	if len(p.handlers) != 2 {
		t.Fatalf("expected 2 handlers to be registered, got %d", len(p.handlers))
	}

	roundStart, ok := p.handlers[0].(func(events.RoundStart))
	if !ok {
		t.Fatalf("first registered handler type mismatch: %T", p.handlers[0])
	}
	freezeEnd, ok := p.handlers[1].(func(events.RoundFreezetimeEnd))
	if !ok {
		t.Fatalf("second registered handler type mismatch: %T", p.handlers[1])
	}

	roundStart(events.RoundStart{})
	p.frame = 30
	p.now = 7 * time.Second
	p.gs = &testGameState{ingameTick: 30}
	freezeEnd(events.RoundFreezetimeEnd{})

	p.frame = 45
	p.now = 10 * time.Second
	p.gs = &testGameState{ingameTick: 45}

	ticks, elapsed, ok := c.Elapsed()
	if !ok {
		t.Fatalf("expected elapsed to be valid after lifecycle events")
	}
	if ticks != 15 {
		t.Fatalf("ticks = %d, want 15", ticks)
	}
	if elapsed != 3*time.Second {
		t.Fatalf("elapsed = %s, want %s", elapsed, 3*time.Second)
	}
}
