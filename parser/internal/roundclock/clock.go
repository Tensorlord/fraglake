package roundclock

import (
	"sync"
	"time"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

// Clock tracks the elapsed time within the current round.
type Clock struct {
	mu             sync.RWMutex
	parser         dem.Parser
	roundStartTick int
	roundStartTime time.Duration
	freezeEndTick  int
	freezeEndTime  time.Duration
	hasSample      bool
	hasFreezeEnd   bool
}

// New constructs a new round clock instance.
func New() *Clock {
	return &Clock{}
}

// Register wires the clock into the supplied parser so it can
// observe round lifecycle events and capture their start times.
func (c *Clock) Register(parser dem.Parser) {
	if parser == nil {
		return
	}

	c.mu.Lock()
	c.parser = parser
	c.mu.Unlock()

	parser.RegisterEventHandler(func(events.RoundStart) {
		c.captureRoundStart()
	})

	parser.RegisterEventHandler(func(events.RoundFreezetimeEnd) {
		c.captureFreezeEnd()
	})
}

// captureRoundStart stores the latest round start tick/time snapshot.
func (c *Clock) captureRoundStart() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.parser == nil {
		return
	}

	tick := c.parser.CurrentFrame()
	if gs := c.parser.GameState(); gs != nil {
		tick = gs.IngameTick()
	}

	c.roundStartTick = tick
	c.roundStartTime = c.parser.CurrentTime()
	c.hasSample = true
	c.hasFreezeEnd = false
	c.freezeEndTick = 0
	c.freezeEndTime = 0
}

// captureFreezeEnd stores the latest freeze-time end tick/time snapshot.
func (c *Clock) captureFreezeEnd() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.parser == nil {
		return
	}

	tick := c.parser.CurrentFrame()
	if gs := c.parser.GameState(); gs != nil {
		tick = gs.IngameTick()
	}

	c.freezeEndTick = tick
	c.freezeEndTime = c.parser.CurrentTime()
	c.hasFreezeEnd = true
}

// Elapsed returns the ticks and duration elapsed since the last round
// transition that the clock observed. The boolean indicates whether the
// value is valid (i.e. a round start has been observed).
func (c *Clock) Elapsed() (int, time.Duration, bool) {
	c.mu.RLock()
	parser := c.parser
	startTick := c.roundStartTick
	startTime := c.roundStartTime
	ready := c.hasSample
	freezeEndTick := c.freezeEndTick
	freezeEndTime := c.freezeEndTime
	hasFreezeEnd := c.hasFreezeEnd
	c.mu.RUnlock()

	if parser == nil || !ready {
		return 0, 0, false
	}

	tick := parser.CurrentFrame()
	if gs := parser.GameState(); gs != nil {
		tick = gs.IngameTick()
	}

	if hasFreezeEnd {
		startTick = freezeEndTick
		startTime = freezeEndTime
	}

	deltaTicks := tick - startTick
	if deltaTicks < 0 {
		deltaTicks = 0
	}

	elapsed := parser.CurrentTime() - startTime
	if elapsed < 0 {
		elapsed = 0
	}

	return deltaTicks, elapsed, true
}

// ElapsedFromStart returns ticks/duration since round start.
func (c *Clock) ElapsedFromStart() (int, time.Duration, bool) {
	c.mu.RLock()
	parser := c.parser
	startTick := c.roundStartTick
	startTime := c.roundStartTime
	ready := c.hasSample
	c.mu.RUnlock()

	if parser == nil || !ready {
		return 0, 0, false
	}

	tick := parser.CurrentFrame()
	if gs := parser.GameState(); gs != nil {
		tick = gs.IngameTick()
	}

	deltaTicks := tick - startTick
	if deltaTicks < 0 {
		deltaTicks = 0
	}

	elapsed := parser.CurrentTime() - startTime
	if elapsed < 0 {
		elapsed = 0
	}

	return deltaTicks, elapsed, true
}

// ElapsedFromFreezeEndOrStart returns ticks/duration since freeze end if available,
// otherwise since round start. The source is "freeze_end" or "round_start".
func (c *Clock) ElapsedFromFreezeEndOrStart() (int, time.Duration, bool, string) {
	c.mu.RLock()
	parser := c.parser
	startTick := c.roundStartTick
	startTime := c.roundStartTime
	ready := c.hasSample
	freezeEndTick := c.freezeEndTick
	freezeEndTime := c.freezeEndTime
	hasFreezeEnd := c.hasFreezeEnd
	c.mu.RUnlock()

	if parser == nil || !ready {
		return 0, 0, false, ""
	}

	source := "round_start"
	if hasFreezeEnd {
		startTick = freezeEndTick
		startTime = freezeEndTime
		source = "freeze_end"
	}

	tick := parser.CurrentFrame()
	if gs := parser.GameState(); gs != nil {
		tick = gs.IngameTick()
	}

	deltaTicks := tick - startTick
	if deltaTicks < 0 {
		deltaTicks = 0
	}

	elapsed := parser.CurrentTime() - startTime
	if elapsed < 0 {
		elapsed = 0
	}

	return deltaTicks, elapsed, true, source
}

// Reset clears tracked round timing data.
func (c *Clock) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.roundStartTick = 0
	c.roundStartTime = 0
	c.hasSample = false
	c.freezeEndTick = 0
	c.freezeEndTime = 0
	c.hasFreezeEnd = false
}
