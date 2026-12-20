package bombclock

import (
	"sync"
	"time"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

// fallbackBombDuration is the default C4 timer used if the demo doesn't expose one.
const fallbackBombDuration = 40 * time.Second

// Clock tracks bomb plant timing and remaining fuse duration.
type Clock struct {
	mu        sync.RWMutex
	parser    dem.Parser
	planted   bool
	plantTime time.Duration
	duration  time.Duration
}

// New constructs an empty bomb clock.
func New() *Clock {
	return &Clock{}
}

// Register wires the clock into the parser to observe bomb lifecycle events.
func (c *Clock) Register(parser dem.Parser) {
	if parser == nil {
		return
	}

	c.mu.Lock()
	c.parser = parser
	c.mu.Unlock()

	parser.RegisterEventHandler(func(events.BombPlanted) {
		c.capture()
	})

	parser.RegisterEventHandler(func(events.BombDefused) {
		c.reset()
	})

	parser.RegisterEventHandler(func(events.BombExplode) {
		c.reset()
	})

	parser.RegisterEventHandler(func(events.RoundStart) {
		c.reset()
	})
}

// capture records the current time and bomb duration when a plant occurs.
func (c *Clock) capture() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.parser == nil {
		return
	}

	duration := fallbackBombDuration
	if gs := c.parser.GameState(); gs != nil {
		if rules := gs.Rules(); rules != nil {
			if bombTime, err := rules.BombTime(); err == nil && bombTime > 0 {
				duration = bombTime
			}
		}
	}

	c.planted = true
	c.plantTime = c.parser.CurrentTime()
	c.duration = duration
}

// reset clears bomb timing state.
func (c *Clock) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.planted = false
	c.plantTime = 0
	c.duration = 0
}

// TimeRemaining returns how long until detonation, if the bomb is currently planted.
func (c *Clock) TimeRemaining() (time.Duration, bool) {
	c.mu.RLock()
	planted := c.planted
	parser := c.parser
	plantTime := c.plantTime
	duration := c.duration
	c.mu.RUnlock()

	if !planted || parser == nil {
		return 0, false
	}

	if duration <= 0 {
		duration = fallbackBombDuration
	}

	elapsed := parser.CurrentTime() - plantTime
	if elapsed < 0 {
		elapsed = 0
	}

	remaining := duration - elapsed
	if remaining < 0 {
		remaining = 0
	}

	return remaining, true
}

// TimeSincePlant returns how much time has elapsed since the bomb was planted.
func (c *Clock) TimeSincePlant() (time.Duration, bool) {
	c.mu.RLock()
	planted := c.planted
	parser := c.parser
	plantTime := c.plantTime
	c.mu.RUnlock()

	if !planted || parser == nil {
		return 0, false
	}

	elapsed := parser.CurrentTime() - plantTime
	if elapsed < 0 {
		elapsed = 0
	}

	return elapsed, true
}

// Duration returns the current bomb timer duration in seconds, if available.
func (c *Clock) Duration() (time.Duration, bool) {
	c.mu.RLock()
	planted := c.planted
	duration := c.duration
	c.mu.RUnlock()

	if !planted {
		return 0, false
	}

	if duration <= 0 {
		duration = fallbackBombDuration
	}

	return duration, true
}

// IsPlanted reports whether the bomb is currently ticking.
func (c *Clock) IsPlanted() bool {
	c.mu.RLock()
	planted := c.planted
	c.mu.RUnlock()
	return planted
}

// Reset clears the clock externally (e.g. when parser is reused).
func (c *Clock) Reset() {
	c.reset()
}
