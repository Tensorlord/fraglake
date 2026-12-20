package parser

import (
	"math"
	"time"
)

type tickWindow struct {
	start int
	end   int
}

type tickSampler struct {
	cfg     *Config
	windows []tickWindow
	cursor  int
}

func newTickSampler(cfg *Config) *tickSampler {
	return &tickSampler{
		cfg:     cfg,
		windows: make([]tickWindow, 0, 128),
	}
}

func (s *tickSampler) MarkActionTick(tick int, window time.Duration, tickRate float64) {
	if tick < 0 {
		return
	}

	if s == nil || s.cfg == nil {
		return
	}

	if s.cfg.SamplingStrategy == SamplingNone || s.cfg.SamplingStrategy == SamplingFixed {
		return
	}

	start := tick
	end := tick

	if window > 0 && tickRate > 0 {
		ticksAround := int(math.Round(window.Seconds() * tickRate))
		if ticksAround < 0 {
			ticksAround = -ticksAround
		}

		if ticksAround > 0 {
			start = tick - ticksAround
			if start < 0 {
				start = 0
			}
			end = tick + ticksAround
		}
	}

	s.appendWindow(start, end)
}

func (s *tickSampler) appendWindow(start, end int) {
	if start > end {
		start, end = end, start
	}

	if len(s.windows) > 0 {
		prev := &s.windows[len(s.windows)-1]
		if start <= prev.end+1 {
			if end > prev.end {
				prev.end = end
			}
			return
		}
	}

	s.windows = append(s.windows, tickWindow{start: start, end: end})
}

func (s *tickSampler) IsActionTick(tick int) bool {
	if s == nil || s.cfg == nil {
		return false
	}

	for s.cursor < len(s.windows) && s.windows[s.cursor].end < tick {
		s.cursor++
	}

	if s.cursor >= len(s.windows) {
		return false
	}

	window := s.windows[s.cursor]
	if tick < window.start {
		return false
	}

	return tick <= window.end
}

func (s *tickSampler) ShouldSampleTick(tick int, immediate bool) bool {
	if s == nil || s.cfg == nil {
		return true
	}

	isAction := immediate
	if !isAction {
		isAction = s.IsActionTick(tick)
	}

	return s.cfg.ShouldSampleTick(tick, isAction)
}

func (s *tickSampler) Reset() {
	if s == nil {
		return
	}

	s.cursor = 0
	s.windows = s.windows[:0]
}
