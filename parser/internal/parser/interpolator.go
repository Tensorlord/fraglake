package parser

import (
	"math"
	"sort"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

func interpolatePlayerStates(states []models.PlayerState, tickStep int, tickRate float64) []models.PlayerState {
	if len(states) == 0 {
		return states
	}

	base := make([]models.PlayerState, len(states))
	copy(base, states)
	sortPlayerStates(base)

	if tickStep <= 1 {
		return base
	}

	byPlayer := make(map[uint64][]models.PlayerState)
	for _, st := range base {
		byPlayer[st.SteamID64] = append(byPlayer[st.SteamID64], st)
	}

	output := make([]models.PlayerState, 0, len(base))

	for _, slice := range byPlayer {
		sort.Slice(slice, func(i, j int) bool {
			return slice[i].Tick < slice[j].Tick
		})

		for idx := range slice {
			current := slice[idx]
			current.Interpolated = false
			output = append(output, current)

			if idx == len(slice)-1 {
				continue
			}

			next := slice[idx+1]
			deltaTick := next.Tick - current.Tick
			if deltaTick <= tickStep {
				continue
			}

			for tick := current.Tick + tickStep; tick < next.Tick; tick += tickStep {
				factor := float64(tick-current.Tick) / float64(deltaTick)
				interpolated := current
				interpolated.Tick = tick
				interpolated.Interpolated = true

				interpolated.Position.X = lerpFloat64(current.Position.X, next.Position.X, factor)
				interpolated.Position.Y = lerpFloat64(current.Position.Y, next.Position.Y, factor)
				interpolated.Position.Z = lerpFloat64(current.Position.Z, next.Position.Z, factor)

				interpolated.GameTime = interpolateGameTime(current.GameTime, next.GameTime, factor, tick, tickRate)
				interpolated.ViewX = lerpFloat32(current.ViewX, next.ViewX, factor)
				interpolated.ViewY = lerpFloat32(current.ViewY, next.ViewY, factor)

				output = append(output, interpolated)
			}
		}
	}

	sortPlayerStates(output)
	return output
}

func sortPlayerStates(states []models.PlayerState) {
	sort.SliceStable(states, func(i, j int) bool {
		if states[i].Tick == states[j].Tick {
			if states[i].SteamID64 == states[j].SteamID64 {
				if math.Abs(states[i].GameTime-states[j].GameTime) > 1e-6 {
					return states[i].GameTime < states[j].GameTime
				}
				if states[i].Interpolated == states[j].Interpolated {
					return states[i].Name < states[j].Name
				}
				return !states[i].Interpolated && states[j].Interpolated
			}
			return states[i].SteamID64 < states[j].SteamID64
		}
		return states[i].Tick < states[j].Tick
	})
}

func lerpFloat64(a, b float64, factor float64) float64 {
	return a + (b-a)*factor
}

func lerpFloat32(a, b float32, factor float64) float32 {
	return a + float32(float64(b-a)*factor)
}

func interpolateGameTime(a, b float64, factor float64, tick int, tickRate float64) float64 {
	if b > a {
		return lerpFloat64(a, b, factor)
	}

	if tickRate > 0 {
		return float64(tick) / tickRate
	}

	return a
}
