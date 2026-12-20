package parser

import (
	"testing"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

func TestInterpolatePlayerStates_InsertsIntermediateSamples(t *testing.T) {
	states := []models.PlayerState{
		{
			Tick:      100,
			GameTime:  10.0,
			SteamID64: 1,
			Name:      "p1",
			Position:  models.Position{X: 0, Y: 0, Z: 0},
			ViewX:     10,
			ViewY:     20,
		},
		{
			Tick:      104,
			GameTime:  10.4,
			SteamID64: 1,
			Name:      "p1",
			Position:  models.Position{X: 40, Y: 20, Z: 10},
			ViewX:     50,
			ViewY:     60,
		},
	}

	got := interpolatePlayerStates(states, 2, 64)
	if len(got) != 3 {
		t.Fatalf("expected 3 states, got %d", len(got))
	}

	mid := got[1]
	if mid.Tick != 102 {
		t.Fatalf("expected interpolated tick 102, got %d", mid.Tick)
	}
	if !mid.Interpolated {
		t.Fatalf("expected middle state to be interpolated")
	}
	if mid.Position != (models.Position{X: 20, Y: 10, Z: 5}) {
		t.Fatalf("unexpected interpolated position: %+v", mid.Position)
	}
	if mid.ViewX != 30 || mid.ViewY != 40 {
		t.Fatalf("unexpected interpolated view angles: view_x=%f view_y=%f", mid.ViewX, mid.ViewY)
	}
	if mid.GameTime <= got[0].GameTime || mid.GameTime >= got[2].GameTime {
		t.Fatalf("expected interpolated gametime between endpoints, got %f", mid.GameTime)
	}
}

func TestInterpolatePlayerStates_NoInterpolationWhenTickStepIsOne(t *testing.T) {
	states := []models.PlayerState{
		{Tick: 10, GameTime: 1.0, SteamID64: 2, Name: "p2"},
		{Tick: 12, GameTime: 1.2, SteamID64: 2, Name: "p2"},
	}

	got := interpolatePlayerStates(states, 1, 64)
	if len(got) != 2 {
		t.Fatalf("expected 2 states, got %d", len(got))
	}
	for i := range got {
		if got[i].Interpolated {
			t.Fatalf("expected no interpolated states when tick step is 1")
		}
	}
}
