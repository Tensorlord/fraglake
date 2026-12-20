package legacy_tests

import (
	"errors"
	"os"
	"testing"
)

func TestPhase1DeprecatedLegacyTestsRemainRetired(t *testing.T) {
	t.Parallel()

	deprecatedPaths := []string{
		"internal/handlers_tests/bomb_events_test.go",
		"internal/handlers_tests/collector_helper_test.go",
		"internal/handlers_tests/damage_events_test.go",
		"internal/handlers_tests/economy_events_test.go",
		"internal/handlers_tests/flash_events_test.go",
		"internal/handlers_tests/freeze_value_test.go",
		"internal/handlers_tests/game_flow_events_test.go",
		"internal/handlers_tests/grenade_events_test.go",
		"internal/handlers_tests/kill_events_test.go",
		"internal/handlers_tests/player_events_test.go",
		"internal/handlers_tests/post_freeze_equipment_test.go",
		"internal/handlers_tests/round_events_test.go",
		"internal/handlers_tests/weapon_fire_events_test.go",
		"internal/parser/config_test.go",
		"internal/parser/interpolator_test.go",
		"internal/parser/parser_test.go",
		"internal/parser/sampler_test.go",
		"internal/writers/json_writer_test.go",
		"internal/writers/parquet_writer_test.go",
		"internal/writers/writer_benchmark_test.go",
	}

	for _, path := range deprecatedPaths {
		_, err := os.Stat(path)
		if err == nil {
			t.Errorf("deprecated legacy test reintroduced: %s", path)
			continue
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("unable to verify deprecated path %s: %v", path, err)
		}
	}
}
