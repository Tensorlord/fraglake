package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

type contractFixtureSpec struct {
	file           string
	isArray        bool
	modelType      reflect.Type
	enumFields     []string
	nullableFields []string
}

var productionContractFixtures = []contractFixtureSpec{
	{
		file:           "bomb_events.json",
		isArray:        true,
		modelType:      reflect.TypeOf(models.BombEventBronze{}),
		enumFields:     []string{"player_team", "bomb_site_code"},
		nullableFields: []string{"round_time_from_freeze_start", "bomb_plant_tick", "start_tick", "end_tick"},
	},
	{
		file:       "damage_events.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.DamageEventBronze{}),
		enumFields: []string{"attacker_team", "victim_team", "weapon_type", "weapon_class", "hit_group"},
	},
	{
		file:       "economy_events.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.EconomyEventBronze{}),
		enumFields: []string{"player_team", "item_type", "item_class"},
	},
	{
		file:       "flash_events.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.FlashEventBronze{}),
		enumFields: []string{"flasher_team", "flashed_team"},
	},
	{
		file:      "freeze_time_changed_events.json",
		isArray:   true,
		modelType: reflect.TypeOf(models.FreezeTimeChangedBronze{}),
	},
	{
		file:       "grenade_events.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.GrenadeEventBronze{}),
		enumFields: []string{"thrower_team", "grenade_type"},
	},
	{
		file:           "kill_events.json",
		isArray:        true,
		modelType:      reflect.TypeOf(models.KillEventBronze{}),
		enumFields:     []string{"killer_team", "victim_team", "weapon_type", "weapon_class"},
		nullableFields: []string{"killer_steam_id", "assister_steam_id"},
	},
	{
		file:       "match_metadata.json",
		isArray:    false,
		modelType:  reflect.TypeOf(models.MatchMetadata{}),
		enumFields: nil,
	},
	{
		file:       "player_states.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.PlayerState{}),
		enumFields: []string{"team"},
	},
	{
		file:       "round_events.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.RoundEventBronze{}),
		enumFields: []string{"winner_team", "round_end_reason"},
	},
	{
		file:       "team_states.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.TeamState{}),
		enumFields: []string{"team"},
	},
	{
		file:       "weapon_fire_events.json",
		isArray:    true,
		modelType:  reflect.TypeOf(models.WeaponFireEventBronze{}),
		enumFields: []string{"shooter_team", "weapon_type", "weapon_class"},
	},
}

var optionalDebugContractFixtures = []contractFixtureSpec{
	{
		file:           "game_flow_events.json",
		isArray:        true,
		modelType:      reflect.TypeOf(models.GameFlowEventBronze{}),
		enumFields:     []string{"previous_phase", "new_phase", "old_team", "new_team"},
		nullableFields: []string{"round_num"},
	},
}

func TestBronzeContract_FixtureShapeAndRequiredFields(t *testing.T) {
	t.Parallel()

	for _, spec := range productionContractFixtures {
		spec := spec
		t.Run(spec.file, func(t *testing.T) {
			t.Parallel()

			data := readFixture(t, spec.file)
			records := decodeFixtureRecords(t, spec.file, data, spec.isArray)

			assertRequiredJSONFields(t, spec, records)
		})
	}
}

func TestBronzeContract_RawEnumCodesStayNumeric(t *testing.T) {
	t.Parallel()

	for _, spec := range productionContractFixtures {
		if len(spec.enumFields) == 0 {
			continue
		}

		spec := spec
		t.Run(spec.file, func(t *testing.T) {
			t.Parallel()

			data := readFixture(t, spec.file)
			records := decodeFixtureRecords(t, spec.file, data, spec.isArray)

			for idx, rec := range records {
				for _, field := range spec.enumFields {
					v, ok := rec[field]
					if !ok {
						t.Fatalf("enum field %q missing in %s record %d", field, spec.file, idx)
					}
					if _, ok := v.(float64); !ok {
						t.Fatalf("enum field %q in %s record %d is not numeric, got %T (%v)", field, spec.file, idx, v, v)
					}
				}
			}
		})
	}
}

func TestBronzeContract_NullableFieldsAllowNull(t *testing.T) {
	t.Parallel()

	for _, spec := range productionContractFixtures {
		if len(spec.nullableFields) == 0 {
			continue
		}

		spec := spec
		t.Run(spec.file, func(t *testing.T) {
			t.Parallel()

			data := readFixture(t, spec.file)
			records := decodeFixtureRecords(t, spec.file, data, spec.isArray)
			nullableByModel := pointerJSONFields(spec.modelType)

			for _, field := range spec.nullableFields {
				if _, ok := nullableByModel[field]; !ok {
					t.Fatalf("nullable field %q in %s is not pointer-backed in %s", field, spec.file, spec.modelType.Name())
				}

				hasNull := false
				for idx, rec := range records {
					v, ok := rec[field]
					if !ok {
						t.Fatalf("nullable field %q missing from %s record %d", field, spec.file, idx)
					}
					if v == nil {
						hasNull = true
						break
					}
				}
				if !hasNull {
					t.Fatalf("nullable field %q in %s never appears as null in fixture", field, spec.file)
				}
			}
		})
	}
}

func TestBronzeContract_GameFlowEventsAreOptionalDebugOutput(t *testing.T) {
	t.Parallel()

	for _, spec := range productionContractFixtures {
		if spec.file == "game_flow_events.json" {
			t.Fatalf("%s must not be part of the production-required bronze contract", spec.file)
		}
	}
	if len(optionalDebugContractFixtures) != 1 || optionalDebugContractFixtures[0].file != "game_flow_events.json" {
		t.Fatal("game_flow_events.json must remain documented as an optional/debug contract fixture")
	}
}

func TestBronzeContract_RequiredParserNativeParquetFiles(t *testing.T) {
	t.Parallel()

	expected := []string{
		"bomb_events.parquet",
		"damage_events.parquet",
		"kill_events.parquet",
		"flash_events.parquet",
		"round_events.parquet",
		"economy_events.parquet",
		"freeze_time_changed_events.parquet",
		"grenade_events.parquet",
		"weapon_fire_events.parquet",
		"event_index.parquet",
		"player_event_states.parquet",
		"player_states.parquet",
		"team_event_states.parquet",
		"team_states.parquet",
	}
	got := requiredParserNativeParquetContractFiles()
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("required parser-native Parquet files = %#v, want %#v", got, expected)
	}
	for _, file := range got {
		if strings.HasSuffix(file, ".json") {
			t.Fatalf("production contract must not use JSON compatibility fixture as canonical output: %s", file)
		}
	}
	if stringSliceContains(got, "game_flow_events.parquet") {
		t.Fatal("game_flow_events.parquet must remain optional/debug")
	}
	if stringSliceContains(got, "match_metadata.parquet") {
		t.Fatal("match_metadata.parquet must remain optional parser-observed metadata, not a production-required file")
	}
}

func TestBronzeContract_OptionalDebugFixtureShapeIfPresent(t *testing.T) {
	t.Parallel()

	for _, spec := range optionalDebugContractFixtures {
		spec := spec
		t.Run(spec.file, func(t *testing.T) {
			t.Parallel()

			data, ok := readOptionalFixture(t, spec.file)
			if !ok {
				t.Skipf("%s is optional/debug and has no production-required fixture", spec.file)
			}
			records := decodeFixtureRecords(t, spec.file, data, spec.isArray)

			assertRequiredJSONFields(t, spec, records)
			assertNumericEnumFields(t, spec, records)
		})
	}
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()

	path := contractFixturePath(name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", path, err)
	}
	return data
}

func readOptionalFixture(t *testing.T, name string) ([]byte, bool) {
	t.Helper()

	path := contractFixturePath(name)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false
		}
		t.Fatalf("read optional fixture %s: %v", path, err)
	}
	return data, true
}

func contractFixturePath(name string) string {
	return filepath.Join("testdata", "bronze", "contracts", "real_output_like", name)
}

func requiredParserNativeParquetContractFiles() []string {
	files := make([]string, 0, len(parserContractRequiredOutputStreams))
	for _, stream := range parserContractRequiredOutputStreams {
		files = append(files, stream+".parquet")
	}
	return files
}

func decodeFixtureRecords(t *testing.T, name string, data []byte, isArray bool) []map[string]any {
	t.Helper()

	if isArray {
		var records []map[string]any
		if err := json.Unmarshal(data, &records); err != nil {
			t.Fatalf("decode %s as array: %v", name, err)
		}
		if len(records) == 0 {
			t.Fatalf("fixture %s has empty array", name)
		}
		return records
	}

	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decode %s as object: %v", name, err)
	}
	if len(record) == 0 {
		t.Fatalf("fixture %s has empty object", name)
	}
	return []map[string]any{record}
}

func assertRequiredJSONFields(t *testing.T, spec contractFixtureSpec, records []map[string]any) {
	t.Helper()

	required := requiredJSONFields(spec.modelType)
	for idx, rec := range records {
		for _, field := range required {
			if _, ok := rec[field]; !ok {
				t.Fatalf("required field %q missing from %s record %d", field, spec.file, idx)
			}
		}
	}
}

func assertNumericEnumFields(t *testing.T, spec contractFixtureSpec, records []map[string]any) {
	t.Helper()

	for idx, rec := range records {
		for _, field := range spec.enumFields {
			v, ok := rec[field]
			if !ok {
				t.Fatalf("enum field %q missing in %s record %d", field, spec.file, idx)
			}
			if _, ok := v.(float64); !ok {
				t.Fatalf("enum field %q in %s record %d is not numeric, got %T (%v)", field, spec.file, idx, v, v)
			}
		}
	}
}

func requiredJSONFields(t reflect.Type) []string {
	fields := make([]string, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "" || tag == "-" {
			continue
		}

		parts := strings.Split(tag, ",")
		name := parts[0]
		if name == "" {
			continue
		}

		omitEmpty := false
		for _, opt := range parts[1:] {
			if opt == "omitempty" {
				omitEmpty = true
				break
			}
		}
		if !omitEmpty {
			fields = append(fields, name)
		}
	}
	return fields
}

func pointerJSONFields(t reflect.Type) map[string]struct{} {
	fields := make(map[string]struct{}, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Type.Kind() != reflect.Ptr {
			continue
		}

		tag := f.Tag.Get("json")
		if tag == "" || tag == "-" {
			continue
		}

		name := strings.Split(tag, ",")[0]
		if name != "" {
			fields[name] = struct{}{}
		}
	}
	return fields
}
