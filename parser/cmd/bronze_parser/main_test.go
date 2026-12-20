package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/bronze_handlers"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/Tensorlord/fraglake/parser/internal/writers"
	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
)

func TestRunVersionDoesNotRequireDemo(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	exitCode := run([]string{"--version"}, &stdout, &stderr)
	if exitCode != 0 {
		t.Fatalf("run(--version) exit code = %d, want 0", exitCode)
	}
	if stderr.Len() != 0 {
		t.Fatalf("run(--version) wrote unexpected stderr: %q", stderr.String())
	}

	output := stdout.String()
	for _, want := range []string{"version=", "commit=", "build_date=", "schema_version="} {
		if !strings.Contains(output, want) {
			t.Fatalf("run(--version) output missing %q: %q", want, output)
		}
	}
	if strings.Contains(output, "-demo flag is required") {
		t.Fatalf("run(--version) unexpectedly required -demo: %q", output)
	}
}

func TestRunStillRequiresDemoForParsing(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	exitCode := run(nil, &stdout, &stderr)
	if exitCode != 1 {
		t.Fatalf("run() exit code = %d, want 1", exitCode)
	}
	if !strings.Contains(stdout.String(), "-demo flag is required") {
		t.Fatalf("run() stdout missing -demo error: %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "Usage of bronze_parser") {
		t.Fatalf("run() stderr missing usage: %q", stderr.String())
	}
}

func TestBuildIdentityOutputUsesLdflagsCompatibleVars(t *testing.T) {
	origVersion := version
	origCommit := commit
	origBuildDate := buildDate
	origSchemaVersion := schemaVersion
	t.Cleanup(func() {
		version = origVersion
		commit = origCommit
		buildDate = origBuildDate
		schemaVersion = origSchemaVersion
	})

	version = "v9.8.7"
	commit = "abc1234"
	buildDate = "2026-05-22T16:00:00Z"
	schemaVersion = "bronze_parser_v9.8"

	output := buildIdentityOutput()
	for _, want := range []string{
		"version=v9.8.7",
		"commit=abc1234",
		"build_date=2026-05-22T16:00:00Z",
		"schema_version=bronze_parser_v9.8",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("buildIdentityOutput() missing %q: %q", want, output)
		}
	}
}

func TestHasPositiveRoundContext(t *testing.T) {
	for _, tt := range []struct {
		name         string
		currentRound int
		want         bool
	}{
		{name: "unset", currentRound: 0, want: false},
		{name: "negative", currentRound: -1, want: false},
		{name: "positive", currentRound: 1, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := &BronzeParser{currentRound: tt.currentRound}
			if got := p.hasPositiveRoundContext(); got != tt.want {
				t.Fatalf("hasPositiveRoundContext() = %t, want %t", got, tt.want)
			}
		})
	}
}

type bombDurationParserStub struct {
	dem.Parser
	gs dem.GameState
}

func (p *bombDurationParserStub) GameState() dem.GameState { return p.gs }

type bombDurationGameStateStub struct {
	dem.GameState
	rules dem.GameRules
}

func (s *bombDurationGameStateStub) Rules() dem.GameRules { return s.rules }

type bombDurationRulesStub struct {
	dem.GameRules
	bombTime time.Duration
	err      error
}

func (r *bombDurationRulesStub) BombTime() (time.Duration, error) {
	return r.bombTime, r.err
}

func TestResolveBombDurationSecondsUsesGameRulesBeforeFallback(t *testing.T) {
	t.Parallel()

	p := &BronzeParser{
		bombClock: bombclock.New(),
		demoParser: &bombDurationParserStub{
			gs: &bombDurationGameStateStub{
				rules: &bombDurationRulesStub{bombTime: 35 * time.Second},
			},
		},
	}

	if got := p.resolveBombDurationSeconds(); got != 35 {
		t.Fatalf("resolveBombDurationSeconds() = %v, want 35", got)
	}
}

func TestResolveBombDurationSecondsFallsBackOnlyWhenRulesInvalid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		gs   dem.GameState
	}{
		{name: "nil game state", gs: nil},
		{name: "nil rules", gs: &bombDurationGameStateStub{}},
		{name: "zero rules bomb time", gs: &bombDurationGameStateStub{rules: &bombDurationRulesStub{}}},
		{name: "negative rules bomb time", gs: &bombDurationGameStateStub{rules: &bombDurationRulesStub{bombTime: -1 * time.Second}}},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &BronzeParser{
				bombClock:  bombclock.New(),
				demoParser: &bombDurationParserStub{gs: tt.gs},
			}

			if got := p.resolveBombDurationSeconds(); got != 40 {
				t.Fatalf("resolveBombDurationSeconds() = %v, want 40", got)
			}
		})
	}
}

func newTestParser(outputDir string, useJSON, useParquet bool) *BronzeParser {
	p := &BronzeParser{
		outputDir: outputDir,
	}

	if useJSON {
		p.jsonWriter = writers.NewJSONWriter(outputDir, false, false)
	}

	if useParquet {
		p.parquetWriter = writers.NewParquetWriter(outputDir, writers.CompressionSnappy)
	}

	return p
}

func newSaveEventsTestParser(outputDir string, matchID string) *BronzeParser {
	rc := roundclock.New()
	bc := bombclock.New()
	return &BronzeParser{
		matchID:    matchID,
		outputDir:  outputDir,
		jsonWriter: writers.NewJSONWriter(outputDir, false, false),

		bombHandler:    bronze_handlers.NewBombEventHandlerBronze(matchID, rc, bc),
		damageHandler:  bronze_handlers.NewDamageEventHandlerBronze(matchID, rc, bc),
		killHandler:    bronze_handlers.NewKillEventHandlerBronze(matchID, rc, bc),
		flashHandler:   bronze_handlers.NewFlashEventHandlerBronze(matchID, rc, bc),
		roundHandler:   bronze_handlers.NewRoundEventHandlerBronze(matchID),
		grenadeHandler: bronze_handlers.NewGrenadeEventHandlerBronze(matchID, rc, bc),

		enableEconomyEvents:  false,
		enableGameFlowEvents: false,
		enableWeaponFires:    false,
		enablePlayerStates:   false,
		enableTeamStates:     false,
	}
}

func readParserManifest(t *testing.T, outputDir string) parserManifest {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(outputDir, parserManifestFilename))
	if err != nil {
		t.Fatalf("read parser manifest: %v", err)
	}

	var manifest parserManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatalf("decode parser manifest: %v", err)
	}
	return manifest
}

func sha256HexForFile(t *testing.T, path string) string {
	t.Helper()

	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("read checksum target: %v", err)
	}
	defer file.Close()

	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		t.Fatalf("read checksum target: %v", err)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func manifestFileByPath(manifest parserManifest, path string) (parserManifestFile, bool) {
	for _, file := range manifest.Files {
		if file.Path == path {
			return file, true
		}
	}
	return parserManifestFile{}, false
}

func stringSliceContains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestSaveData_WriterCombinations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		useJSON    bool
		useParquet bool
		expectJSON bool
		expectParq bool
		baseName   string
		data       interface{}
	}{
		{
			name:       "json_only",
			useJSON:    true,
			useParquet: false,
			expectJSON: true,
			expectParq: false,
			baseName:   "bomb_events_json",
			data:       []models.BombEventBronze{{Tick: 1, MatchID: "match-1"}},
		},
		{
			name:       "parquet_only",
			useJSON:    false,
			useParquet: true,
			expectJSON: false,
			expectParq: true,
			baseName:   "bomb_events_parquet",
			data:       []models.BombEventBronze{},
		},
		{
			name:       "both_writers",
			useJSON:    true,
			useParquet: true,
			expectJSON: true,
			expectParq: true,
			baseName:   "bomb_events_both",
			data:       []models.BombEventBronze{},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			outputDir := t.TempDir()
			p := newTestParser(outputDir, tt.useJSON, tt.useParquet)

			if err := p.saveData(tt.baseName, tt.data); err != nil {
				t.Fatalf("saveData returned error: %v", err)
			}

			jsonPath := filepath.Join(outputDir, tt.baseName+".json")
			parquetPath := filepath.Join(outputDir, tt.baseName+".parquet")

			if _, err := os.Stat(jsonPath); tt.expectJSON {
				if err != nil {
					t.Fatalf("expected JSON file %q to exist: %v", jsonPath, err)
				}
			} else if !os.IsNotExist(err) {
				t.Fatalf("did not expect JSON file %q to exist", jsonPath)
			}

			if _, err := os.Stat(parquetPath); tt.expectParq {
				if err != nil {
					t.Fatalf("expected Parquet file %q to exist: %v", parquetPath, err)
				}
			} else if !os.IsNotExist(err) {
				t.Fatalf("did not expect Parquet file %q to exist", parquetPath)
			}
		})
	}
}

func TestSaveData_EmptySliceBehavior(t *testing.T) {
	t.Parallel()

	outputDir := t.TempDir()
	p := newTestParser(outputDir, true, true)

	baseName := "empty_bomb_events"
	if err := p.saveData(baseName, []models.BombEventBronze{}); err != nil {
		t.Fatalf("saveData returned error for empty slice: %v", err)
	}

	jsonPath := filepath.Join(outputDir, baseName+".json")
	if _, err := os.Stat(jsonPath); err != nil {
		t.Fatalf("expected JSON file for empty slice: %v", err)
	}

	parquetPath := filepath.Join(outputDir, baseName+".parquet")
	info, err := os.Stat(parquetPath)
	if err != nil {
		t.Fatalf("expected Parquet file for empty slice: %v", err)
	}
	if info.Size() != 0 {
		t.Fatalf("expected empty Parquet file size for empty slice, got %d", info.Size())
	}
}

func TestSaveJSON_EncodeError(t *testing.T) {
	t.Parallel()

	p := &BronzeParser{outputDir: t.TempDir()}

	err := p.saveJSON("bad.json", map[string]float64{"not_a_number": math.NaN()})
	if err == nil {
		t.Fatal("expected saveJSON to return an encoding error for NaN")
	}
}

func TestSaveParquet_UnsupportedTypeError(t *testing.T) {
	t.Parallel()

	p := newTestParser(t.TempDir(), false, true)

	err := p.saveParquet("unsupported.parquet", struct{ Value int }{Value: 1})
	if err == nil {
		t.Fatal("expected saveParquet to return unsupported type error")
	}
	if !strings.Contains(err.Error(), "unsupported data type for parquet") {
		t.Fatalf("expected unsupported parquet type error, got: %v", err)
	}
}

func TestSaveParquet_WritesNonEmptyBombEvents(t *testing.T) {
	t.Parallel()

	outputDir := t.TempDir()
	p := newTestParser(outputDir, false, true)

	if err := p.saveParquet("bomb_events.parquet", []models.BombEventBronze{{
		Tick:      1,
		MatchID:   "match-1",
		EventType: "drop",
	}}); err != nil {
		t.Fatalf("saveParquet returned error: %v", err)
	}

	info, err := os.Stat(filepath.Join(outputDir, "bomb_events.parquet"))
	if err != nil {
		t.Fatalf("expected Parquet file to exist: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("expected non-empty Parquet file")
	}
}

func TestSaveData_UnsupportedTypeParquetPath(t *testing.T) {
	t.Parallel()

	outputDir := t.TempDir()
	p := newTestParser(outputDir, true, true)

	baseName := "unsupported"
	err := p.saveData(baseName, struct{ Value int }{Value: 1})
	if err == nil {
		t.Fatal("expected saveData to return error when parquet writer gets unsupported type")
	}
	if !strings.Contains(err.Error(), "errors saving data") {
		t.Fatalf("expected wrapped saveData error, got: %v", err)
	}
	if !strings.Contains(err.Error(), "Parquet:") {
		t.Fatalf("expected parquet-specific saveData error, got: %v", err)
	}

	jsonPath := filepath.Join(outputDir, baseName+".json")
	if _, statErr := os.Stat(jsonPath); statErr != nil {
		t.Fatalf("expected JSON output to be written even when parquet fails: %v", statErr)
	}
}

func TestSaveEvents_WritesCoreBronzeOutputs(t *testing.T) {
	t.Parallel()

	outputDir := t.TempDir()
	rc := roundclock.New()
	bc := bombclock.New()
	p := &BronzeParser{
		outputDir:  outputDir,
		jsonWriter: writers.NewJSONWriter(outputDir, false, false),

		bombHandler:    bronze_handlers.NewBombEventHandlerBronze("match-1", rc, bc),
		damageHandler:  bronze_handlers.NewDamageEventHandlerBronze("match-1", rc, bc),
		killHandler:    bronze_handlers.NewKillEventHandlerBronze("match-1", rc, bc),
		flashHandler:   bronze_handlers.NewFlashEventHandlerBronze("match-1", rc, bc),
		roundHandler:   bronze_handlers.NewRoundEventHandlerBronze("match-1"),
		grenadeHandler: bronze_handlers.NewGrenadeEventHandlerBronze("match-1", rc, bc),

		enableEconomyEvents:  false,
		enableGameFlowEvents: false,
		enableWeaponFires:    false,
		enablePlayerStates:   false,
		enableTeamStates:     false,
	}

	if err := p.SaveEvents(); err != nil {
		t.Fatalf("SaveEvents returned error: %v", err)
	}

	expected := []string{
		"bomb_events.json",
		"damage_events.json",
		"kill_events.json",
		"flash_events.json",
		"round_events.json",
		"grenade_events.json",
		parserManifestFilename,
	}
	for _, name := range expected {
		if _, err := os.Stat(filepath.Join(outputDir, name)); err != nil {
			t.Fatalf("expected output %q to be written: %v", name, err)
		}
	}
}

func TestSaveEvents_WritesOptionalBronzeOutputsWhenEnabled(t *testing.T) {
	t.Parallel()

	outputDir := t.TempDir()
	rc := roundclock.New()
	bc := bombclock.New()
	p := &BronzeParser{
		outputDir:  outputDir,
		jsonWriter: writers.NewJSONWriter(outputDir, false, false),

		bombHandler:              bronze_handlers.NewBombEventHandlerBronze("match-1", rc, bc),
		damageHandler:            bronze_handlers.NewDamageEventHandlerBronze("match-1", rc, bc),
		killHandler:              bronze_handlers.NewKillEventHandlerBronze("match-1", rc, bc),
		flashHandler:             bronze_handlers.NewFlashEventHandlerBronze("match-1", rc, bc),
		roundHandler:             bronze_handlers.NewRoundEventHandlerBronze("match-1"),
		economyHandler:           bronze_handlers.NewEconomyEventHandlerBronze("match-1", rc),
		gameFlowHandler:          bronze_handlers.NewGameFlowEventHandlerBronze("match-1", rc),
		freezeTimeChangedHandler: bronze_handlers.NewFreezeTimeChangedHandlerBronze("match-1", rc),
		grenadeHandler:           bronze_handlers.NewGrenadeEventHandlerBronze("match-1", rc, bc),
		weaponFireHandler:        bronze_handlers.NewWeaponFireEventHandlerBronze("match-1", rc, bc),

		enableEconomyEvents:  true,
		enableGameFlowEvents: true,
		enableWeaponFires:    true,
		enablePlayerStates:   true,
		enableTeamStates:     true,

		playerStates: []models.PlayerState{{MatchID: "match-1", Tick: 1}},
		teamStates:   []models.TeamState{{MatchID: "match-1", Tick: 1}},
		metadata:     &models.MatchMetadata{MatchID: "match-1"},
	}

	if err := p.SaveEvents(); err != nil {
		t.Fatalf("SaveEvents returned error: %v", err)
	}

	expected := []string{
		"economy_events.json",
		"game_flow_events.json",
		"freeze_time_changed_events.json",
		"weapon_fire_events.json",
		"player_states.json",
		"team_states.json",
		"match_metadata.json",
	}
	for _, name := range expected {
		if _, err := os.Stat(filepath.Join(outputDir, name)); err != nil {
			t.Fatalf("expected optional output %q to be written: %v", name, err)
		}
	}
}

func TestSaveEvents_WritesParserManifestForSuccessfulOutput(t *testing.T) {
	outputDir := t.TempDir()
	origVersion := version
	origCommit := commit
	origBuildDate := buildDate
	origSchemaVersion := schemaVersion
	t.Cleanup(func() {
		version = origVersion
		commit = origCommit
		buildDate = origBuildDate
		schemaVersion = origSchemaVersion
	})

	version = "v1.2.3-test"
	commit = "abc123-test"
	buildDate = "2026-05-23T06:00:00Z"
	schemaVersion = "bronze_parser_v1.test"

	p := newSaveEventsTestParser(outputDir, "match-1")
	p.samplingRate = 8
	p.enablePlayerEvents = true
	p.enablePlayerStates = true
	p.playerStates = []models.PlayerState{{MatchID: "match-1", Tick: 42}}

	if err := p.SaveEvents(); err != nil {
		t.Fatalf("SaveEvents returned error: %v", err)
	}

	manifest := readParserManifest(t, outputDir)
	if !manifest.Success {
		t.Fatal("manifest success = false, want true")
	}
	if manifest.Version != "v1.2.3-test" || manifest.Commit != "abc123-test" || manifest.BuildDate != "2026-05-23T06:00:00Z" {
		t.Fatalf("manifest build identity mismatch: %#v", manifest)
	}
	if manifest.SchemaVersion != "bronze_parser_v1.test" {
		t.Fatalf("schema_version = %q, want bronze_parser_v1.test", manifest.SchemaVersion)
	}
	if manifest.MatchID != "match-1" {
		t.Fatalf("match_id = %q, want match-1", manifest.MatchID)
	}
	if manifest.OutputFormat != "json" {
		t.Fatalf("output_format = %q, want json", manifest.OutputFormat)
	}
	if !manifest.FeatureFlags.EnablePlayerStates || manifest.FeatureFlags.EnableGameFlowEvents {
		t.Fatalf("unexpected feature flags: %#v", manifest.FeatureFlags)
	}
	if _, err := time.Parse(time.RFC3339Nano, manifest.StartTime); err != nil {
		t.Fatalf("start_time is not RFC3339Nano: %v", err)
	}
	if _, err := time.Parse(time.RFC3339Nano, manifest.EndTime); err != nil {
		t.Fatalf("end_time is not RFC3339Nano: %v", err)
	}

	playerFile, ok := manifestFileByPath(manifest, "player_states.json")
	if !ok {
		t.Fatalf("manifest missing player_states.json: %#v", manifest.Files)
	}
	if playerFile.RowCount != 1 {
		t.Fatalf("player_states row_count = %d, want 1", playerFile.RowCount)
	}
	expectedChecksum := sha256HexForFile(t, filepath.Join(outputDir, "player_states.json"))
	if playerFile.SHA256 != expectedChecksum {
		t.Fatalf("player_states sha256 = %q, want %q", playerFile.SHA256, expectedChecksum)
	}
	if manifest.RowCounts["player_states"] != 1 {
		t.Fatalf("row_counts[player_states] = %d, want 1", manifest.RowCounts["player_states"])
	}
	if manifest.Checksums["player_states.json"] != expectedChecksum {
		t.Fatalf("sha256_checksums[player_states.json] = %q, want %q", manifest.Checksums["player_states.json"], expectedChecksum)
	}
	if _, ok := manifest.Checksums[parserManifestFilename]; ok {
		t.Fatal("manifest must not checksum itself")
	}
}

func TestSaveEvents_WritesParserNativeParquetManifestForV1Contract(t *testing.T) {
	outputDir := t.TempDir()
	p := newIntegrationParser(outputDir, "match-1")
	p.jsonWriter = nil
	p.parquetWriter = writers.NewParquetWriter(outputDir, writers.CompressionSnappy)
	p.enablePlayerStates = false
	p.enableTeamStates = false

	if err := p.SaveEvents(); err != nil {
		t.Fatalf("SaveEvents returned error: %v", err)
	}

	manifest := readParserManifest(t, outputDir)
	if manifest.SchemaVersion != "bronze_parser_v1.1" {
		t.Fatalf("schema_version = %q, want bronze_parser_v1.1", manifest.SchemaVersion)
	}
	if manifest.OutputFormat != "parquet" {
		t.Fatalf("output_format = %q, want parquet", manifest.OutputFormat)
	}

	requiredParquetFiles := requiredParquetOutputFilesForParser(p)
	for _, stream := range parserContractRequiredOutputStreams {
		if !stringSliceContains(manifest.RequiredOutputs, stream) {
			t.Fatalf("manifest required_outputs missing %q: %#v", stream, manifest.RequiredOutputs)
		}
		if !stringSliceContains(requiredParquetFiles, stream+".parquet") {
			t.Fatalf("required parser-native Parquet contract files missing %q", stream+".parquet")
		}
	}
	if stringSliceContains(requiredParquetFiles, "match_metadata.parquet") {
		t.Fatal("match_metadata.parquet must remain optional parser-observed metadata")
	}
	for _, entry := range manifest.Files {
		if entry.Format != "parquet" {
			continue
		}
		if _, err := os.Stat(filepath.Join(outputDir, entry.Path)); err != nil {
			t.Fatalf("manifest Parquet output %q was not written: %v", entry.Path, err)
		}
		if entry.Required && !stringSliceContains(requiredParquetFiles, entry.Path) {
			t.Fatalf("manifest required Parquet output %q is outside v1 contract files %#v", entry.Path, requiredParquetFiles)
		}
	}
	if stringSliceContains(manifest.RequiredOutputs, "game_flow_events") {
		t.Fatalf("game_flow_events unexpectedly required by default: %#v", manifest.RequiredOutputs)
	}
	if _, err := os.Stat(filepath.Join(outputDir, "round_events.json")); !os.IsNotExist(err) {
		t.Fatalf("parquet-only production output must not require JSON compatibility output, stat err: %v", err)
	}
}

func TestSaveEvents_ManifestRequiresGameFlowOnlyWhenEnabled(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		outputDir := t.TempDir()
		p := newSaveEventsTestParser(outputDir, "match-1")

		if err := p.SaveEvents(); err != nil {
			t.Fatalf("SaveEvents returned error: %v", err)
		}

		manifest := readParserManifest(t, outputDir)
		if stringSliceContains(manifest.RequiredOutputs, "game_flow_events") {
			t.Fatalf("game_flow_events unexpectedly required: %#v", manifest.RequiredOutputs)
		}
		if _, ok := manifestFileByPath(manifest, "game_flow_events.json"); ok {
			t.Fatal("game_flow_events.json should not be emitted when game-flow output is disabled")
		}
	})

	t.Run("enabled", func(t *testing.T) {
		outputDir := t.TempDir()
		p := newSaveEventsTestParser(outputDir, "match-1")
		rc := roundclock.New()
		p.enableGameFlowEvents = true
		p.gameFlowHandler = bronze_handlers.NewGameFlowEventHandlerBronze("match-1", rc)
		p.freezeTimeChangedHandler = bronze_handlers.NewFreezeTimeChangedHandlerBronze("match-1", rc)

		if err := p.SaveEvents(); err != nil {
			t.Fatalf("SaveEvents returned error: %v", err)
		}

		manifest := readParserManifest(t, outputDir)
		if !stringSliceContains(manifest.RequiredOutputs, "game_flow_events") {
			t.Fatalf("game_flow_events missing from required outputs when enabled: %#v", manifest.RequiredOutputs)
		}
		gameFlowFile, ok := manifestFileByPath(manifest, "game_flow_events.json")
		if !ok {
			t.Fatal("manifest missing emitted game_flow_events.json")
		}
		if !gameFlowFile.Required {
			t.Fatal("game_flow_events.json manifest entry should be required when enabled")
		}
	})
}

func TestBuildParserManifestRequiredOutputsDoNotDependOnEmittedFiles(t *testing.T) {
	startTime := time.Unix(10, 0).UTC()
	endTime := time.Unix(20, 0).UTC()
	p := &BronzeParser{
		manifestFiles: []parserManifestFile{
			{
				Stream:   "bomb_events",
				Path:     "bomb_events.json",
				Format:   "json",
				RowCount: 1,
				SHA256:   "abc123",
				Required: true,
			},
			{
				Stream:   "match_metadata",
				Path:     "match_metadata.json",
				Format:   "json",
				RowCount: 1,
				SHA256:   "def456",
				Required: false,
			},
		},
	}

	manifest := p.buildParserManifest(startTime, endTime)
	for _, stream := range parserContractRequiredOutputStreams {
		if !stringSliceContains(manifest.RequiredOutputs, stream) {
			t.Fatalf("%s missing from required_outputs when not emitted: %#v", stream, manifest.RequiredOutputs)
		}
	}
	if stringSliceContains(manifest.RequiredOutputs, "game_flow_events") {
		t.Fatalf("game_flow_events unexpectedly required by default: %#v", manifest.RequiredOutputs)
	}
	if stringSliceContains(manifest.RequiredOutputs, "match_metadata") {
		t.Fatalf("match_metadata must remain optional: %#v", manifest.RequiredOutputs)
	}
	if _, ok := manifestFileByPath(manifest, "match_metadata.json"); !ok {
		t.Fatal("emitted optional match_metadata file should remain in manifest files")
	}

	p.enableGameFlowEvents = true
	manifest = p.buildParserManifest(startTime, endTime)
	if !stringSliceContains(manifest.RequiredOutputs, "game_flow_events") {
		t.Fatalf("game_flow_events missing from required_outputs when enabled: %#v", manifest.RequiredOutputs)
	}
}

func TestParserManifestRequiredOutputsFollowProductionContract(t *testing.T) {
	p := &BronzeParser{}
	for _, stream := range []string{
		"bomb_events",
		"damage_events",
		"kill_events",
		"flash_events",
		"round_events",
		"economy_events",
		"freeze_time_changed_events",
		"grenade_events",
		"weapon_fire_events",
		"event_index",
		"player_event_states",
		"player_states",
		"team_event_states",
		"team_states",
	} {
		if !p.isRequiredOutputStream(stream) {
			t.Fatalf("%s should be a required production-contract output", stream)
		}
	}

	if p.isRequiredOutputStream("game_flow_events") {
		t.Fatal("game_flow_events must not be required when game-flow output is disabled")
	}
	p.enableGameFlowEvents = true
	if !p.isRequiredOutputStream("game_flow_events") {
		t.Fatal("game_flow_events should be required when game-flow output is enabled")
	}
	if p.isRequiredOutputStream("match_metadata") {
		t.Fatal("match_metadata must remain optional parser-observed metadata")
	}
}

func TestWriteParquetByType_SupportedEmptySlices(t *testing.T) {
	t.Parallel()

	p := newTestParser(t.TempDir(), false, true)
	target := filepath.Join(t.TempDir(), "events.parquet")
	file, err := os.Create(target)
	if err != nil {
		t.Fatalf("create file: %v", err)
	}

	tests := []struct {
		name string
		data interface{}
	}{
		{name: "bomb", data: []models.BombEventBronze{}},
		{name: "damage", data: []models.DamageEventBronze{}},
		{name: "kill", data: []models.KillEventBronze{}},
		{name: "flash", data: []models.FlashEventBronze{}},
		{name: "round", data: []models.RoundEventBronze{}},
		{name: "economy", data: []models.EconomyEventBronze{}},
		{name: "game_flow", data: []models.GameFlowEventBronze{}},
		{name: "grenade", data: []models.GrenadeEventBronze{}},
		{name: "weapon_fire", data: []models.WeaponFireEventBronze{}},
		{name: "player_state", data: []models.PlayerState{}},
		{name: "team_state", data: []models.TeamState{}},
		{name: "freeze_time_changed", data: []models.FreezeTimeChangedBronze{}},
	}

	for _, tt := range tests {
		if err := p.writeParquetByType(file, tt.data); err != nil {
			t.Fatalf("%s: writeParquetByType returned error: %v", tt.name, err)
		}
		file, err = os.Create(target)
		if err != nil {
			t.Fatalf("%s: recreate file: %v", tt.name, err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close file: %v", err)
	}
}

func TestGetSliceLength_KnownAndUnknownTypes(t *testing.T) {
	t.Parallel()

	if got := getSliceLength(nil); got != 0 {
		t.Fatalf("nil slice length = %d, want 0", got)
	}

	tests := []struct {
		name string
		data interface{}
		want int
	}{
		{name: "bomb", data: []models.BombEventBronze{{}, {}}, want: 2},
		{name: "damage", data: []models.DamageEventBronze{{}}, want: 1},
		{name: "kill", data: []models.KillEventBronze{{}, {}, {}}, want: 3},
		{name: "flash", data: []models.FlashEventBronze{}, want: 0},
		{name: "round", data: []models.RoundEventBronze{{}}, want: 1},
		{name: "economy", data: []models.EconomyEventBronze{{}, {}}, want: 2},
		{name: "game_flow", data: []models.GameFlowEventBronze{{}}, want: 1},
		{name: "grenade", data: []models.GrenadeEventBronze{{}, {}, {}}, want: 3},
		{name: "weapon", data: []models.WeaponFireEventBronze{{}}, want: 1},
		{name: "unknown", data: struct{}{}, want: 0},
	}

	for _, tt := range tests {
		if got := getSliceLength(tt.data); got != tt.want {
			t.Fatalf("%s: getSliceLength() = %d, want %d", tt.name, got, tt.want)
		}
	}
}
