package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/bronze_handlers"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/Tensorlord/fraglake/parser/internal/writers"
)

const (
	fixtureManifestPath = "testdata/bronze/fixture_manifest.json"
	fixtureDirEnv       = "CS2_DEMO_FIXTURE_DIR"
	runIntegrationEnv   = "CS2_RUN_INTEGRATION"
	samplingRateEnv     = "CS2_INTEGRATION_SAMPLING_RATE"
)

var requiredScenarios = []string{
	"mr12",
	"overtime_sideswitch",
	"heavy_grenade",
	"bomb_abort_retry",
	"truncated_eof",
}

var fixtureSHA256Pattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

type fixtureManifest struct {
	ManifestVersion   string               `json:"manifest_version"`
	FixtureRootPolicy fixtureRootPolicy    `json:"fixture_root_policy"`
	QualityCriteria   fixtureQualityPolicy `json:"quality_criteria"`
	Fixtures          []fixtureSpec        `json:"fixtures"`
}

type fixtureRootPolicy struct {
	RepoFixtureRoot  string `json:"repo_fixture_root"`
	StorageStrategy  string `json:"storage_strategy"`
	SourceOfTruthURI string `json:"source_of_truth_uri"`
}

type fixtureQualityPolicy struct {
	Readable                 bool `json:"readable"`
	DeterministicInvariants  bool `json:"deterministic_invariants"`
	RepresentativeMR12       bool `json:"representative_mr12"`
	RepresentativeOvertime   bool `json:"representative_overtime"`
	RepresentativeGrenades   bool `json:"representative_grenades"`
	RepresentativeBombStates bool `json:"representative_bomb_states"`
	AllowsTruncatedFixture   bool `json:"allows_truncated_fixture"`
}

type fixtureSpec struct {
	ID              string                 `json:"id"`
	RelativePath    string                 `json:"relative_path"`
	Scenarios       []string               `json:"scenarios"`
	SourceOwner     string                 `json:"source_owner"`
	SourceURI       string                 `json:"source_uri"`
	StorageObject   string                 `json:"storage_object"`
	SHA256          string                 `json:"sha256"`
	SizeBytes       int64                  `json:"size_bytes"`
	Provenance      map[string]interface{} `json:"provenance"`
	SmokeAssertions fixtureSmokeAssertions `json:"smoke_assertions"`
}

type fixtureSmokeAssertions struct {
	MinRoundEvents                int      `json:"min_round_events"`
	RequireSideSwitch             bool     `json:"require_side_switch"`
	RequireBombAbortOrDefuseAbort bool     `json:"require_bomb_abort_or_defuse_abort"`
	RequireGrenadeEvents          bool     `json:"require_grenade_events"`
	AllowTruncatedOutput          bool     `json:"allow_truncated_output"`
	RequiredNonZeroStreams        []string `json:"required_non_zero_streams"`
}

func TestFixtureManifestCoverage(t *testing.T) {
	t.Parallel()

	manifest := mustLoadFixtureManifest(t)
	if manifest.ManifestVersion == "" {
		t.Fatal("fixture manifest must define manifest_version")
	}
	if manifest.FixtureRootPolicy.RepoFixtureRoot == "" {
		t.Fatal("fixture manifest must define fixture_root_policy.repo_fixture_root")
	}
	if manifest.FixtureRootPolicy.StorageStrategy == "" {
		t.Fatal("fixture manifest must define fixture_root_policy.storage_strategy")
	}
	if manifest.QualityCriteria.Readable == false || manifest.QualityCriteria.DeterministicInvariants == false {
		t.Fatal("quality_criteria must require readable and deterministic_invariants fixtures")
	}
	if len(manifest.Fixtures) == 0 {
		t.Fatal("fixture manifest must contain at least one fixture")
	}

	seenIDs := make(map[string]struct{}, len(manifest.Fixtures))
	covered := make(map[string]struct{}, len(requiredScenarios))

	for _, fixture := range manifest.Fixtures {
		if fixture.ID == "" {
			t.Fatal("fixture id must not be empty")
		}
		if _, exists := seenIDs[fixture.ID]; exists {
			t.Fatalf("duplicate fixture id in manifest: %q", fixture.ID)
		}
		seenIDs[fixture.ID] = struct{}{}

		if fixture.RelativePath == "" {
			t.Fatalf("fixture %q has empty relative_path", fixture.ID)
		}
		if len(fixture.Scenarios) == 0 {
			t.Fatalf("fixture %q must declare at least one scenario", fixture.ID)
		}
		if fixture.SourceOwner == "" {
			t.Fatalf("fixture %q has empty source_owner", fixture.ID)
		}
		if fixture.SourceURI == "" {
			t.Fatalf("fixture %q has empty source_uri", fixture.ID)
		}
		if fixture.StorageObject == "" {
			t.Fatalf("fixture %q has empty storage_object", fixture.ID)
		}
		for _, stream := range fixture.SmokeAssertions.RequiredNonZeroStreams {
			if stream == "game_flow_events.json" {
				t.Fatalf("fixture %q must not require optional/debug stream %s", fixture.ID, stream)
			}
		}
		if !fixtureSHA256Pattern.MatchString(fixture.SHA256) {
			t.Fatalf("fixture %q must define lowercase 64-character sha256", fixture.ID)
		}
		if fixture.SizeBytes <= 0 {
			t.Fatalf("fixture %q must define positive size_bytes", fixture.ID)
		}
		if len(fixture.Provenance) == 0 {
			t.Fatalf("fixture %q must include provenance metadata", fixture.ID)
		}

		for _, scenario := range fixture.Scenarios {
			covered[scenario] = struct{}{}
		}
	}

	for _, scenario := range requiredScenarios {
		if _, ok := covered[scenario]; !ok {
			t.Fatalf("fixture corpus missing required scenario: %s", scenario)
		}
	}
}

func TestIntegrationHarnessFixtureCorpus(t *testing.T) {
	if os.Getenv(runIntegrationEnv) != "1" {
		t.Skipf("set %s=1 to run end-to-end parser integration harness", runIntegrationEnv)
	}

	manifest := mustLoadFixtureManifest(t)
	fixtureRoot := os.Getenv(fixtureDirEnv)
	if fixtureRoot == "" {
		fixtureRoot = filepath.Join("testdata", "bronze", "fixtures")
	}

	for _, fixture := range manifest.Fixtures {
		fixture := fixture
		t.Run(fixture.ID, func(t *testing.T) {
			demoPath := filepath.Join(fixtureRoot, fixture.RelativePath)
			verifyHydratedFixture(t, demoPath, fixture)

			outputDirRun1 := filepath.Join(t.TempDir(), fixture.ID, "run1")
			if err := os.MkdirAll(outputDirRun1, 0755); err != nil {
				t.Fatalf("failed to create parser output directory %s: %v", outputDirRun1, err)
			}
			parserRun1 := newIntegrationParserForFixture(outputDirRun1, "integration_"+fixture.ID, fixture)

			if err := parserRun1.Parse(demoPath); err != nil {
				t.Fatalf("Parse failed for %q: %v", fixture.ID, err)
			}
			if err := parserRun1.SaveEvents(); err != nil {
				t.Fatalf("SaveEvents failed for %q: %v", fixture.ID, err)
			}

			requiredFiles := requiredOutputFilesForParser(parserRun1)
			requiredParquetFiles := requiredParquetOutputFilesForParser(parserRun1)
			assertParserNativeParquetContractEvidence(t, outputDirRun1, parserRun1, requiredParquetFiles)
			run1Files := mustLoadRequiredOutputFiles(t, outputDirRun1, requiredFiles)
			assertMatchIDAndRoundInvariants(t, parserRun1.matchID, run1Files)
			assertExpectedNonZeroEventCounts(t, fixture.Scenarios, fixture.SmokeAssertions, run1Files)
			assertScenarioExpectations(t, fixture.Scenarios, fixture.SmokeAssertions, run1Files)
			assertSamplingBehavior(t, parserRun1.samplingRate, run1Files)

			// First parser run acts as a golden snapshot for repeat-run determinism.
			goldenSnapshot := fixtureInvariantSnapshot(requiredFiles, run1Files)
			parserRun1 = nil
			run1Files = nil
			runtime.GC()

			outputDirRun2 := filepath.Join(t.TempDir(), fixture.ID, "run2")
			if err := os.MkdirAll(outputDirRun2, 0755); err != nil {
				t.Fatalf("failed to create second parser output directory %s: %v", outputDirRun2, err)
			}
			parserRun2 := newIntegrationParserForFixture(outputDirRun2, "integration_"+fixture.ID, fixture)
			if err := parserRun2.Parse(demoPath); err != nil {
				t.Fatalf("second Parse failed for %q: %v", fixture.ID, err)
			}
			if err := parserRun2.SaveEvents(); err != nil {
				t.Fatalf("second SaveEvents failed for %q: %v", fixture.ID, err)
			}

			assertParserNativeParquetContractEvidence(t, outputDirRun2, parserRun2, requiredParquetFiles)
			run2Files := mustLoadRequiredOutputFiles(t, outputDirRun2, requiredFiles)
			assertDeterministicSnapshotEquivalence(t, goldenSnapshot, fixtureInvariantSnapshot(requiredFiles, run2Files))
		})
	}
}

func newIntegrationParserForFixture(outputDir, matchID string, fixture fixtureSpec) *BronzeParser {
	parser := newIntegrationParser(outputDir, matchID)
	if requiresSideSwitchValidation(fixture.Scenarios, fixture.SmokeAssertions) {
		parser.enableGameFlowEvents = true
	}
	return parser
}

func TestAssertScenarioExpectationsUsesFixtureMinRoundEventsForMR12(t *testing.T) {
	t.Parallel()

	files := map[string]interface{}{
		"round_events.json": jsonObjectArray(22),
	}

	assertScenarioExpectations(t, []string{"mr12"}, fixtureSmokeAssertions{
		MinRoundEvents: 22,
	}, files)
}

func newIntegrationParser(outputDir, matchID string) *BronzeParser {
	roundClock := roundclock.New()
	bombClock := bombclock.New()

	return &BronzeParser{
		matchID:                  matchID,
		outputDir:                outputDir,
		prettyPrint:              false,
		verbose:                  false,
		parquetWriter:            writers.NewParquetWriter(outputDir, writers.CompressionSnappy),
		jsonWriter:               writers.NewJSONWriter(outputDir, false, false),
		roundClock:               roundClock,
		bombClock:                bombClock,
		samplingRate:             integrationSamplingRate(),
		enableWeaponFires:        true,
		enablePlayerEvents:       true,
		enableEconomyEvents:      true,
		enableHighVolumeEvents:   false,
		enableGameFlowEvents:     false,
		enablePlayerStates:       true,
		enableTeamStates:         true,
		lastSampledTick:          -1,
		playerStates:             make([]models.PlayerState, 0, 10000),
		teamStates:               make([]models.TeamState, 0, 1000),
		bombHandler:              bronze_handlers.NewBombEventHandlerBronze(matchID, roundClock, bombClock),
		damageHandler:            bronze_handlers.NewDamageEventHandlerBronze(matchID, roundClock, bombClock),
		killHandler:              bronze_handlers.NewKillEventHandlerBronze(matchID, roundClock, bombClock),
		flashHandler:             bronze_handlers.NewFlashEventHandlerBronze(matchID, roundClock, bombClock),
		roundHandler:             bronze_handlers.NewRoundEventHandlerBronze(matchID),
		economyHandler:           bronze_handlers.NewEconomyEventHandlerBronze(matchID, roundClock),
		gameFlowHandler:          bronze_handlers.NewGameFlowEventHandlerBronze(matchID, roundClock),
		grenadeHandler:           bronze_handlers.NewGrenadeEventHandlerBronze(matchID, roundClock, bombClock),
		weaponFireHandler:        bronze_handlers.NewWeaponFireEventHandlerBronze(matchID, roundClock, bombClock),
		freezeTimeChangedHandler: bronze_handlers.NewFreezeTimeChangedHandlerBronze(matchID, roundClock),
	}
}

func integrationSamplingRate() int {
	raw := strings.TrimSpace(os.Getenv(samplingRateEnv))
	if raw == "" {
		return 64
	}

	rate, err := strconv.Atoi(raw)
	if err != nil || rate <= 0 {
		return 64
	}
	return rate
}

func requiresSideSwitchValidation(scenarios []string, assertions fixtureSmokeAssertions) bool {
	return slices.Contains(scenarios, "overtime_sideswitch") || assertions.RequireSideSwitch
}

func mustLoadFixtureManifest(t *testing.T) fixtureManifest {
	t.Helper()

	bytes, err := os.ReadFile(fixtureManifestPath)
	if err != nil {
		t.Fatalf("failed to read fixture manifest %s: %v", fixtureManifestPath, err)
	}

	var manifest fixtureManifest
	if err := json.Unmarshal(bytes, &manifest); err != nil {
		t.Fatalf("failed to decode fixture manifest %s: %v", fixtureManifestPath, err)
	}

	return manifest
}

func verifyHydratedFixture(t *testing.T, path string, fixture fixtureSpec) {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("fixture file missing for %q: %s (set %s to fixture directory): %v", fixture.ID, path, fixtureDirEnv, err)
	}
	if info.Size() != fixture.SizeBytes {
		t.Fatalf("fixture %q size mismatch at %s: got %d bytes, want %d", fixture.ID, path, info.Size(), fixture.SizeBytes)
	}

	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("failed to open fixture %q at %s: %v", fixture.ID, path, err)
	}
	defer file.Close()

	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		t.Fatalf("failed to hash fixture %q at %s: %v", fixture.ID, path, err)
	}
	actual := hex.EncodeToString(hash.Sum(nil))
	if actual != fixture.SHA256 {
		t.Fatalf("fixture %q sha256 mismatch at %s: got %s, want %s", fixture.ID, path, actual, fixture.SHA256)
	}
}

func requiredOutputFilesForParser(p *BronzeParser) []string {
	requiredFiles := []string{
		"bomb_events.json",
		"damage_events.json",
		"kill_events.json",
		"flash_events.json",
		"round_events.json",
		"economy_events.json",
		"grenade_events.json",
		"weapon_fire_events.json",
		"match_metadata.json",
	}

	if p.enablePlayerStates {
		requiredFiles = append(requiredFiles, "player_states.json")
	}
	if p.enableTeamStates {
		requiredFiles = append(requiredFiles, "team_states.json")
	}
	if p.enableGameFlowEvents {
		requiredFiles = append(requiredFiles, "game_flow_events.json")
		requiredFiles = append(requiredFiles, "freeze_time_changed_events.json")
	}

	return requiredFiles
}

func requiredParquetOutputFilesForParser(p *BronzeParser) []string {
	requiredStreams := p.contractRequiredOutputStreams()
	parquetFiles := make([]string, 0, len(requiredStreams))
	for _, stream := range requiredStreams {
		parquetFiles = append(parquetFiles, stream+".parquet")
	}
	return parquetFiles
}

func assertParserNativeParquetContractEvidence(t *testing.T, outputDir string, p *BronzeParser, requiredParquetFiles []string) {
	t.Helper()

	manifest := readParserManifest(t, outputDir)
	if manifest.SchemaVersion != "bronze_parser_v1.1" {
		t.Fatalf("manifest schema_version = %q, want bronze_parser_v1.1", manifest.SchemaVersion)
	}
	if manifest.OutputFormat != "both" && manifest.OutputFormat != "parquet" {
		t.Fatalf("manifest output_format = %q, want parser-native parquet evidence", manifest.OutputFormat)
	}
	for _, stream := range p.contractRequiredOutputStreams() {
		if !stringSliceContains(manifest.RequiredOutputs, stream) {
			t.Fatalf("manifest required_outputs missing v1 contract stream %q: %#v", stream, manifest.RequiredOutputs)
		}
	}
	if !p.enableGameFlowEvents && stringSliceContains(manifest.RequiredOutputs, "game_flow_events") {
		t.Fatalf("game_flow_events must not be required unless optional game-flow output is enabled: %#v", manifest.RequiredOutputs)
	}

	for _, file := range requiredParquetFiles {
		path := filepath.Join(outputDir, file)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("required parser-native Parquet output missing: %s (%v)", path, err)
		}

		entry, ok := manifestFileByPath(manifest, file)
		if !ok {
			t.Fatalf("manifest missing parser-native Parquet file evidence for %s", file)
		}
		if entry.Format != "parquet" {
			t.Fatalf("manifest file %s format = %q, want parquet", file, entry.Format)
		}
		stream := strings.TrimSuffix(file, ".parquet")
		if entry.Stream != stream {
			t.Fatalf("manifest file %s stream = %q, want %q", file, entry.Stream, stream)
		}
		if entry.SHA256 != sha256HexForFile(t, path) {
			t.Fatalf("manifest file %s sha256 does not match output file", file)
		}
		if entry.Required != p.isRequiredOutputStream(stream) {
			t.Fatalf("manifest file %s required = %t, want %t", file, entry.Required, p.isRequiredOutputStream(stream))
		}
		if info.Size() == 0 && entry.RowCount != 0 {
			t.Fatalf("manifest file %s row_count = %d for empty parquet file", file, entry.RowCount)
		}
	}
}

func TestRequiredOutputFilesForParser_GameFlowIsOptionalDebugOutput(t *testing.T) {
	t.Parallel()

	productionFiles := requiredOutputFilesForParser(&BronzeParser{})
	if slices.Contains(productionFiles, "game_flow_events.json") {
		t.Fatal("game_flow_events.json must not be required by production parser output defaults")
	}
	productionParquetFiles := requiredParquetOutputFilesForParser(&BronzeParser{})
	if !slices.Contains(productionParquetFiles, "event_index.parquet") {
		t.Fatal("event_index.parquet must be required by the parser-native v1 production contract")
	}
	if !slices.Contains(productionParquetFiles, "player_event_states.parquet") {
		t.Fatal("player_event_states.parquet must be required by the parser-native v1 production contract")
	}
	if !slices.Contains(productionParquetFiles, "team_event_states.parquet") {
		t.Fatal("team_event_states.parquet must be required by the parser-native v1 production contract")
	}
	if slices.Contains(productionParquetFiles, "match_metadata.parquet") {
		t.Fatal("match_metadata.parquet must remain optional parser-observed metadata")
	}
	if slices.Contains(productionParquetFiles, "game_flow_events.parquet") {
		t.Fatal("game_flow_events.parquet must not be required by production parser output defaults")
	}

	debugFiles := requiredOutputFilesForParser(&BronzeParser{enableGameFlowEvents: true})
	if !slices.Contains(debugFiles, "game_flow_events.json") {
		t.Fatal("game_flow_events.json should be required only when debug game-flow output is enabled")
	}
	debugParquetFiles := requiredParquetOutputFilesForParser(&BronzeParser{enableGameFlowEvents: true})
	if !slices.Contains(debugParquetFiles, "game_flow_events.parquet") {
		t.Fatal("game_flow_events.parquet should be required only when debug game-flow output is enabled")
	}
}

func TestIntegrationParserForSideSwitchFixtureEnablesGameFlowOutput(t *testing.T) {
	t.Parallel()

	baseParser := newIntegrationParser(t.TempDir(), "integration_base")
	if baseParser.enableGameFlowEvents {
		t.Fatal("integration parser default must keep game_flow_events disabled")
	}
	if slices.Contains(requiredOutputFilesForParser(baseParser), "game_flow_events.json") {
		t.Fatal("integration parser default must not require game_flow_events.json")
	}

	fixture := fixtureSpec{
		ID:        "overtime_sideswitch",
		Scenarios: []string{"overtime_sideswitch"},
		SmokeAssertions: fixtureSmokeAssertions{
			RequireSideSwitch: true,
		},
	}
	parser := newIntegrationParserForFixture(t.TempDir(), "integration_overtime_sideswitch", fixture)
	if !parser.enableGameFlowEvents {
		t.Fatal("side-switch fixtures must enable optional game_flow_events output for validation")
	}
	if !slices.Contains(requiredOutputFilesForParser(parser), "game_flow_events.json") {
		t.Fatal("side-switch fixtures must require game_flow_events.json for the fixture run")
	}
}

func TestSideSwitchExpectationFailsWithoutGameFlowEvents(t *testing.T) {
	t.Parallel()

	err := sideSwitchExpectationError(
		[]string{"overtime_sideswitch"},
		fixtureSmokeAssertions{},
		map[string]interface{}{},
	)
	if err == nil {
		t.Fatal("side-switch scenario must not pass when game_flow_events.json is unavailable")
	}

	err = sideSwitchExpectationError(
		nil,
		fixtureSmokeAssertions{RequireSideSwitch: true},
		map[string]interface{}{},
	)
	if err == nil {
		t.Fatal("require_side_switch assertion must not pass when game_flow_events.json is unavailable")
	}

	err = sideSwitchExpectationError(
		[]string{"overtime_sideswitch"},
		fixtureSmokeAssertions{},
		map[string]interface{}{
			"game_flow_events.json": []interface{}{
				map[string]interface{}{"event_type": "side_switch"},
			},
		},
	)
	if err != nil {
		t.Fatalf("side-switch event should satisfy expectation: %v", err)
	}
}

func mustLoadRequiredOutputFiles(t *testing.T, outputDir string, requiredFiles []string) map[string]interface{} {
	t.Helper()

	decoded := make(map[string]interface{}, len(requiredFiles))

	for _, file := range requiredFiles {
		path := filepath.Join(outputDir, file)
		bytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("required output missing: %s (%v)", path, err)
		}

		var value interface{}
		if err := json.Unmarshal(bytes, &value); err != nil {
			t.Fatalf("failed to parse %s as JSON: %v", path, err)
		}
		decoded[file] = value
	}

	return decoded
}

func assertMatchIDAndRoundInvariants(t *testing.T, expectedMatchID string, files map[string]interface{}) {
	t.Helper()

	roundEvents := mustJSONArray(t, files["round_events.json"], "round_events.json")
	rounds := make(map[int]struct{}, len(roundEvents))
	for _, event := range roundEvents {
		assertMatchID(t, expectedMatchID, event, "round_events.json")
		roundNum := mustIntField(t, event, "round_num", "round_events.json")
		if roundNum <= 0 {
			t.Fatalf("round_events.json contains non-positive round_num: %d", roundNum)
		}
		rounds[roundNum] = struct{}{}
	}

	for _, file := range []string{
		"bomb_events.json",
		"damage_events.json",
		"kill_events.json",
		"flash_events.json",
		"economy_events.json",
		"grenade_events.json",
		"weapon_fire_events.json",
		"freeze_time_changed_events.json",
	} {
		value, exists := files[file]
		if !exists {
			continue
		}
		events := mustJSONArray(t, value, file)
		for _, event := range events {
			assertMatchID(t, expectedMatchID, event, file)
			roundNum := mustIntField(t, event, "round_num", file)
			if roundNum <= 0 {
				t.Fatalf("%s contains non-positive round_num: %d", file, roundNum)
			}
			if len(rounds) > 0 {
				if _, ok := rounds[roundNum]; !ok {
					t.Fatalf("%s references round_num %d not present in round_events.json", file, roundNum)
				}
			}
		}
	}

	for _, file := range []string{"player_states.json", "team_states.json"} {
		value, exists := files[file]
		if !exists {
			continue
		}
		events := mustJSONArray(t, value, file)
		for _, event := range events {
			assertMatchID(t, expectedMatchID, event, file)
			roundNum := mustIntField(t, event, "round_num", file)
			if roundNum <= 0 {
				t.Fatalf("%s contains non-positive round_num: %d", file, roundNum)
			}
			if len(rounds) > 0 {
				if _, ok := rounds[roundNum]; !ok {
					t.Fatalf("%s references round_num %d not present in round_events.json", file, roundNum)
				}
			}
		}
	}

	metadata := mustJSONObject(t, files["match_metadata.json"], "match_metadata.json")
	assertMatchID(t, expectedMatchID, metadata, "match_metadata.json")
	if tickRate := mustFloatField(t, metadata, "tick_rate", "match_metadata.json"); tickRate <= 0 {
		t.Fatalf("match_metadata.json tick_rate must be > 0, got %.2f", tickRate)
	}
	if duration := mustIntField(t, metadata, "duration", "match_metadata.json"); duration < 0 {
		t.Fatalf("match_metadata.json duration must be >= 0, got %d", duration)
	}
}

func assertExpectedNonZeroEventCounts(t *testing.T, scenarios []string, assertions fixtureSmokeAssertions, files map[string]interface{}) {
	t.Helper()

	hasScenario := func(name string) bool {
		return slices.Contains(scenarios, name)
	}

	assertNonZero := func(file string) {
		events := mustJSONArray(t, files[file], file)
		if len(events) == 0 {
			t.Fatalf("%s expected to contain at least one event", file)
		}
	}

	assertNonZero("round_events.json")
	assertNonZero("damage_events.json")
	assertNonZero("kill_events.json")
	assertNonZero("economy_events.json")
	assertNonZero("weapon_fire_events.json")
	if _, ok := files["game_flow_events.json"]; ok {
		assertNonZero("game_flow_events.json")
	}
	if _, ok := files["freeze_time_changed_events.json"]; ok {
		assertNonZero("freeze_time_changed_events.json")
	}

	if hasScenario("heavy_grenade") {
		assertNonZero("grenade_events.json")
	}
	if hasScenario("bomb_abort_retry") {
		assertNonZero("bomb_events.json")
	}
	if assertions.RequireGrenadeEvents {
		assertNonZero("grenade_events.json")
	}
	for _, file := range assertions.RequiredNonZeroStreams {
		if _, ok := files[file]; !ok {
			t.Fatalf("smoke assertion requires missing stream %s", file)
		}
		assertNonZero(file)
	}
	if _, ok := files["player_states.json"]; ok {
		assertNonZero("player_states.json")
	}
	if _, ok := files["team_states.json"]; ok {
		assertNonZero("team_states.json")
	}
}

func assertScenarioExpectations(t *testing.T, scenarios []string, assertions fixtureSmokeAssertions, files map[string]interface{}) {
	t.Helper()

	hasScenario := func(name string) bool {
		return slices.Contains(scenarios, name)
	}

	if hasScenario("heavy_grenade") {
		grenadeEvents := mustJSONArray(t, files["grenade_events.json"], "grenade_events.json")
		if len(grenadeEvents) == 0 {
			t.Fatal("heavy_grenade fixture must emit grenade_events")
		}
	}

	if hasScenario("bomb_abort_retry") || assertions.RequireBombAbortOrDefuseAbort {
		bombEvents := mustJSONArray(t, files["bomb_events.json"], "bomb_events.json")
		found := false
		for _, event := range bombEvents {
			eventType := mustStringField(t, event, "event_type", "bomb_events.json")
			if eventType == "plant_aborted" || eventType == "defuse_aborted" {
				found = true
				break
			}
		}
		if !found {
			t.Fatal("bomb_abort_retry fixture must include plant_aborted or defuse_aborted bomb event")
		}
	}

	if err := sideSwitchExpectationError(scenarios, assertions, files); err != nil {
		t.Fatal(err)
	}

	if assertions.MinRoundEvents > 0 {
		roundEvents := mustJSONArray(t, files["round_events.json"], "round_events.json")
		if len(roundEvents) < assertions.MinRoundEvents {
			t.Fatalf("fixture expected at least %d round_events, got %d", assertions.MinRoundEvents, len(roundEvents))
		}
	}

	if hasScenario("truncated_eof") || assertions.AllowTruncatedOutput {
		roundEvents := mustJSONArray(t, files["round_events.json"], "round_events.json")
		if len(roundEvents) == 0 {
			t.Fatal("truncated_eof fixture should still produce partial round_events output")
		}
	}
}

func sideSwitchExpectationError(scenarios []string, assertions fixtureSmokeAssertions, files map[string]interface{}) error {
	if !requiresSideSwitchValidation(scenarios, assertions) {
		return nil
	}

	value, ok := files["game_flow_events.json"]
	if !ok {
		return fmt.Errorf("side-switch fixture assertion requires game_flow_events.json; enable optional game_flow_events output for this fixture run")
	}

	flowEventValues, ok := value.([]interface{})
	if !ok {
		return fmt.Errorf("game_flow_events.json expected JSON array, got %T", value)
	}

	for i, item := range flowEventValues {
		event, ok := item.(map[string]interface{})
		if !ok {
			return fmt.Errorf("game_flow_events.json[%d] expected object, got %T", i, item)
		}
		eventType, ok := event["event_type"].(string)
		if !ok {
			return fmt.Errorf("game_flow_events.json[%d] field %q expected string, got %T", i, "event_type", event["event_type"])
		}
		if eventType == "side_switch" {
			return nil
		}
	}

	return fmt.Errorf("overtime_sideswitch fixture must include side_switch game_flow event when optional game_flow_events output is enabled")
}

func assertSamplingBehavior(t *testing.T, samplingRate int, files map[string]interface{}) {
	t.Helper()

	if samplingRate <= 0 {
		t.Fatalf("samplingRate must be positive, got %d", samplingRate)
	}

	for _, file := range []string{"player_states.json", "team_states.json"} {
		value, ok := files[file]
		if !ok {
			continue
		}
		events := mustJSONArray(t, value, file)
		prevTick := -1
		for idx, event := range events {
			tick := mustIntField(t, event, "tick", file)
			if tick < 0 {
				t.Fatalf("%s[%d] has negative tick %d", file, idx, tick)
			}
			if prevTick > tick {
				t.Fatalf("%s tick order must be non-decreasing; saw %d then %d", file, prevTick, tick)
			}
			prevTick = tick
		}
	}
}

func jsonObjectArray(count int) []interface{} {
	events := make([]interface{}, count)
	for i := range events {
		events[i] = map[string]interface{}{}
	}
	return events
}

func fixtureInvariantSnapshot(requiredFiles []string, files map[string]interface{}) map[string]interface{} {
	canonicalizer := newFixtureInvariantCanonicalizer()
	snapshot := make(map[string]interface{}, len(requiredFiles))
	for _, file := range requiredFiles {
		snapshot[file] = canonicalizer.normalize(file, files[file])
	}
	return snapshot
}

func canonicalSnapshot(requiredFiles []string, files map[string]interface{}) map[string]interface{} {
	return fixtureInvariantSnapshot(requiredFiles, files)
}

type fixtureInvariantCanonicalizer struct {
	identitiesByField map[string]map[string]string
}

func newFixtureInvariantCanonicalizer() *fixtureInvariantCanonicalizer {
	return &fixtureInvariantCanonicalizer{
		identitiesByField: make(map[string]map[string]string),
	}
}

func (c *fixtureInvariantCanonicalizer) normalize(file string, value interface{}) interface{} {
	switch typed := value.(type) {
	case []interface{}:
		normalized := make([]interface{}, 0, len(typed))
		for _, item := range typed {
			normalized = append(normalized, c.normalize(file, item))
		}
		sortFixtureInvariantList(file, normalized)
		return normalized
	case map[string]interface{}:
		normalized := make(map[string]interface{}, len(typed))
		for key, item := range typed {
			if key == "weapons" || key == "grenades" {
				normalized[key] = c.sortedInventoryList(item)
				continue
			}
			if file == "match_metadata.json" && key == "players" {
				normalized[key] = sortedStringInterfaceList(item)
				continue
			}
			if file == "bomb_events.json" && key == "plant_attempt_id" {
				normalized[key] = c.canonicalIdentity("plant_attempt_id", item)
				continue
			}
			if file == "grenade_events.json" && (key == "projectile_id" || key == "entity_id") {
				normalized[key] = c.canonicalIdentity(key, item)
				continue
			}
			if key == "bomb_time_remaining" || key == "bomb_time_since_plant" {
				normalized[key] = normalizeVolatileValue(item, "<"+key+">")
				continue
			}
			if file == "match_metadata.json" && key == "date" {
				normalized[key] = normalizeVolatileValue(item, "<metadata_date>")
				continue
			}
			normalized[key] = c.normalize(file, item)
		}
		return normalized
	default:
		return value
	}
}

func (c *fixtureInvariantCanonicalizer) canonicalIdentity(field string, value interface{}) interface{} {
	identity := canonicalIdentityKey(value)
	if identity == "" {
		return value
	}
	identities, ok := c.identitiesByField[field]
	if !ok {
		identities = make(map[string]string)
		c.identitiesByField[field] = identities
	}
	if canonical, ok := identities[identity]; ok {
		return canonical
	}
	canonical := fmt.Sprintf("<%s_%d>", field, len(identities)+1)
	identities[identity] = canonical
	return canonical
}

func canonicalIdentityKey(value interface{}) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		if typed == "" {
			return ""
		}
		return "string:" + typed
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64)
	case int:
		return strconv.Itoa(typed)
	default:
		return fmt.Sprintf("%T:%v", value, value)
	}
}

func (c *fixtureInvariantCanonicalizer) sortedInventoryList(value interface{}) interface{} {
	list, ok := value.([]interface{})
	if !ok {
		return value
	}
	normalized := make([]interface{}, 0, len(list))
	for _, item := range list {
		normalized = append(normalized, c.normalize("", item))
	}
	slices.SortFunc(normalized, func(left, right interface{}) int {
		return strings.Compare(fixtureSortKey(left, []string{"name", "type", "ammo_in_clip", "ammo_reserve", "count"}), fixtureSortKey(right, []string{"name", "type", "ammo_in_clip", "ammo_reserve", "count"}))
	})
	return normalized
}

func sortFixtureInvariantList(file string, values []interface{}) {
	var keys []string
	switch file {
	case "player_states.json":
		keys = []string{"tick", "steam_id_64"}
	case "team_states.json":
		keys = []string{"tick", "team"}
	case "event_index.json":
		keys = []string{"event_id"}
	case "player_event_states.json":
		keys = []string{"event_id", "steam_id_64"}
	case "team_event_states.json":
		keys = []string{"event_id", "team"}
	default:
		return
	}

	slices.SortFunc(values, func(left, right interface{}) int {
		return strings.Compare(fixtureSortKey(left, keys), fixtureSortKey(right, keys))
	})
}

func fixtureSortKey(value interface{}, keys []string) string {
	obj, ok := value.(map[string]interface{})
	if !ok {
		return fmt.Sprintf("%#v", value)
	}
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%v", obj[key]))
	}
	return strings.Join(parts, "\x00")
}

func sortedStringInterfaceList(value interface{}) interface{} {
	list, ok := value.([]interface{})
	if !ok {
		return value
	}
	stringsList := make([]string, 0, len(list))
	for _, item := range list {
		value, ok := item.(string)
		if !ok {
			return list
		}
		stringsList = append(stringsList, value)
	}
	slices.Sort(stringsList)
	normalized := make([]interface{}, 0, len(stringsList))
	for _, item := range stringsList {
		normalized = append(normalized, item)
	}
	return normalized
}

func normalizeVolatileValue(value interface{}, placeholder string) interface{} {
	return placeholder
}

func assertDeterministicSnapshotEquivalence(t *testing.T, golden, candidate map[string]interface{}) {
	t.Helper()

	if !reflect.DeepEqual(golden, candidate) {
		t.Fatalf("determinism violation: repeat parser run output diverged from golden snapshot: %s", firstSnapshotDifference(golden, candidate))
	}
}

func TestCanonicalSnapshotNormalizesVolatilePlantAttemptIDs(t *testing.T) {
	t.Parallel()

	requiredFiles := []string{"bomb_events.json"}
	golden := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"bomb_events.json": []interface{}{
			map[string]interface{}{
				"event_type":       "plant_start",
				"plant_attempt_id": "run1-plant-attempt-a",
				"tick":             float64(100),
			},
			map[string]interface{}{
				"event_type":       "plant",
				"plant_attempt_id": "run1-plant-attempt-a",
				"tick":             float64(128),
			},
			map[string]interface{}{
				"event_type":       "plant_start",
				"plant_attempt_id": "run1-plant-attempt-b",
				"tick":             float64(400),
			},
		},
	})
	candidate := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"bomb_events.json": []interface{}{
			map[string]interface{}{
				"event_type":       "plant_start",
				"plant_attempt_id": "run2-plant-attempt-x",
				"tick":             float64(100),
			},
			map[string]interface{}{
				"event_type":       "plant",
				"plant_attempt_id": "run2-plant-attempt-x",
				"tick":             float64(128),
			},
			map[string]interface{}{
				"event_type":       "plant_start",
				"plant_attempt_id": "run2-plant-attempt-y",
				"tick":             float64(400),
			},
		},
	})

	assertDeterministicSnapshotEquivalence(t, golden, candidate)
}

func TestCanonicalSnapshotNormalizesVolatileProjectileIDs(t *testing.T) {
	t.Parallel()

	requiredFiles := []string{"grenade_events.json"}
	golden := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"grenade_events.json": []interface{}{
			map[string]interface{}{
				"event_type":    "throw",
				"projectile_id": float64(5606128175443129000),
				"tick":          float64(100),
			},
			map[string]interface{}{
				"event_type":    "detonate",
				"projectile_id": float64(5606128175443129000),
				"tick":          float64(128),
			},
			map[string]interface{}{
				"event_type":    "throw",
				"projectile_id": float64(5606128175443129001),
				"tick":          float64(400),
			},
		},
	})
	candidate := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"grenade_events.json": []interface{}{
			map[string]interface{}{
				"event_type":    "throw",
				"projectile_id": float64(6379324422115860000),
				"tick":          float64(100),
			},
			map[string]interface{}{
				"event_type":    "detonate",
				"projectile_id": float64(6379324422115860000),
				"tick":          float64(128),
			},
			map[string]interface{}{
				"event_type":    "throw",
				"projectile_id": float64(6379324422115860001),
				"tick":          float64(400),
			},
		},
	})

	assertDeterministicSnapshotEquivalence(t, golden, candidate)
}

func TestCanonicalSnapshotNormalizesVolatileMetadataDate(t *testing.T) {
	t.Parallel()

	requiredFiles := []string{"match_metadata.json"}
	golden := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"match_metadata.json": map[string]interface{}{
			"match_id":  "integration_mr12_baseline",
			"date":      "2026-05-23T19:48:21.8438332+02:00",
			"tick_rate": float64(64),
			"duration":  float64(1000),
		},
	})
	candidate := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"match_metadata.json": map[string]interface{}{
			"match_id":  "integration_mr12_baseline",
			"date":      "2026-05-23T19:48:34.4346651+02:00",
			"tick_rate": float64(64),
			"duration":  float64(1000),
		},
	})

	assertDeterministicSnapshotEquivalence(t, golden, candidate)
}

func TestCanonicalSnapshotPreservesSemanticBombEventDifferences(t *testing.T) {
	t.Parallel()

	requiredFiles := []string{"bomb_events.json"}
	golden := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"bomb_events.json": []interface{}{
			map[string]interface{}{
				"event_type":       "plant_start",
				"plant_attempt_id": "run1-plant-attempt-a",
				"tick":             float64(100),
			},
		},
	})
	candidate := canonicalSnapshot(requiredFiles, map[string]interface{}{
		"bomb_events.json": []interface{}{
			map[string]interface{}{
				"event_type":       "plant_aborted",
				"plant_attempt_id": "run2-plant-attempt-x",
				"tick":             float64(100),
			},
		},
	})

	if reflect.DeepEqual(golden, candidate) {
		t.Fatal("canonical snapshot must preserve semantic bomb event differences")
	}
}

func firstSnapshotDifference(golden, candidate interface{}) string {
	return firstValueDifference("$", golden, candidate)
}

func firstValueDifference(path string, golden, candidate interface{}) string {
	if reflect.DeepEqual(golden, candidate) {
		return "no differing path found"
	}

	switch goldenValue := golden.(type) {
	case map[string]interface{}:
		candidateValue, ok := candidate.(map[string]interface{})
		if !ok {
			return fmt.Sprintf("%s type mismatch: golden %T candidate %T", path, golden, candidate)
		}
		keys := make([]string, 0, len(goldenValue)+len(candidateValue))
		seen := make(map[string]struct{}, len(goldenValue)+len(candidateValue))
		for key := range goldenValue {
			keys = append(keys, key)
			seen[key] = struct{}{}
		}
		for key := range candidateValue {
			if _, ok := seen[key]; !ok {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		for _, key := range keys {
			goldenItem, goldenOK := goldenValue[key]
			candidateItem, candidateOK := candidateValue[key]
			if !goldenOK || !candidateOK {
				return fmt.Sprintf("%s.%s presence mismatch: golden=%t candidate=%t", path, key, goldenOK, candidateOK)
			}
			if !reflect.DeepEqual(goldenItem, candidateItem) {
				return firstValueDifference(path+"."+key, goldenItem, candidateItem)
			}
		}
	case []interface{}:
		candidateValue, ok := candidate.([]interface{})
		if !ok {
			return fmt.Sprintf("%s type mismatch: golden %T candidate %T", path, golden, candidate)
		}
		if len(goldenValue) != len(candidateValue) {
			return fmt.Sprintf("%s length mismatch: golden=%d candidate=%d", path, len(goldenValue), len(candidateValue))
		}
		for i := range goldenValue {
			if !reflect.DeepEqual(goldenValue[i], candidateValue[i]) {
				return firstValueDifference(fmt.Sprintf("%s[%d]", path, i), goldenValue[i], candidateValue[i])
			}
		}
	}

	return fmt.Sprintf("%s value mismatch: golden=%v candidate=%v", path, golden, candidate)
}

func mustJSONArray(t *testing.T, value interface{}, file string) []map[string]interface{} {
	t.Helper()

	list, ok := value.([]interface{})
	if !ok {
		t.Fatalf("%s expected JSON array, got %T", file, value)
	}

	result := make([]map[string]interface{}, 0, len(list))
	for i, item := range list {
		obj, ok := item.(map[string]interface{})
		if !ok {
			t.Fatalf("%s[%d] expected object, got %T", file, i, item)
		}
		result = append(result, obj)
	}
	return result
}

func mustJSONObject(t *testing.T, value interface{}, file string) map[string]interface{} {
	t.Helper()

	obj, ok := value.(map[string]interface{})
	if !ok {
		t.Fatalf("%s expected JSON object, got %T", file, value)
	}
	return obj
}

func assertMatchID(t *testing.T, expected string, event map[string]interface{}, file string) {
	t.Helper()
	actual := mustStringField(t, event, "match_id", file)
	if actual != expected {
		t.Fatalf("%s match_id mismatch: got %q want %q", file, actual, expected)
	}
}

func mustStringField(t *testing.T, obj map[string]interface{}, field, file string) string {
	t.Helper()
	value, ok := obj[field]
	if !ok {
		t.Fatalf("%s missing field %q", file, field)
	}
	str, ok := value.(string)
	if !ok {
		t.Fatalf("%s field %q expected string, got %T", file, field, value)
	}
	return str
}

func mustIntField(t *testing.T, obj map[string]interface{}, field, file string) int {
	t.Helper()
	value, ok := obj[field]
	if !ok {
		t.Fatalf("%s missing field %q", file, field)
	}

	switch v := value.(type) {
	case float64:
		return int(v)
	case string:
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("%s field %q expected int-like string, got %q: %v", file, field, v, err)
		}
		return n
	default:
		t.Fatalf("%s field %q expected numeric value, got %T", file, field, value)
		return 0
	}
}

func mustFloatField(t *testing.T, obj map[string]interface{}, field, file string) float64 {
	t.Helper()
	value, ok := obj[field]
	if !ok {
		t.Fatalf("%s missing field %q", file, field)
	}

	switch v := value.(type) {
	case float64:
		return v
	case string:
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			t.Fatalf("%s field %q expected float-like string, got %q: %v", file, field, v, err)
		}
		return n
	default:
		t.Fatalf("%s field %q expected float value, got %T", file, field, value)
		return 0
	}
}

func Example() {
	fmt.Println("export CS2_RUN_INTEGRATION=1")
	fmt.Println("export CS2_DEMO_FIXTURE_DIR=/absolute/path/to/demos")
	fmt.Println("go test ./cmd/bronze_parser -run TestIntegrationHarnessFixtureCorpus")
	// Output:
	// export CS2_RUN_INTEGRATION=1
	// export CS2_DEMO_FIXTURE_DIR=/absolute/path/to/demos
	// go test ./cmd/bronze_parser -run TestIntegrationHarnessFixtureCorpus
}
