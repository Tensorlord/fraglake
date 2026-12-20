package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/reader"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

// TestDamageEventParquetRowHasEventIDFirstField is the always-on structural
// guard for the bronze upload contract: damage_events.parquet must carry an
// event_id column. The contract itself is name+type based and order-agnostic;
// keeping EventID as the FIRST field of the row struct is project convention.
// It runs without any demo fixture so it cannot silently skip.
func TestDamageEventParquetRowHasEventIDFirstField(t *testing.T) {
	t.Parallel()

	rowType := reflect.TypeOf(models.DamageEventParquetRow{})
	if rowType.NumField() == 0 {
		t.Fatal("DamageEventParquetRow must have at least one field")
	}

	first := rowType.Field(0)
	if first.Name != "EventID" {
		t.Fatalf("DamageEventParquetRow first field = %q, want EventID (project convention: event_id first; the upload contract itself is name+type based and order-agnostic)", first.Name)
	}
	if first.Type.Kind() != reflect.String {
		t.Fatalf("DamageEventParquetRow.EventID kind = %s, want string", first.Type.Kind())
	}
	// Exact-field comparison: a substring check would let name=event_id_extra
	// pass while silently changing the column name.
	parquetTag := first.Tag.Get("parquet")
	tagName, _, _ := strings.Cut(parquetTag, ",")
	if tagName != "name=event_id" {
		t.Fatalf("DamageEventParquetRow.EventID parquet tag name field = %q (full tag %q), want exactly name=event_id", tagName, parquetTag)
	}
}

// TestDamageEventParquetRowEventIDLegacyEmpty pins the legacy semantics: the
// parquet mapping does not populate EventID, so legacy parser output always
// carries an empty event_id value while the column itself exists.
func TestDamageEventParquetRowEventIDLegacyEmpty(t *testing.T) {
	t.Parallel()

	rows := models.MapDamageEventsToParquetRows([]models.DamageEventBronze{{Tick: 1, RoundNum: 1}})
	if len(rows) != 1 {
		t.Fatalf("MapDamageEventsToParquetRows returned %d rows, want 1", len(rows))
	}
	if rows[0].EventID != "" {
		t.Fatalf("EventID = %q, want empty (legacy semantics)", rows[0].EventID)
	}
}

// TestSmokeGOTVDemoDamageEventIDColumn parses a small real GOTV demo end to
// end and asserts (a) the parse completes without the demoinfocs panic that
// v5.1.2 exhibited on all GOTV demos, and (b) the written
// damage_events.parquet file schema actually contains the event_id column
// required by the bronze upload contract.
//
// The demo fixture lives outside git (see
// testdata/bronze/fixtures/README.md); the test skips cleanly when the
// integration harness is not enabled or the fixture is not hydrated, and it
// never touches the network in the default test path.
func TestSmokeGOTVDemoDamageEventIDColumn(t *testing.T) {
	if os.Getenv(runIntegrationEnv) != "1" {
		t.Skipf("set %s=1 to run the GOTV demo smoke test", runIntegrationEnv)
	}

	manifest := mustLoadFixtureManifest(t)
	fixture, ok := smokeFixtureForScenario(manifest, "mr12")
	if !ok {
		t.Fatal("fixture manifest must contain a fixture covering the mr12 scenario")
	}

	fixtureRoot := os.Getenv(fixtureDirEnv)
	if fixtureRoot == "" {
		fixtureRoot = filepath.Join("testdata", "bronze", "fixtures")
	}
	demoPath := filepath.Join(fixtureRoot, fixture.RelativePath)
	if _, err := os.Stat(demoPath); err != nil {
		t.Skipf("GOTV demo fixture %s not hydrated (%v); run scripts/hydrate_bronze_fixtures.py or set %s", demoPath, err, fixtureDirEnv)
	}

	outputDir := t.TempDir()
	parser := newIntegrationParser(outputDir, "smoke_gotv_damage_event_id")

	// demoinfocs v5.1.2 panicked inside Parse on every GOTV demo; a panic here
	// fails this test, which is the regression signal we want.
	if err := parser.Parse(demoPath); err != nil {
		t.Fatalf("Parse failed for GOTV demo %s: %v", demoPath, err)
	}
	if err := parser.SaveEvents(); err != nil {
		t.Fatalf("SaveEvents failed for GOTV demo %s: %v", demoPath, err)
	}

	// The parse must have produced a non-empty damage stream, otherwise the
	// column assertion below is meaningless.
	damageEvents := mustLoadJSONArray(t, filepath.Join(outputDir, "damage_events.json"))
	if len(damageEvents) == 0 {
		t.Fatalf("damage_events.json is empty after parsing %s; smoke test requires a non-empty damage stream", demoPath)
	}

	// The parquet FILE schema (read back from the file footer, not from the
	// Go struct) must contain the event_id column.
	columnNames := parquetFileColumnNames(t, filepath.Join(outputDir, "damage_events.parquet"))
	if !slices.Contains(columnNames, "event_id") {
		t.Fatalf("damage_events.parquet schema %v does not contain required event_id column", columnNames)
	}
}

// smokeFixtureForScenario returns the smallest fixture covering the given
// scenario so the smoke test parses the cheapest adequate demo.
func smokeFixtureForScenario(manifest fixtureManifest, scenario string) (fixtureSpec, bool) {
	var best fixtureSpec
	found := false
	for _, fixture := range manifest.Fixtures {
		if !slices.Contains(fixture.Scenarios, scenario) {
			continue
		}
		if !found || fixture.SizeBytes < best.SizeBytes {
			best = fixture
			found = true
		}
	}
	return best, found
}

func mustLoadJSONArray(t *testing.T, path string) []json.RawMessage {
	t.Helper()

	bytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}
	var events []json.RawMessage
	if err := json.Unmarshal(bytes, &events); err != nil {
		t.Fatalf("failed to decode %s as a JSON array: %v", path, err)
	}
	return events
}

// parquetFileColumnNames reads the parquet file footer and returns the schema
// element names declared by the file itself.
func parquetFileColumnNames(t *testing.T, path string) []string {
	t.Helper()

	fileReader, err := local.NewLocalFileReader(path)
	if err != nil {
		t.Fatalf("failed to open parquet file %s: %v", path, err)
	}
	defer fileReader.Close()

	// Passing a nil row type makes the reader build its schema handler from
	// the file footer, so the assertion below reflects the bytes on disk.
	parquetReader, err := reader.NewParquetReader(fileReader, nil, 1)
	if err != nil {
		t.Fatalf("failed to read parquet footer from %s: %v", path, err)
	}
	defer parquetReader.ReadStop()

	names := make([]string, 0, len(parquetReader.SchemaHandler.SchemaElements))
	for _, element := range parquetReader.SchemaHandler.SchemaElements {
		names = append(names, element.Name)
	}
	return names
}
