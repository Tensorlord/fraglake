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
	"sort"
	"time"
)

const parserManifestFilename = "_parser_manifest.json"

var parserContractRequiredOutputStreams = []string{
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
}

type parserManifest struct {
	Version         string                     `json:"version"`
	Commit          string                     `json:"commit"`
	BuildDate       string                     `json:"build_date"`
	SchemaVersion   string                     `json:"schema_version"`
	MatchID         string                     `json:"match_id"`
	OutputFormat    string                     `json:"output_format"`
	FeatureFlags    parserManifestFeatureFlags `json:"feature_flags"`
	Files           []parserManifestFile       `json:"files"`
	RequiredOutputs []string                   `json:"required_outputs"`
	RowCounts       map[string]int             `json:"row_counts"`
	Checksums       map[string]string          `json:"sha256_checksums"`
	StartTime       string                     `json:"start_time"`
	EndTime         string                     `json:"end_time"`
	Success         bool                       `json:"success"`
}

type parserManifestFeatureFlags struct {
	SamplingRate           int  `json:"sampling_rate"`
	EnableWeaponFires      bool `json:"enable_weapon_fires"`
	EnablePlayerEvents     bool `json:"enable_player_events"`
	EnableEconomyEvents    bool `json:"enable_economy_events"`
	EnableHighVolumeEvents bool `json:"enable_high_volume_events"`
	EnableGameFlowEvents   bool `json:"enable_game_flow_events"`
	EnablePlayerStates     bool `json:"enable_player_states"`
	EnableTeamStates       bool `json:"enable_team_states"`
}

type parserManifestFile struct {
	Stream   string `json:"stream"`
	Path     string `json:"path"`
	Format   string `json:"format"`
	RowCount int    `json:"row_count"`
	SHA256   string `json:"sha256"`
	Required bool   `json:"required"`
}

func (p *BronzeParser) recordManifestFile(baseName, filename, format string, data interface{}) error {
	checksum, err := sha256File(filepath.Join(p.outputDir, filename))
	if err != nil {
		return fmt.Errorf("checksum %s: %w", filename, err)
	}

	p.manifestFiles = append(p.manifestFiles, parserManifestFile{
		Stream:   baseName,
		Path:     filename,
		Format:   format,
		RowCount: recordCount(data),
		SHA256:   checksum,
		Required: p.isRequiredOutputStream(baseName),
	})
	return nil
}

func (p *BronzeParser) writeParserManifest(startTime, endTime time.Time) error {
	manifest := p.buildParserManifest(startTime, endTime)
	payload, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal parser manifest: %w", err)
	}
	payload = append(payload, '\n')

	if err := os.WriteFile(filepath.Join(p.outputDir, parserManifestFilename), payload, 0644); err != nil {
		return fmt.Errorf("write parser manifest: %w", err)
	}
	return nil
}

func (p *BronzeParser) buildParserManifest(startTime, endTime time.Time) parserManifest {
	files := append([]parserManifestFile(nil), p.manifestFiles...)
	sort.Slice(files, func(i, j int) bool {
		return files[i].Path < files[j].Path
	})

	rowCounts := make(map[string]int, len(files))
	checksums := make(map[string]string, len(files))
	for _, file := range files {
		rowCounts[file.Stream] = file.RowCount
		checksums[file.Path] = file.SHA256
	}

	return parserManifest{
		Version:       version,
		Commit:        commit,
		BuildDate:     buildDate,
		SchemaVersion: schemaVersion,
		MatchID:       p.matchID,
		OutputFormat:  p.outputFormat(),
		FeatureFlags: parserManifestFeatureFlags{
			SamplingRate:           p.samplingRate,
			EnableWeaponFires:      p.enableWeaponFires,
			EnablePlayerEvents:     p.enablePlayerEvents,
			EnableEconomyEvents:    p.enableEconomyEvents,
			EnableHighVolumeEvents: p.enableHighVolumeEvents,
			EnableGameFlowEvents:   p.enableGameFlowEvents,
			EnablePlayerStates:     p.enablePlayerStates,
			EnableTeamStates:       p.enableTeamStates,
		},
		Files:           files,
		RequiredOutputs: p.contractRequiredOutputStreams(),
		RowCounts:       rowCounts,
		Checksums:       checksums,
		StartTime:       startTime.UTC().Format(time.RFC3339Nano),
		EndTime:         endTime.UTC().Format(time.RFC3339Nano),
		Success:         true,
	}
}

func (p *BronzeParser) outputFormat() string {
	switch {
	case p.jsonWriter != nil && p.parquetWriter != nil:
		return "both"
	case p.parquetWriter != nil:
		return "parquet"
	case p.jsonWriter != nil:
		return "json"
	default:
		return "none"
	}
}

func (p *BronzeParser) isRequiredOutputStream(baseName string) bool {
	for _, stream := range p.contractRequiredOutputStreams() {
		if baseName == stream {
			return true
		}
	}
	return false
}

func (p *BronzeParser) contractRequiredOutputStreams() []string {
	required := append([]string(nil), parserContractRequiredOutputStreams...)
	if p.enableGameFlowEvents {
		required = append(required, "game_flow_events")
	}
	sort.Strings(required)
	return required
}

func sha256File(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()

	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func recordCount(data interface{}) int {
	if data == nil {
		return 0
	}

	value := reflect.ValueOf(data)
	if !value.IsValid() {
		return 0
	}

	switch value.Kind() {
	case reflect.Slice, reflect.Array:
		return value.Len()
	case reflect.Ptr:
		if value.IsNil() {
			return 0
		}
		if value.Elem().Kind() == reflect.Struct {
			return 1
		}
	}
	return 0
}
