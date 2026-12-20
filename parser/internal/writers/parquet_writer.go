package writers

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/writer"
)

// ParquetWriter handles writing parsed data to Parquet files
// with configurable compression options
type ParquetWriter struct {
	outputDir       string
	CompressionType parquet.CompressionCodec
}

// CompressionType defines the compression codec to use
type CompressionType string

const (
	CompressionNone   CompressionType = "none"
	CompressionSnappy CompressionType = "snappy"
	CompressionGzip   CompressionType = "gzip"
	CompressionZstd   CompressionType = "zstd"
	CompressionLZ4    CompressionType = "lz4"
)

// NewParquetWriter creates a new Parquet writer with the specified configuration
func NewParquetWriter(outputDir string, compression CompressionType) *ParquetWriter {
	var codec parquet.CompressionCodec

	switch compression {
	case CompressionSnappy:
		codec = parquet.CompressionCodec_SNAPPY
	case CompressionGzip:
		codec = parquet.CompressionCodec_GZIP
	case CompressionZstd:
		codec = parquet.CompressionCodec_ZSTD
	case CompressionLZ4:
		codec = parquet.CompressionCodec_LZ4
	default:
		codec = parquet.CompressionCodec_UNCOMPRESSED
	}

	return &ParquetWriter{
		outputDir:       outputDir,
		CompressionType: codec,
	}
}

// WriteMatchMetadata writes match metadata to a Parquet file
func (w *ParquetWriter) WriteMatchMetadata(matchID string, metadata *models.MatchMetadata) (string, error) {
	if metadata == nil {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "metadata.parquet")
	return w.writeParquet(filename, []models.MatchMetadata{*metadata})
}

// DEPRECATED: Now using WriteFreezeTimeChangedEvents instead
// WriteFreezeTimeEndTeamStates writes freeze time end team states to a Parquet file
/*
func (w *ParquetWriter) WriteFreezeTimeEndTeamStates(matchID string, states []models.FreezeTimeEndTeamStateBronze) (string, error) {
	if len(states) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "freeze_time_end_team_states.parquet")
	return w.writeParquet(filename, states)
}
*/

// WriteKillEvents writes kill events to a Parquet file
func (w *ParquetWriter) WriteKillEvents(matchID string, events []models.KillEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "kills.parquet")
	return w.writeParquet(filename, events)
}

// WriteDamageEvents writes damage events to a Parquet file
func (w *ParquetWriter) WriteDamageEvents(matchID string, events []models.DamageEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "damage.parquet")
	return w.writeParquet(filename, events)
}

// WriteGrenadeEvents writes grenade events to a Parquet file
func (w *ParquetWriter) WriteGrenadeEvents(matchID string, events []models.GrenadeEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "grenades.parquet")
	return w.writeParquet(filename, events)
}

// WriteBombEvents writes bomb events to a Parquet file
func (w *ParquetWriter) WriteBombEvents(matchID string, events []models.BombEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "bomb_events.parquet")
	return w.writeParquet(filename, events)
}

// WritePlayerStates writes player states to a Parquet file
func (w *ParquetWriter) WritePlayerStates(matchID string, states []models.PlayerState) (string, error) {
	if len(states) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "states", "player_states.parquet")
	return w.writeParquet(filename, states)
}

// WriteRoundSummaries writes round summaries to a Parquet file
func (w *ParquetWriter) WriteRoundSummaries(matchID string, summaries []models.RoundSummary) (string, error) {
	if len(summaries) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "round_summaries.parquet")
	return w.writeParquet(filename, summaries)
}

// WriteWeaponFireEvents writes weapon fire events to a Parquet file
func (w *ParquetWriter) WriteWeaponFireEvents(matchID string, events []models.WeaponFireEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "weapon_fires.parquet")
	return w.writeParquet(filename, events)
}

// WriteFlashEvents writes flash events to a Parquet file
func (w *ParquetWriter) WriteFlashEvents(matchID string, events []models.FlashEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "flash_events.parquet")
	return w.writeParquet(filename, events)
}

// WriteEconomyEvents writes economy events to a Parquet file
func (w *ParquetWriter) WriteEconomyEvents(matchID string, events []models.EconomyEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "economy_events.parquet")
	return w.writeParquet(filename, events)
}

// WriteGamePhaseEvents writes game phase events to a Parquet file
func (w *ParquetWriter) WriteGamePhaseEvents(matchID string, events []models.GamePhaseEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "game_phase_events.parquet")
	return w.writeParquet(filename, events)
}

// WriteSideSwitchEvents writes side switch events to a Parquet file
func (w *ParquetWriter) WriteSideSwitchEvents(matchID string, events []models.SideSwitchEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "side_switch_events.parquet")
	return w.writeParquet(filename, events)
}

// WriteFreezeTimeEvents writes freeze time events to a Parquet file
func (w *ParquetWriter) WriteFreezeTimeEvents(matchID string, events []models.FreezeTimeEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "freeze_time_events.parquet")
	return w.writeParquet(filename, events)
}

// WriteFreezeTimeChangedEvents writes freeze time state change events to a Parquet file
func (w *ParquetWriter) WriteFreezeTimeChangedEvents(matchID string, events []models.FreezeTimeChangedBronze) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "freeze_time_changed_events.parquet")
	return w.writeParquet(filename, events)
}

// WriteTeamStates writes team states to a Parquet file
func (w *ParquetWriter) WriteTeamStates(matchID string, states []models.TeamState) (string, error) {
	if len(states) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "states", "team_states.parquet")
	return w.writeParquet(filename, states)
}

// WritePlayerConnectEvents writes player connect events to a Parquet file
func (w *ParquetWriter) WritePlayerConnectEvents(matchID string, events []models.PlayerConnectEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_connect.parquet")
	return w.writeParquet(filename, events)
}

// WritePlayerDisconnectEvents writes player disconnect events to a Parquet file
func (w *ParquetWriter) WritePlayerDisconnectEvents(matchID string, events []models.PlayerDisconnectEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_disconnect.parquet")
	return w.writeParquet(filename, events)
}

// WritePlayerTeamChangeEvents writes player team change events to a Parquet file
func (w *ParquetWriter) WritePlayerTeamChangeEvents(matchID string, events []models.PlayerTeamChangeEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_team_change.parquet")
	return w.writeParquet(filename, events)
}

// WritePlayerJumpEvents writes player jump events to a Parquet file (high volume)
func (w *ParquetWriter) WritePlayerJumpEvents(matchID string, events []models.PlayerJumpEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_jumps.parquet")
	return w.writeParquet(filename, events)
}

// WritePlayerFootstepEvents writes player footstep events to a Parquet file (very high volume)
func (w *ParquetWriter) WritePlayerFootstepEvents(matchID string, events []models.PlayerFootstepEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_footsteps.parquet")
	return w.writeParquet(filename, events)
}

// writeParquet is a helper function that writes data to a Parquet file
func (w *ParquetWriter) writeParquet(filename string, data interface{}) (string, error) {
	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
		return "", fmt.Errorf("failed to create directory: %w", err)
	}

	// Write data using type-specific functions
	if err := w.writeTypedData(filename, data); err != nil {
		return "", fmt.Errorf("failed to write parquet data: %w", err)
	}

	return filename, nil
}

// writeTypedData writes data to Parquet using type-specific writers
func (w *ParquetWriter) writeTypedData(filename string, data interface{}) error {
	switch v := data.(type) {
	case []models.MatchMetadata:
		return w.writeMatchMetadataData(filename, v)
	// DEPRECATED: Now using FreezeTimeChangedBronze instead
	// case []models.FreezeTimeEndTeamStateBronze:
	// 	return w.writeFreezeTimeEndTeamStatesData(filename, v)
	case []models.KillEvent:
		return w.writeKillEventsData(filename, v)
	case []models.DamageEvent:
		return w.writeDamageEventsData(filename, v)
	case []models.GrenadeEvent:
		return w.writeGrenadeEventsData(filename, v)
	case []models.BombEvent:
		return w.writeBombEventsData(filename, v)
	case []models.PlayerState:
		return w.writePlayerStatesData(filename, v)
	case []models.RoundSummary:
		return w.writeRoundSummariesData(filename, v)
	case []models.WeaponFireEvent:
		return w.writeWeaponFireEventsData(filename, v)
	case []models.FlashEvent:
		return w.writeFlashEventsData(filename, v)
	case []models.EconomyEvent:
		return w.writeEconomyEventsData(filename, v)
	case []models.GamePhaseEvent:
		return w.writeGamePhaseEventsData(filename, v)
	case []models.SideSwitchEvent:
		return w.writeSideSwitchEventsData(filename, v)
	case []models.FreezeTimeEvent:
		return w.writeFreezeTimeEventsData(filename, v)
	case []models.TeamState:
		return w.writeTeamStatesData(filename, v)
	case []models.PlayerConnectEvent:
		return w.writePlayerConnectEventsData(filename, v)
	case []models.PlayerDisconnectEvent:
		return w.writePlayerDisconnectEventsData(filename, v)
	case []models.PlayerTeamChangeEvent:
		return w.writePlayerTeamChangeEventsData(filename, v)
	case []models.PlayerJumpEvent:
		return w.writePlayerJumpEventsData(filename, v)
	case []models.PlayerFootstepEvent:
		return w.writePlayerFootstepEventsData(filename, v)
	default:
		return fmt.Errorf("unsupported data type: %T", data)
	}
}

// Generic write helper function for xitongsys/parquet-go
func writeParquetData[T any](filename string, data []T, compression parquet.CompressionCodec, parallelNumber int64) error {
	fw, err := local.NewLocalFileWriter(filename)
	if err != nil {
		return fmt.Errorf("failed to create file writer: %w", err)
	}
	defer fw.Close()

	pw, err := writer.NewParquetWriter(fw, new(T), parallelNumber)
	if err != nil {
		return fmt.Errorf("failed to create parquet writer: %w", err)
	}

	pw.CompressionType = compression

	for _, item := range data {
		if err := pw.Write(item); err != nil {
			pw.WriteStop()
			return fmt.Errorf("failed to write record: %w", err)
		}
	}

	if err := pw.WriteStop(); err != nil {
		return fmt.Errorf("failed to stop writer: %w", err)
	}

	return nil
}

// Type-specific write functions
func (w *ParquetWriter) writeKillEventsData(filename string, events []models.KillEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeDamageEventsData(filename string, events []models.DamageEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeGrenadeEventsData(filename string, events []models.GrenadeEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeBombEventsData(filename string, events []models.BombEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writePlayerStatesData(filename string, states []models.PlayerState) error {
	return writeParquetData(filename, states, w.CompressionType, 4)
}

func (w *ParquetWriter) writeRoundSummariesData(filename string, summaries []models.RoundSummary) error {
	return writeParquetData(filename, summaries, w.CompressionType, 4)
}

func (w *ParquetWriter) writeWeaponFireEventsData(filename string, events []models.WeaponFireEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeFlashEventsData(filename string, events []models.FlashEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeEconomyEventsData(filename string, events []models.EconomyEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeGamePhaseEventsData(filename string, events []models.GamePhaseEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeSideSwitchEventsData(filename string, events []models.SideSwitchEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeFreezeTimeEventsData(filename string, events []models.FreezeTimeEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeTeamStatesData(filename string, states []models.TeamState) error {
	return writeParquetData(filename, states, w.CompressionType, 4)
}

func (w *ParquetWriter) writePlayerConnectEventsData(filename string, events []models.PlayerConnectEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writePlayerDisconnectEventsData(filename string, events []models.PlayerDisconnectEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writePlayerTeamChangeEventsData(filename string, events []models.PlayerTeamChangeEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writePlayerJumpEventsData(filename string, events []models.PlayerJumpEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writePlayerFootstepEventsData(filename string, events []models.PlayerFootstepEvent) error {
	return writeParquetData(filename, events, w.CompressionType, 4)
}

func (w *ParquetWriter) writeMatchMetadataData(filename string, metadata []models.MatchMetadata) error {
	return writeParquetData(filename, metadata, w.CompressionType, 4)
}

// DEPRECATED: Now using FreezeTimeChangedBronze instead
/*
func (w *ParquetWriter) writeFreezeTimeEndTeamStatesData(filename string, states []models.FreezeTimeEndTeamStateBronze) error {
	return writeParquetData(filename, states, w.CompressionType, 4)
}
*/

// OutputDir returns the configured output directory
func (w *ParquetWriter) OutputDir() string {
	return w.outputDir
}
