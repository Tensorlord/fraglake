package writers

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

// JSONWriter handles writing parsed data to JSON files
// with configurable options for compression and formatting
type JSONWriter struct {
	outputDir   string
	prettyPrint bool
	compress    bool
}

// NewJSONWriter creates a new JSON writer with the specified configuration
func NewJSONWriter(outputDir string, prettyPrint, compress bool) *JSONWriter {
	return &JSONWriter{
		outputDir:   outputDir,
		prettyPrint: prettyPrint,
		compress:    compress,
	}
}

// WriteMatchMetadata writes match metadata to a JSON file
func (w *JSONWriter) WriteMatchMetadata(matchID string, metadata *models.MatchMetadata) (string, error) {
	filename := filepath.Join(w.outputDir, matchID, "metadata.json")
	return w.writeJSON(filename, metadata)
}

// WriteKillEvents writes kill events to a JSON file
func (w *JSONWriter) WriteKillEvents(matchID string, events []models.KillEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "kill_events.json")
	return w.writeJSON(filename, events)
}

// WriteDamageEvents writes damage events to a JSON file
func (w *JSONWriter) WriteDamageEvents(matchID string, events []models.DamageEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "damage_events.json")
	return w.writeJSON(filename, events)
}

// WriteGrenadeEvents writes grenade events to a JSON file
func (w *JSONWriter) WriteGrenadeEvents(matchID string, events []models.GrenadeEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "grenade_events.json")
	return w.writeJSON(filename, events)
}

// WriteBombEvents writes bomb events to a JSON file
func (w *JSONWriter) WriteBombEvents(matchID string, events []models.BombEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "bomb_events.json")
	return w.writeJSON(filename, events)
}

// WritePlayerStates writes player states to a JSON file
func (w *JSONWriter) WritePlayerStates(matchID string, states []models.PlayerState) (string, error) {
	if len(states) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "states", "player_states.json")
	return w.writeJSON(filename, states)
}

// WriteRoundSummaries writes round summaries to a JSON file
func (w *JSONWriter) WriteRoundSummaries(matchID string, summaries []models.RoundSummary) (string, error) {
	if len(summaries) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "round_summaries.json")
	return w.writeJSON(filename, summaries)
}

// WriteMatchSummary writes match summary to a JSON file
func (w *JSONWriter) WriteMatchSummary(matchID string, summary *models.MatchSummary) (string, error) {
	filename := filepath.Join(w.outputDir, matchID, "match_summary.json")
	return w.writeJSON(filename, summary)
}

// WriteWeaponFireEvents writes weapon fire events to a JSON file
func (w *JSONWriter) WriteWeaponFireEvents(matchID string, events []models.WeaponFireEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "weapon_fires.json")
	return w.writeJSON(filename, events)
}

// WriteFlashEvents writes flash events to a JSON file
func (w *JSONWriter) WriteFlashEvents(matchID string, events []models.FlashEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "flash_events.json")
	return w.writeJSON(filename, events)
}

// WriteEconomyEvents writes economy events to a JSON file
func (w *JSONWriter) WriteEconomyEvents(matchID string, events []models.EconomyEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "economy_events.json")
	return w.writeJSON(filename, events)
}

// WriteGamePhaseEvents writes game phase events to a JSON file
func (w *JSONWriter) WriteGamePhaseEvents(matchID string, events []models.GamePhaseEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "game_phase_events.json")
	return w.writeJSON(filename, events)
}

// WriteSideSwitchEvents writes side switch events to a JSON file
func (w *JSONWriter) WriteSideSwitchEvents(matchID string, events []models.SideSwitchEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "side_switch_events.json")
	return w.writeJSON(filename, events)
}

// WriteFreezeTimeEvents writes freeze time events to a JSON file
func (w *JSONWriter) WriteFreezeTimeEvents(matchID string, events []models.FreezeTimeEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "freeze_time_events.json")
	return w.writeJSON(filename, events)
}

// WriteFreezeTimeChangedEvents writes freeze time state change events to a JSON file
func (w *JSONWriter) WriteFreezeTimeChangedEvents(matchID string, events []models.FreezeTimeChangedBronze) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "freeze_time_changed_events.json")
	return w.writeJSON(filename, events)
}

// WritePostFreezeEquipmentEvents writes post-freeze equipment events to a JSON file
// NOTE: Commented out due to missing handlers package - not used by bronze_parser
// func (w *JSONWriter) WritePostFreezeEquipmentEvents(matchID string, events []handlers.PostFreezeEquipmentEvent) (string, error) {
// 	if len(events) == 0 {
// 		return "", nil
// 	}
// 	filename := filepath.Join(w.outputDir, matchID, "events", "post_freeze_equipment_events.json")
// 	return w.writeJSON(filename, events)
// }

// WriteTeamStates writes team states to a JSON file
func (w *JSONWriter) WriteTeamStates(matchID string, states []models.TeamState) (string, error) {
	if len(states) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "states", "team_states.json")
	return w.writeJSON(filename, states)
}

// WritePlayerConnectEvents writes player connect events to a JSON file
func (w *JSONWriter) WritePlayerConnectEvents(matchID string, events []models.PlayerConnectEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_connect.json")
	return w.writeJSON(filename, events)
}

// WritePlayerDisconnectEvents writes player disconnect events to a JSON file
func (w *JSONWriter) WritePlayerDisconnectEvents(matchID string, events []models.PlayerDisconnectEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_disconnect.json")
	return w.writeJSON(filename, events)
}

// WritePlayerTeamChangeEvents writes player team change events to a JSON file
func (w *JSONWriter) WritePlayerTeamChangeEvents(matchID string, events []models.PlayerTeamChangeEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_team_change.json")
	return w.writeJSON(filename, events)
}

// WritePlayerJumpEvents writes player jump events to a JSON file (high volume)
func (w *JSONWriter) WritePlayerJumpEvents(matchID string, events []models.PlayerJumpEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_jumps.json")
	return w.writeJSON(filename, events)
}

// WritePlayerFootstepEvents writes player footstep events to a JSON file (very high volume)
func (w *JSONWriter) WritePlayerFootstepEvents(matchID string, events []models.PlayerFootstepEvent) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	filename := filepath.Join(w.outputDir, matchID, "events", "player_footsteps.json")
	return w.writeJSON(filename, events)
}

// writeJSON is a helper function that writes data to a JSON file
func (w *JSONWriter) writeJSON(filename string, data interface{}) (string, error) {
	// Add .gz extension if compression is enabled
	if w.compress && !strings.HasSuffix(filename, ".gz") {
		filename += ".gz"
	}

	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
		return "", fmt.Errorf("failed to create directory: %w", err)
	}

	// Create file
	file, err := os.Create(filename)
	if err != nil {
		return "", fmt.Errorf("failed to create file: %w", err)
	}
	defer file.Close()

	// Wrap with gzip writer if compression is enabled
	var outputWriter io.Writer = file
	if w.compress {
		gzipWriter := gzip.NewWriter(file)
		defer gzipWriter.Close()
		outputWriter = gzipWriter
	}

	// Create JSON encoder
	encoder := json.NewEncoder(outputWriter)
	if w.prettyPrint {
		encoder.SetIndent("", "  ")
	}

	// Encode data
	if err := encoder.Encode(data); err != nil {
		return "", fmt.Errorf("failed to encode JSON: %w", err)
	}

	return filename, nil
}

// OutputDir returns the configured output directory
func (w *JSONWriter) OutputDir() string {
	return w.outputDir
}