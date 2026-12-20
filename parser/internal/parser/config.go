package parser

import (
	"fmt"
	"strings"
	"time"
)

// SamplingStrategy defines how tick data should be sampled
type SamplingStrategy string

const (
	// SamplingNone stores all ticks (no sampling)
	SamplingNone SamplingStrategy = "none"

	// SamplingFixed stores every Nth tick
	SamplingFixed SamplingStrategy = "fixed"

	// SamplingAdaptive stores more ticks during action, fewer during quiet periods
	SamplingAdaptive SamplingStrategy = "adaptive"

	// SamplingEventTriggered stores ticks only around significant events
	SamplingEventTriggered SamplingStrategy = "event-triggered"
)

// OutputFormat defines the output file format
type OutputFormat string

const (
	OutputJSON    OutputFormat = "json"
	OutputCSV     OutputFormat = "csv"
	OutputParquet OutputFormat = "parquet"
)

// Config holds configuration for the demo parser
type Config struct {
	// Input settings
	DemoPath string // Path to the demo file

	// Output settings
	OutputDir    string       // Directory to write output files (local filesystem)
	OutputFormat OutputFormat // Format for output files (json, csv, parquet)
	Compress     bool         // Whether to compress output files (gzip)
	PrettyPrint  bool         // Whether to pretty-print JSON output

	// S3/MinIO output settings (for data lake / ELT architecture)
	S3Enabled   bool   // Enable S3/MinIO output
	S3Endpoint  string // S3 endpoint URL (e.g., "localhost:9000" for MinIO)
	S3Bucket    string // S3 bucket name (e.g., "example-legacy-lake-bucket")
	S3AccessKey string // S3 access key
	S3SecretKey string // S3 secret key
	S3UseSSL    bool   // Use SSL for S3 connection
	S3Region    string // S3 region (e.g., "us-east-1")

	// Sampling settings
	SamplingStrategy            SamplingStrategy // How to sample tick data
	SamplingRate                int              // For fixed sampling: store every Nth tick (default: 10)
	EventWindow                 time.Duration    // For event-triggered: time window around events (default: 5s)
	EnablePositionInterpolation bool             // Interpolate player positions between sampled ticks
	InterpolationTickStep       int              // Target tick step when interpolating (1 = every tick)

	// Filter settings - Event Extraction
	EnableKillEvents             bool // Extract kill events
	EnableDamageEvents           bool // Extract damage events
	EnableGrenadeEvents          bool // Extract grenade events
	EnableFlashEvents            bool // Extract flash effect events
	EnableBombEvents             bool // Extract bomb events
	EnablePlayerEvents           bool // Extract player events (connect, disconnect, team change)
	EnableEconomyEvents          bool // Extract economy events (item pickup/drop/equip)
	EnableHighVolumePlayerEvents bool // Capture high-volume player events (jumps, footsteps)
	EnablePlayerStates           bool // Extract player states (tick-level)
	EnableTeamStates             bool // Extract aggregated team states
	EnableWeaponFires            bool // Extract weapon fire events (high volume)
	EnableGameFlowEvents         bool // Capture game phase, side switch, and freeze-time events
	EnableFreezeEquipmentValue      bool // Extract freeze equipment value events (ledger-based)
	EnablePostFreezeEquipment       bool // Extract post-freeze equipment value calculation
	FreezeEndDelayTicks            int  // Ticks after freeze-time end to capture equipment (default: 128)
	FreezeEndDelaySeconds          float64 // Alternative: seconds instead of ticks
	WeaponFireSampleRate           int  // Record every Nth weapon fire event (1 = all)

	// Aggregation settings (DEPRECATED for ELT architecture - aggregations should happen downstream)
	// These are kept for backward compatibility but default to false
	EnableRoundSummaries bool // Calculate round summaries (deprecated: use downstream aggregation)
	EnableMatchSummary   bool // Calculate match summary (deprecated: use downstream aggregation)

	// Performance settings
	WorkerCount int  // Number of concurrent workers for batch processing
	BufferSize  int  // Buffer size for batch writes (default: 1000)
	Verbose     bool // Enable verbose logging

	// Logging
	LogLevel LogLevel // Minimum log level to display
}

// DefaultConfig returns a configuration with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		// Output
		OutputDir:    "./output",
		OutputFormat: OutputJSON,
		Compress:     false,
		PrettyPrint:  false,

		// S3/MinIO (disabled by default - enable for data lake architecture)
		S3Enabled:   false,
		S3Endpoint:  "",
		S3Bucket:    "",
		S3AccessKey: "",
		S3SecretKey: "",
		S3UseSSL:    false,
		S3Region:    "us-east-1",

		// Sampling
		SamplingStrategy:            SamplingFixed,
		SamplingRate:                10, // Store every 10th tick
		EventWindow:                 5 * time.Second,
		EnablePositionInterpolation: false,
		InterpolationTickStep:       1,

		// Event extraction (enable all by default)
		EnableKillEvents:             true,
		EnableDamageEvents:           true,
		EnableGrenadeEvents:          true,
		EnableFlashEvents:            true,
		EnableBombEvents:             true,
		EnablePlayerEvents:           true,
		EnableEconomyEvents:          true,
		EnableHighVolumePlayerEvents: false,
		EnablePlayerStates:           true,
		EnableTeamStates:             true,
		EnableWeaponFires:            false, // Disabled by default (very high volume)
		EnableGameFlowEvents:         true,
		EnableFreezeEquipmentValue:  true, // Enabled by default for accurate equipment valuation
		EnablePostFreezeEquipment:   false, // Disabled by default (opt-in)
		FreezeEndDelayTicks:         128, // 2 seconds on 64-tick servers
		FreezeEndDelaySeconds:       0,    // 0 = use tick-based delay
		WeaponFireSampleRate:         5,

		// Aggregations (disabled by default for ELT architecture - compute downstream)
		EnableRoundSummaries: false, // Deprecated: use downstream aggregation
		EnableMatchSummary:   false, // Deprecated: use downstream aggregation

		// Performance
		WorkerCount: 1,
		BufferSize:  1000,
		Verbose:     false,

		// Logging
		LogLevel: INFO,
	}
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.DemoPath == "" {
		return ErrNoDemoPath
	}

	if c.SamplingStrategy == "" {
		c.SamplingStrategy = SamplingFixed
	}

	if _, err := ParseSamplingStrategy(string(c.SamplingStrategy)); err != nil {
		return err
	}

	if c.SamplingRate < 1 {
		c.SamplingRate = 1
	}

	if c.EventWindow < 0 {
		c.EventWindow = -c.EventWindow
	}

	if (c.SamplingStrategy == SamplingAdaptive || c.SamplingStrategy == SamplingEventTriggered) && c.EventWindow == 0 {
		c.EventWindow = 5 * time.Second
	}

	if c.InterpolationTickStep < 1 {
		c.InterpolationTickStep = 1
	}

	if c.WorkerCount < 1 {
		c.WorkerCount = 1
	}

	if c.BufferSize < 100 {
		c.BufferSize = 100
	}

	if c.WeaponFireSampleRate < 1 {
		c.WeaponFireSampleRate = 1
	}

	return nil
}

// ShouldSampleTick determines if a tick should be sampled based on the strategy
func (c *Config) ShouldSampleTick(tickNumber int, isActionTick bool) bool {
	if tickNumber < 0 {
		tickNumber = 0
	}

	switch c.SamplingStrategy {
	case SamplingNone:
		return true
	case SamplingFixed:
		return tickNumber%c.SamplingRate == 0
	case SamplingAdaptive:
		if isActionTick {
			return true // Sample all action ticks
		}
		return tickNumber%(c.SamplingRate*2) == 0 // Sample quiet ticks less frequently
	case SamplingEventTriggered:
		return isActionTick // Only sample around events
	default:
		return true
	}
}

// ParseSamplingStrategy parses a string value into a SamplingStrategy constant.
func ParseSamplingStrategy(value string) (SamplingStrategy, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "fixed":
		return SamplingFixed, nil
	case string(SamplingNone):
		return SamplingNone, nil
	case string(SamplingAdaptive):
		return SamplingAdaptive, nil
	case string(SamplingEventTriggered), "event_triggered", "eventtriggered":
		return SamplingEventTriggered, nil
	default:
		return "", fmt.Errorf("%w: %s", ErrInvalidSamplingStrategy, value)
	}
}
