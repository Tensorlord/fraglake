package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	st "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/sendtables"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/writer"

	"github.com/Tensorlord/fraglake/parser/internal/bombclock"
	"github.com/Tensorlord/fraglake/parser/internal/bronze_handlers"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/Tensorlord/fraglake/parser/internal/writers"
)

var (
	version       = "v1.2.0"
	commit        = "unknown"
	buildDate     = "unknown"
	schemaVersion = "bronze_parser_v1.1"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("bronze_parser", flag.ContinueOnError)
	flags.SetOutput(stderr)

	// Command line flags
	demoPath := flags.String("demo", "", "Path to demo file")
	outputDir := flags.String("output", "./bronze_output", "Output directory for bronze data")
	prettyPrint := flags.Bool("pretty", false, "Pretty-print JSON output")
	verbose := flags.Bool("verbose", false, "Enable verbose logging")
	versionFlag := flags.Bool("version", false, "Print parser build identity and exit")

	// Output format flags
	outputFormat := flags.String("format", "json", "Output format: json, parquet, or both (comma-separated)")
	parquetCompression := flags.String("parquet-compression", "snappy", "Parquet compression: none, snappy, gzip, zstd, lz4")

	// Sampling flags
	samplingRate := flags.Int("sampling", 8, "Tick sampling rate (store every Nth tick)")
	weaponFireSample := flags.Int("weapon-fire-sample", 5, "Record every Nth weapon fire event (1 = all)")

	// Event extraction flags
	enableWeaponFires := flags.Bool("enable-weapon-fires", false, "Capture weapon fire events (high volume)")
	enablePlayerEvents := flags.Bool("enable-player-events", true, "Capture player events (connect, disconnect, team change)")
	enableEconomyEvents := flags.Bool("enable-economy-events", true, "Capture economy events (item pickup/drop/equip)")
	enableHighVolumeEvents := flags.Bool("enable-high-volume-events", false, "Capture high volume events (jumps, footsteps)")
	enableGameFlowEvents := flags.Bool("enable-game-flow-events", true, "Capture game phase and freeze-time events")
	enablePlayerStates := flags.Bool("enable-player-states", true, "Capture player state snapshots")
	enableTeamStates := flags.Bool("enable-team-states", true, "Capture team state snapshots")

	if err := flags.Parse(args); err != nil {
		return 2
	}

	if *versionFlag {
		fmt.Fprint(stdout, buildIdentityOutput())
		return 0
	}

	// Validate required flags
	if *demoPath == "" {
		fmt.Fprintln(stdout, "Error: -demo flag is required")
		flags.Usage()
		return 1
	}

	// Check if demo file exists
	if _, err := os.Stat(*demoPath); os.IsNotExist(err) {
		fmt.Printf("Error: Demo file does not exist: %s\n", *demoPath)
		os.Exit(1)
	}

	// Create output directory
	if err := os.MkdirAll(*outputDir, 0755); err != nil {
		log.Fatalf("Error creating output directory: %v", err)
	}

	// Generate match ID from demo filename
	matchID := generateMatchID(*demoPath)

	// Parse output formats
	formats := strings.Split(strings.ToLower(*outputFormat), ",")
	useJSON := false
	useParquet := false
	for _, format := range formats {
		format = strings.TrimSpace(format)
		if format == "json" {
			useJSON = true
		} else if format == "parquet" {
			useParquet = true
		} else if format == "both" {
			useJSON = true
			useParquet = true
		}
	}

	// Default to JSON if no valid format specified
	if !useJSON && !useParquet {
		useJSON = true
	}

	fmt.Printf("🎮 Starting Bronze Layer Parser\n")
	fmt.Printf("📁 Demo file: %s\n", *demoPath)
	fmt.Printf("🆔 Match ID: %s\n", matchID)
	fmt.Printf("💾 Output directory: %s\n", *outputDir)
	if useJSON {
		fmt.Printf("📄 Output format: JSON\n")
	}
	if useParquet {
		fmt.Printf("📦 Output format: Parquet (compression: %s)\n", *parquetCompression)
	}
	fmt.Printf("⏰ Start time: %s\n", time.Now().Format("2006-01-02 15:04:05"))

	// Initialize writers
	var jsonWriter *writers.JSONWriter
	var parquetWriter *writers.ParquetWriter

	if useJSON {
		jsonWriter = writers.NewJSONWriter(*outputDir, *prettyPrint, false) // compress=false for now
	}

	if useParquet {
		compression := writers.CompressionType(*parquetCompression)
		parquetWriter = writers.NewParquetWriter(*outputDir, compression)
	}

	// Initialize clock contexts
	roundClock := roundclock.New()
	bombClock := bombclock.New()

	// Initialize bronze layer handlers
	bombHandler := bronze_handlers.NewBombEventHandlerBronze(matchID, roundClock, bombClock)
	damageHandler := bronze_handlers.NewDamageEventHandlerBronze(matchID, roundClock, bombClock)
	killHandler := bronze_handlers.NewKillEventHandlerBronze(matchID, roundClock, bombClock)
	flashHandler := bronze_handlers.NewFlashEventHandlerBronze(matchID, roundClock, bombClock)
	roundHandler := bronze_handlers.NewRoundEventHandlerBronze(matchID)
	economyHandler := bronze_handlers.NewEconomyEventHandlerBronze(matchID, roundClock)
	gameFlowHandler := bronze_handlers.NewGameFlowEventHandlerBronze(matchID, roundClock)
	grenadeHandler := bronze_handlers.NewGrenadeEventHandlerBronze(matchID, roundClock, bombClock)
	weaponFireHandler := bronze_handlers.NewWeaponFireEventHandlerBronze(matchID, roundClock, bombClock)
	weaponFireHandler.SetSampleRate(*weaponFireSample)
	freezeTimeChangedHandler := bronze_handlers.NewFreezeTimeChangedHandlerBronze(matchID, roundClock)
	// DEPRECATED: Now using freezeTimeChangedHandler instead
	// freezeTimeEndHandler := bronze_handlers.NewFreezeTimeEndHandlerBronze(matchID)

	// Create parser instance
	bronzeParser := &BronzeParser{
		matchID:                   matchID,
		outputDir:                 *outputDir,
		prettyPrint:               *prettyPrint,
		verbose:                   *verbose,
		jsonWriter:                jsonWriter,
		parquetWriter:             parquetWriter,
		roundClock:                roundClock,
		bombClock:                 bombClock,
		samplingRate:              *samplingRate,
		enableWeaponFires:         *enableWeaponFires,
		enablePlayerEvents:        *enablePlayerEvents,
		enableEconomyEvents:       *enableEconomyEvents,
		enableHighVolumeEvents:    *enableHighVolumeEvents,
		enableGameFlowEvents:      *enableGameFlowEvents,
		enablePlayerStates:        *enablePlayerStates,
		enableTeamStates:          *enableTeamStates,
		lastSampledTick:           -1,
		playerStates:              make([]models.PlayerState, 0, 10000),
		teamStates:                make([]models.TeamState, 0, 1000),
		eventIndex:                make([]models.EventIndex, 0, 2048),
		playerEventStates:         make([]models.PlayerEventState, 0, 20000),
		teamEventStates:           make([]models.TeamEventState, 0, 4096),
		eventOrdinals:             make(map[string]int),
		flashEventIDsByProjectile: make(map[int64]string),
		flashEventIDsByEntity:     make(map[int]string),
		flashFallbackEventIDs:     make(map[string]string),
		bombHandler:               bombHandler,
		damageHandler:             damageHandler,
		killHandler:               killHandler,
		flashHandler:              flashHandler,
		roundHandler:              roundHandler,
		economyHandler:            economyHandler,
		gameFlowHandler:           gameFlowHandler,
		grenadeHandler:            grenadeHandler,
		weaponFireHandler:         weaponFireHandler,
		freezeTimeChangedHandler:  freezeTimeChangedHandler,
		// DEPRECATED: Now using freezeTimeChangedHandler instead
		// freezeTimeEndHandler:   freezeTimeEndHandler,
	}

	// Parse demo file
	if err := bronzeParser.Parse(*demoPath); err != nil {
		log.Fatalf("Error parsing demo: %v", err)
	}

	fmt.Printf("\n✅ Demo parsed successfully!\n")
	fmt.Printf("📊 Summary:\n")
	fmt.Printf("   - Bomb events: %d\n", bombHandler.GetEventCount())
	fmt.Printf("   - Damage events: %d\n", damageHandler.GetEventCount())
	fmt.Printf("   - Kill events: %d\n", killHandler.GetEventCount())
	fmt.Printf("   - Flash events: %d\n", flashHandler.GetEventCount())
	fmt.Printf("   - Round events: %d\n", roundHandler.GetEventCount())
	fmt.Printf("   - Economy events: %d\n", economyHandler.GetEventCount())
	fmt.Printf("   - Game flow events: %d\n", gameFlowHandler.GetEventCount())
	fmt.Printf("   - Freeze time changed events: %d\n", freezeTimeChangedHandler.GetEventCount())
	fmt.Printf("   - Grenade events: %d\n", grenadeHandler.GetEventCount())
	fmt.Printf("   - Weapon fire events: %d\n", weaponFireHandler.GetEventCount())
	fmt.Printf("   - Player states: %d\n", len(bronzeParser.playerStates))
	fmt.Printf("   - Team states: %d\n", len(bronzeParser.teamStates))
	fmt.Printf("   - Event index rows: %d\n", len(bronzeParser.eventIndex))
	fmt.Printf("   - Player event states: %d\n", len(bronzeParser.playerEventStates))
	fmt.Printf("   - Team event states: %d\n", len(bronzeParser.teamEventStates))
	// DEPRECATED: Now using freezeTimeChangedHandler instead
	// fmt.Printf("   - Freeze time end team states: %d\n", len(freezeTimeEndHandler.GetEvents()))

	// Save all events to JSON files
	if err := bronzeParser.SaveEvents(); err != nil {
		log.Fatalf("Error saving events: %v", err)
	}

	fmt.Printf("💾 Bronze data saved to: %s\n", *outputDir)
	fmt.Printf("⏰ End time: %s\n", time.Now().Format("2006-01-02 15:04:05"))

	return 0
}

func buildIdentityOutput() string {
	return fmt.Sprintf(
		"version=%s\ncommit=%s\nbuild_date=%s\nschema_version=%s\n",
		version,
		commit,
		buildDate,
		schemaVersion,
	)
}

// BronzeParser handles demo parsing using bronze layer handlers
type BronzeParser struct {
	matchID        string
	outputDir      string
	prettyPrint    bool
	verbose        bool
	jsonWriter     *writers.JSONWriter
	parquetWriter  *writers.ParquetWriter
	roundClock     *roundclock.Clock
	bombClock      *bombclock.Clock
	demoParser          dem.Parser
	currentRound        int
	currentRoundStartCount int
	roundStartTick      int

	// Sampling configuration
	samplingRate           int
	enableWeaponFires      bool
	enablePlayerEvents     bool
	enableEconomyEvents    bool
	enableHighVolumeEvents bool
	enableGameFlowEvents   bool
	enablePlayerStates     bool
	enableTeamStates       bool

	// Tick tracking
	totalTicks      int
	sampledTicks    int
	lastSampledTick int

	// State tracking
	playerStates               []models.PlayerState
	teamStates                 []models.TeamState
	eventIndex                 []models.EventIndex
	playerEventStates          []models.PlayerEventState
	teamEventStates            []models.TeamEventState
	metadata                   *models.MatchMetadata
	manifestFiles              []parserManifestFile
	currentBombPlantTick       int
	currentBombPlantRoundTime  *float64
	currentBombDurationSeconds float64
	eventOrdinals              map[string]int
	flashEventIDsByProjectile  map[int64]string
	flashEventIDsByEntity      map[int]string
	flashFallbackEventIDs      map[string]string

	// Bronze layer handlers
	bombHandler              *bronze_handlers.BombEventHandlerBronze
	damageHandler            *bronze_handlers.DamageEventHandlerBronze
	killHandler              *bronze_handlers.KillEventHandlerBronze
	flashHandler             *bronze_handlers.FlashEventHandlerBronze
	roundHandler             *bronze_handlers.RoundEventHandlerBronze
	economyHandler           *bronze_handlers.EconomyEventHandlerBronze
	gameFlowHandler          *bronze_handlers.GameFlowEventHandlerBronze
	grenadeHandler           *bronze_handlers.GrenadeEventHandlerBronze
	weaponFireHandler        *bronze_handlers.WeaponFireEventHandlerBronze
	freezeTimeChangedHandler *bronze_handlers.FreezeTimeChangedHandlerBronze
	// DEPRECATED: Now using freezeTimeChangedHandler instead
	// freezeTimeEndHandler *bronze_handlers.FreezeTimeEndHandlerBronze
}

// Parse parses the demo file and captures all events using bronze handlers
func (p *BronzeParser) Parse(demoPath string) error {
	// Open demo file
	file, err := os.Open(demoPath)
	if err != nil {
		return fmt.Errorf("failed to open demo file: %w", err)
	}
	defer file.Close()

	// Create demo parser
	p.demoParser = dem.NewParser(file)
	defer p.demoParser.Close()

	// Register event handlers
	p.registerEventHandlers()

	// Register clocks with parser
	p.roundClock.Register(p.demoParser)
	p.bombClock.Register(p.demoParser)

	// Register tick handler for state sampling
	p.demoParser.RegisterEventHandler(p.handleFrameTick)

	// Parse all game events
	fmt.Printf("\n🔄 Parsing demo events...\n")
	err = p.demoParser.ParseToEnd()
	if err != nil {
		if isUnexpectedEOF(err) {
			log.Printf("Warning: demo ended unexpectedly (incomplete server flush): %v", err)
		} else {
			return fmt.Errorf("failed to parse demo: %w", err)
		}
	}

	// Generate metadata
	p.generateMatchMetadata()

	if p.verbose {
		fmt.Printf("📋 Demo info:\n")
		if p.metadata != nil {
			fmt.Printf("   Map: %s\n", p.metadata.MapName)
		}
		fmt.Printf("   Tick rate: %.2f\n", p.demoParser.TickRate())
		fmt.Printf("   Total ticks: %d\n", p.totalTicks)
		fmt.Printf("   Sampled ticks: %d (%.1f%%)\n", p.sampledTicks, 100.0*float64(p.sampledTicks)/float64(p.totalTicks))
	}

	return nil
}

// registerEventHandlers registers all event handlers with the demo parser
func (p *BronzeParser) registerEventHandlers() {
	// Game flow events
	p.demoParser.RegisterEventHandler(func(e events.RoundStart) {
		gs := p.demoParser.GameState()

		// Skip warmup rounds
		if gs.IsWarmupPeriod() {
			return
		}

		// Use official game state for round tracking
		// TotalRoundsPlayed() returns rounds completed, so add 1 for current round
		p.currentRound = gs.TotalRoundsPlayed() + 1
		p.currentRoundStartCount = resolveRoundStartCount(gs)

		roundStartTick := p.demoParser.CurrentFrame()
		p.roundStartTick = roundStartTick // Store for team/player state tracking

		// Reset bomb plant tick for new round
		p.currentBombPlantTick = 0
		p.currentBombPlantRoundTime = nil
		p.currentBombDurationSeconds = 0
		p.eventOrdinals = make(map[string]int)
		p.flashEventIDsByProjectile = make(map[int64]string)
		p.flashEventIDsByEntity = make(map[int]string)
		p.flashFallbackEventIDs = make(map[string]string)

		// Update all handlers with new round context
		p.bombHandler.SetRoundNumber(p.currentRound)
		p.bombHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.bombHandler.HandleRoundStart(roundStartTick)
		p.damageHandler.SetRoundNumber(p.currentRound)
		p.damageHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.damageHandler.HandleRoundStart(roundStartTick)
		p.killHandler.SetRoundNumber(p.currentRound)
		p.killHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.killHandler.HandleRoundStart(roundStartTick)
		p.flashHandler.SetRoundNumber(p.currentRound)
		p.flashHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.flashHandler.HandleRoundStart(roundStartTick)
		p.grenadeHandler.SetRoundNumber(p.currentRound)
		p.grenadeHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.grenadeHandler.HandleRoundStart(roundStartTick)
		p.weaponFireHandler.SetRoundNumber(p.currentRound)
		p.weaponFireHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.weaponFireHandler.HandleRoundStart(roundStartTick)
		p.economyHandler.SetRoundNumber(p.currentRound)
		p.economyHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.economyHandler.HandleRoundStart(roundStartTick)
		p.freezeTimeChangedHandler.SetRoundNumber(p.currentRound)
		p.freezeTimeChangedHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.freezeTimeChangedHandler.HandleRoundStart(roundStartTick)
		// DEPRECATED: Now using freezeTimeChangedHandler instead
		// p.freezeTimeEndHandler.SetRoundNumber(p.currentRound)
		// p.freezeTimeEndHandler.SetRoundStartCount(p.currentRoundStartCount)
		// p.freezeTimeEndHandler.HandleRoundStart(roundStartTick)

		// Update round handler with official round number (fixes inconsistency)
		p.roundHandler.SetRoundNumber(p.currentRound)
		p.roundHandler.SetRoundStartCount(p.currentRoundStartCount)
		p.roundHandler.HandleRoundStart(e, roundStartTick)
		p.captureEventSnapshot(roundStartTick, "round_start", "round_start", "round_events")

		// Handle round start in game flow handler
		p.gameFlowHandler.HandleRoundStart(roundStartTick)
		p.gameFlowHandler.SetRoundStartCount(p.currentRoundStartCount)
	})

	// RoundFreezetimeEnd - freeze time ends, buying phase complete
	p.demoParser.RegisterEventHandler(func(e events.RoundFreezetimeEnd) {
		_ = p.demoParser.CurrentFrame()          // tick (unused)
		_ = p.demoParser.CurrentTime().Seconds() // gameTime (unused)

		// DEPRECATED: Now using freezeTimeChangedHandler instead
		// Get team states from game state
		// gs := p.demoParser.GameState()
		// if gs != nil {
		// 	ctTeam := gs.TeamCounterTerrorists()
		// 	tTeam := gs.TeamTerrorists()
		// 	p.freezeTimeEndHandler.HandleRoundFreezetimeEnd(tick, gameTime, ctTeam, tTeam)
		// }
	})

	// Bomb events
	// BombPlantBegin - player starts planting
	p.demoParser.RegisterEventHandler(func(e events.BombPlantBegin) {
		tick := p.demoParser.CurrentFrame()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
		}

		p.bombHandler.HandlePlantBegin(e.Player, tick, roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_plant_begin", "plant_start", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
	})

	// BombPlantAborted - plant was cancelled or interrupted
	p.demoParser.RegisterEventHandler(func(e events.BombPlantAborted) {
		tick := p.demoParser.CurrentFrame()
		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
		}

		p.bombHandler.HandlePlantAborted(e.Player, tick, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_plant_aborted", "plant_aborted", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
	})

	// BombPlanted - successful plant
	p.demoParser.RegisterEventHandler(func(e events.BombPlanted) {
		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, _, _, _ := p.resolveClockContext()

		// Capture the plant timing before emitting the plant event so output does
		// not depend on demoinfocs callback ordering with the auxiliary bomb clock.
		p.currentBombPlantTick = tick
		p.currentBombPlantRoundTime = &roundTime
		p.currentBombDurationSeconds = p.resolveBombDurationSeconds()
		bombTimeRemaining := p.currentBombDurationSeconds
		bombTimeSincePlant := 0.0

		position := models.Position{X: 0, Y: 0, Z: 0}
		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
			if e.Player.Entity != nil {
				pos := e.Player.Position()
				position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
			}
		}

		p.bombHandler.HandlePlanted(e, tick, gameTime.Seconds(), roundTime, true, &bombTimeRemaining, &bombTimeSincePlant, position, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_planted", "plant", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
	})

	// BombDefuseStart - player starts defusing
	p.demoParser.RegisterEventHandler(func(e events.BombDefuseStart) {
		tick := p.demoParser.CurrentFrame()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
		}

		p.bombHandler.HandleDefuseStart(e.Player, tick, roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_defuse_start", "defuse_start", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
	})

	// BombDefuseAborted - defuse was cancelled or interrupted
	p.demoParser.RegisterEventHandler(func(e events.BombDefuseAborted) {
		tick := p.demoParser.CurrentFrame()
		_, isBombPlanted, _, _ := p.resolveClockContext()
		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
		}

		p.bombHandler.HandleDefuseAborted(e.Player, tick, isBombPlanted, p.currentBombPlantTick, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_defuse_aborted", "defuse_aborted", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
	})

	// BombDefused - successful defuse
	p.demoParser.RegisterEventHandler(func(e events.BombDefused) {
		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		position := models.Position{X: 0, Y: 0, Z: 0}
		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
			if e.Player.Entity != nil {
				pos := e.Player.Position()
				position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
			}
		}

		p.bombHandler.HandleDefused(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, position, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_defused", "defuse", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
		p.currentBombPlantTick = 0 // Reset after defuse
		p.currentBombPlantRoundTime = nil
		p.currentBombDurationSeconds = 0
	})

	p.demoParser.RegisterEventHandler(func(e events.BombExplode) {
		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		// BombExplode doesn't have position in the event
		// Position would need to be tracked from the bomb entity if needed
		position := models.Position{X: 0, Y: 0, Z: 0}
		// BombExplode event doesn't have a player, so clan name is empty
		playerClanName := ""

		p.bombHandler.HandleExplode(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, position, playerClanName)
		eventID := p.captureEventSnapshot(tick, "bomb_exploded", "explode", "bomb_events")
		p.bombHandler.SetLastEventID(eventID)
		p.currentBombPlantTick = 0 // Reset after explosion
		p.currentBombPlantRoundTime = nil
		p.currentBombDurationSeconds = 0
	})

	p.demoParser.RegisterEventHandler(func(e events.BombDropped) {
		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		position := models.Position{X: 0, Y: 0, Z: 0}
		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
			if e.Player.Entity != nil {
				pos := e.Player.Position()
				position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
			}
		}

		p.bombHandler.HandleDropped(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, position, playerClanName)
	})

	p.demoParser.RegisterEventHandler(func(e events.BombPickup) {
		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		position := models.Position{X: 0, Y: 0, Z: 0}
		playerClanName := ""
		if e.Player != nil {
			playerClanName = p.getClanName(e.Player.Team)
			if e.Player.Entity != nil {
				pos := e.Player.Position()
				position = models.Position{X: pos.X, Y: pos.Y, Z: pos.Z}
			}
		}

		p.bombHandler.HandlePickup(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, position, playerClanName)
	})

	// Kill events
	p.demoParser.RegisterEventHandler(func(e events.Kill) {
		if !p.hasPositiveRoundContext() {
			return
		}

		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		killerClanName := ""
		if e.Killer != nil {
			killerClanName = p.getClanName(e.Killer.Team)
		}

		victimClanName := ""
		if e.Victim != nil {
			victimClanName = p.getClanName(e.Victim.Team)
		}

		p.killHandler.HandleKill(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, killerClanName, victimClanName)
		eventID := p.captureEventSnapshot(tick, "kill_event", "kill", "kill_events")
		p.killHandler.SetLastEventID(eventID)
	})

	// Damage events
	p.demoParser.RegisterEventHandler(func(e events.PlayerHurt) {
		if !p.hasPositiveRoundContext() {
			return
		}

		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		attackerClanName := ""
		if e.Attacker != nil {
			attackerClanName = p.getClanName(e.Attacker.Team)
		}

		victimClanName := ""
		if e.Player != nil {
			victimClanName = p.getClanName(e.Player.Team)
		}

		p.damageHandler.HandlePlayerHurt(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, attackerClanName, victimClanName)

		// Associate damage with grenades using ONLY the enhanced method
		if e.Weapon != nil {
			// DISABLED: Old problematic method that causes over-association
			// p.grenadeHandler.HandleDamageAssociation(e.Weapon.String(), tick)

			// NEW: Enhanced grenade-specific damage association with precise logic
			var weaponType common.EquipmentType
			var attackerSteamID uint64

			if e.Weapon != nil {
				weaponType = e.Weapon.Type
			}

			if e.Attacker != nil {
				attackerSteamID = e.Attacker.SteamID64
			}

			// Get tick rate from demo parser (default to 64 if not available)
			tickRate := int(p.demoParser.TickRate())
			if tickRate <= 0 {
				tickRate = 64
			}

			p.grenadeHandler.HandleGrenadeDamageAssociation(e.Weapon.String(), weaponType, tick, attackerSteamID, tickRate)
		}
	})

	// Flash events
	p.demoParser.RegisterEventHandler(func(e events.PlayerFlashed) {
		if !p.hasPositiveRoundContext() {
			return
		}

		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		flasherClanName := ""
		if e.Attacker != nil {
			flasherClanName = p.getClanName(e.Attacker.Team)
		}

		flashedClanName := ""
		if e.Player != nil {
			flashedClanName = p.getClanName(e.Player.Team)
		}

		p.flashHandler.HandlePlayerFlashed(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, flasherClanName, flashedClanName)
		if eventID := p.resolveOrCreateFlashEventID(e, tick); eventID != "" {
			p.flashHandler.SetLastEventID(eventID)
		}
	})

	// Round end events
	p.demoParser.RegisterEventHandler(func(e events.RoundEnd) {
		if !p.hasPositiveRoundContext() {
			return
		}

		tick := p.demoParser.CurrentFrame()
		gs := p.demoParser.GameState()

		p.roundHandler.HandleRoundEnd(e, tick, gs)
		eventID := p.captureEventSnapshot(tick, "round_end", "round_end", "round_events")
		p.roundHandler.SetCurrentRoundEventID(eventID)
	})

	// Round MVP announcement events (raw data capture)
	p.demoParser.RegisterEventHandler(func(e events.RoundMVPAnnouncement) {
		p.roundHandler.HandleRoundMVPAnnouncement(e)
	})

	// Economy events
	// Economy events (conditional based on flag)
	if p.enableEconomyEvents {
		p.demoParser.RegisterEventHandler(func(e events.ItemPickup) {
			if !p.hasPositiveRoundContext() {
				return
			}

			tick := p.demoParser.CurrentFrame()
			gameTime := p.demoParser.CurrentTime()

			playerClanName := ""
			if e.Player != nil {
				playerClanName = p.getClanName(e.Player.Team)
			}

			p.economyHandler.HandleItemPickup(e, tick, gameTime.Seconds(), p.currentRound, playerClanName)
		})

		p.demoParser.RegisterEventHandler(func(e events.ItemDrop) {
			if !p.hasPositiveRoundContext() {
				return
			}

			tick := p.demoParser.CurrentFrame()
			gameTime := p.demoParser.CurrentTime()

			playerClanName := ""
			if e.Player != nil {
				playerClanName = p.getClanName(e.Player.Team)
			}

			p.economyHandler.HandleItemDrop(e, tick, gameTime.Seconds(), p.currentRound, playerClanName)
		})

		p.demoParser.RegisterEventHandler(func(e events.ItemEquip) {
			if !p.hasPositiveRoundContext() {
				return
			}

			tick := p.demoParser.CurrentFrame()
			gameTime := p.demoParser.CurrentTime()

			playerClanName := ""
			if e.Player != nil {
				playerClanName = p.getClanName(e.Player.Team)
			}

			p.economyHandler.HandleItemEquip(e, tick, gameTime.Seconds(), p.currentRound, playerClanName)
		})
	}

	// Game flow events (conditional based on flag)
	if p.enableGameFlowEvents {
		p.demoParser.RegisterEventHandler(func(e events.GamePhaseChanged) {
			tick := p.demoParser.CurrentFrame()
			gameTime := p.demoParser.CurrentTime()

			p.gameFlowHandler.HandleGamePhaseChanged(e, tick, gameTime.Seconds())
		})

		p.demoParser.RegisterEventHandler(func(e events.TeamSideSwitch) {
			tick := p.demoParser.CurrentFrame()
			gameTime := p.demoParser.CurrentTime()

			p.gameFlowHandler.HandleTeamSideSwitch(e, tick, gameTime.Seconds(), p.currentRound)
		})

	}

	// Freeze time changed events are always captured because freeze end snapshots depend on them.
	p.demoParser.RegisterEventHandler(func(e events.RoundFreezetimeChanged) {
		if !p.hasPositiveRoundContext() {
			return
		}

		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()

		p.freezeTimeChangedHandler.HandleRoundFreezetimeChanged(e, tick, gameTime.Seconds())
		if label, ok := freezeTimeSnapshotLabel(e.OldIsFreezetime, e.NewIsFreezetime); ok {
			eventID := p.captureEventSnapshot(tick, label.eventType, label.eventSubtype, label.sourceTable)
			p.freezeTimeChangedHandler.SetLastEventID(eventID)
		}
	})

	// Grenade events
	p.demoParser.RegisterEventHandler(func(e events.GrenadeProjectileThrow) {
		if !p.hasPositiveRoundContext() {
			return
		}

		tick := p.demoParser.CurrentFrame()
		gameTime := p.demoParser.CurrentTime()
		roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

		throwerClanName := ""
		if e.Projectile != nil && e.Projectile.Owner != nil {
			throwerClanName = p.getClanName(e.Projectile.Owner.Team)
		}

		p.grenadeHandler.HandleGrenadeProjectileThrow(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, throwerClanName)
	})

	p.demoParser.RegisterEventHandler(func(e events.GrenadeProjectileDestroy) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleGrenadeProjectileDestroy(e, tick)
	})

	// HE Grenade explosion
	p.demoParser.RegisterEventHandler(func(e events.HeExplode) {
		tick := p.demoParser.CurrentFrame()
		position := models.Position{X: e.Position.X, Y: e.Position.Y, Z: e.Position.Z}
		p.grenadeHandler.HandleExplosion(e.GrenadeEvent.GrenadeEntityID, position, tick)
		eventID := p.captureEventSnapshot(tick, "grenade_event", "he_explode", "grenade_events")
		p.grenadeHandler.SetEventIDByEntityID(e.GrenadeEvent.GrenadeEntityID, eventID)
	})

	// Flashbang explosion
	p.demoParser.RegisterEventHandler(func(e events.FlashExplode) {
		tick := p.demoParser.CurrentFrame()
		position := models.Position{X: e.Position.X, Y: e.Position.Y, Z: e.Position.Z}
		p.grenadeHandler.HandleExplosion(e.GrenadeEvent.GrenadeEntityID, position, tick)
		eventID := p.captureEventSnapshot(tick, "grenade_event", "flash_explode", "grenade_events")
		p.grenadeHandler.SetEventIDByEntityID(e.GrenadeEvent.GrenadeEntityID, eventID)
		if p.flashEventIDsByEntity == nil {
			p.flashEventIDsByEntity = make(map[int]string)
		}
		p.flashEventIDsByEntity[e.GrenadeEvent.GrenadeEntityID] = eventID
	})

	// Smoke grenade start (bloom)
	p.demoParser.RegisterEventHandler(func(e events.SmokeStart) {
		tick := p.demoParser.CurrentFrame()
		position := models.Position{X: e.Position.X, Y: e.Position.Y, Z: e.Position.Z}
		p.grenadeHandler.HandleExplosion(e.GrenadeEvent.GrenadeEntityID, position, tick)
		p.grenadeHandler.HandleEffectStart(e.GrenadeEvent.GrenadeEntityID, tick)
		eventID := p.captureEventSnapshot(tick, "grenade_event", "smoke_start", "grenade_events")
		p.grenadeHandler.SetEventIDByEntityID(e.GrenadeEvent.GrenadeEntityID, eventID)
	})

	// Smoke grenade expired (dissipated)
	p.demoParser.RegisterEventHandler(func(e events.SmokeExpired) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleEffectEnd(e.GrenadeEvent.GrenadeEntityID, tick)
	})

	// Molotov/Incendiary start (fire ignites)
	p.demoParser.RegisterEventHandler(func(e events.InfernoStart) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleInfernoEffect(e.Inferno, tick, true)
		eventID := p.captureEventSnapshot(tick, "grenade_event", "inferno_start", "grenade_events")
		attached := false
		if e.Inferno != nil && e.Inferno.Entity != nil {
			attached = p.grenadeHandler.SetEventIDByEntityID(e.Inferno.Entity.ID(), eventID)
		}
		if !attached {
			p.grenadeHandler.SetEventIDByOnlyRecentFireGrenade(eventID)
		}
	})

	// Molotov/Incendiary expired (fire extinguished)
	p.demoParser.RegisterEventHandler(func(e events.InfernoExpired) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleInfernoEffect(e.Inferno, tick, false)
	})

	// Fire grenade start (game event)
	p.demoParser.RegisterEventHandler(func(e events.FireGrenadeStart) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleFireGrenadeStart(e.GrenadeEntityID, tick)
		eventID := p.captureEventSnapshot(tick, "grenade_event", "inferno_start", "grenade_events")
		if !p.grenadeHandler.SetEventIDByEntityID(e.GrenadeEntityID, eventID) {
			p.grenadeHandler.SetEventIDByOnlyRecentFireGrenade(eventID)
		}
	})

	// Fire grenade expired (game event)
	p.demoParser.RegisterEventHandler(func(e events.FireGrenadeExpired) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleFireGrenadeExpired(e.GrenadeEntityID, tick)
	})

	// Decoy grenade start
	p.demoParser.RegisterEventHandler(func(e events.DecoyStart) {
		tick := p.demoParser.CurrentFrame()
		position := models.Position{X: e.Position.X, Y: e.Position.Y, Z: e.Position.Z}
		p.grenadeHandler.HandleExplosion(e.GrenadeEvent.GrenadeEntityID, position, tick)
		p.grenadeHandler.HandleEffectStart(e.GrenadeEvent.GrenadeEntityID, tick)
		eventID := p.captureEventSnapshot(tick, "grenade_event", "decoy_start", "grenade_events")
		p.grenadeHandler.SetEventIDByEntityID(e.GrenadeEvent.GrenadeEntityID, eventID)
	})

	// Decoy grenade expired
	p.demoParser.RegisterEventHandler(func(e events.DecoyExpired) {
		tick := p.demoParser.CurrentFrame()
		p.grenadeHandler.HandleEffectEnd(e.GrenadeEvent.GrenadeEntityID, tick)
		label := grenadeDecoyEndSnapshotLabel()
		p.captureEventSnapshot(tick, label.eventType, label.eventSubtype, label.sourceTable)
	})

	// Weapon fire events (conditional based on flag)
	if p.enableWeaponFires {
		p.demoParser.RegisterEventHandler(func(e events.WeaponFire) {
			if !p.hasPositiveRoundContext() {
				return
			}

			tick := p.demoParser.CurrentFrame()
			gameTime := p.demoParser.CurrentTime()
			roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

			shooterClanName := ""
			if e.Shooter != nil {
				shooterClanName = p.getClanName(e.Shooter.Team)
			}

			p.weaponFireHandler.HandleWeaponFire(e, tick, gameTime.Seconds(), roundTime, isBombPlanted, p.currentBombPlantTick, bombTimeRemaining, bombTimeSincePlant, shooterClanName)
		})
	}
}

// resolveRoundStartCount reads m_pGameRules.m_nRoundStartCount from the game rules entity.
// This counter increments every time a round starts, including round replays, so it can be
// used downstream to distinguish real round instances from aborted replays.
func resolveRoundStartCount(gs dem.GameState) int {
	if gs == nil {
		return 0
	}
	rules := gs.Rules()
	if rules == nil {
		return 0
	}
	entity := rules.Entity()
	if entity == nil {
		return 0
	}
	prop := entity.Property("m_pGameRules.m_nRoundStartCount")
	if prop == nil {
		return 0
	}
	return propertyValueToInt(prop.Value())
}

// propertyValueToInt safely converts a sendtables.PropertyValue to int, handling
// the common integer backing types without panicking.
func propertyValueToInt(v st.PropertyValue) int {
	switch val := v.Any.(type) {
	case int:
		return val
	case int8:
		return int(val)
	case int16:
		return int(val)
	case int32:
		return int(val)
	case int64:
		return int(val)
	case uint:
		return int(val)
	case uint8:
		return int(val)
	case uint16:
		return int(val)
	case uint32:
		return int(val)
	case uint64:
		return int(val)
	case float32:
		return int(val)
	case float64:
		return int(val)
	default:
		return 0
	}
}

func (p *BronzeParser) resolveBombDurationSeconds() float64 {
	if p.bombClock != nil {
		if duration, ok := p.bombClock.Duration(); ok && duration > 0 {
			return duration.Seconds()
		}
	}

	if p.demoParser != nil {
		if gs := p.demoParser.GameState(); gs != nil {
			if rules := gs.Rules(); rules != nil {
				if bombTime, err := rules.BombTime(); err == nil && bombTime > 0 {
					return bombTime.Seconds()
				}
			}
		}
	}

	return 40
}

// resolveClockContext resolves timing information from clock objects
func (p *BronzeParser) resolveClockContext() (roundTime float64, isBombPlanted bool, bombTimeRemaining *float64, bombTimeSincePlant *float64) {
	// Get round time from round clock
	_, roundDuration, roundValid, _ := p.roundClock.ElapsedFromFreezeEndOrStart()
	if roundValid {
		roundTime = roundDuration.Seconds()
	} else {
		roundTime = p.demoParser.CurrentTime().Seconds()
		if roundTime <= 0 {
			roundTime = 0
		}
	}

	// Get bomb timing from plant round-time snapshot when available
	if p.currentBombPlantRoundTime != nil && p.currentBombDurationSeconds > 0 {
		elapsed := roundTime - *p.currentBombPlantRoundTime
		if elapsed < 0 {
			elapsed = 0
		}
		remaining := p.currentBombDurationSeconds - elapsed
		if remaining < 0 {
			remaining = 0
		}
		isBombPlanted = true
		bombTimeSincePlant = &elapsed
		bombTimeRemaining = &remaining
	} else if p.bombClock != nil {
		// Fallback to bomb clock if plant round time is unavailable
		bombRemaining, bombRemainingValid := p.bombClock.TimeRemaining()
		bombElapsed, bombElapsedValid := p.bombClock.TimeSincePlant()

		if bombRemainingValid && bombElapsedValid {
			isBombPlanted = true
			val1 := bombRemaining.Seconds()
			bombTimeRemaining = &val1
			val2 := bombElapsed.Seconds()
			bombTimeSincePlant = &val2
		} else {
			isBombPlanted = false
			bombTimeRemaining = nil
			bombTimeSincePlant = nil
		}
	} else {
		isBombPlanted = false
		bombTimeRemaining = nil
		bombTimeSincePlant = nil
	}

	return roundTime, isBombPlanted, bombTimeRemaining, bombTimeSincePlant
}

// handleFrameTick handles tick events for state sampling
func (p *BronzeParser) handleFrameTick(e events.FrameDone) {
	tick := p.demoParser.CurrentFrame()

	// Update total ticks
	if tick > p.totalTicks {
		p.totalTicks = tick
	}

	// Track inferno lifetime based on GameState.Infernos() appearance/disappearance.
	if p.grenadeHandler != nil {
		if gs := p.demoParser.GameState(); gs != nil {
			p.grenadeHandler.HandleInfernoSnapshot(gs.Infernos(), tick)
		}
	}

	// Check if we should sample this tick
	if tick%p.samplingRate == 0 && tick != p.lastSampledTick {
		p.sampledTicks++
		p.lastSampledTick = tick

		// Record player and team states
		if p.enablePlayerStates {
			p.recordPlayerStates(tick)
		}
		if p.enableTeamStates {
			p.recordTeamStates(tick)
		}
	}
}

func (p *BronzeParser) hasPositiveRoundContext() bool {
	return p.currentRound > 0
}

// recordPlayerStates captures current player states
func (p *BronzeParser) recordPlayerStates(tick int) {
	if !p.hasPositiveRoundContext() {
		return
	}

	gs := p.demoParser.GameState()
	if gs == nil {
		return
	}

	gameTime := p.demoParser.CurrentTime().Seconds()

	players := append([]*common.Player(nil), gs.Participants().Playing()...)
	sort.SliceStable(players, func(i, j int) bool {
		if players[i] == nil {
			return false
		}
		if players[j] == nil {
			return true
		}
		if players[i].SteamID64 != players[j].SteamID64 {
			return players[i].SteamID64 < players[j].SteamID64
		}
		return players[i].Name < players[j].Name
	})

	for _, player := range players {
		if player == nil {
			continue
		}

		// Get player position
		pos := player.Position()

		// Get equipment value from demoinfocs
		equipmentValue := player.EquipmentValueCurrent()
		activeWeapon := ""
		if player.ActiveWeapon() != nil {
			activeWeapon = player.ActiveWeapon().String()
		}

		// Extract raw weapons for inventory
		rawWeapons := player.Weapons()

		// Determine armor type
		armorType := "None"
		if player.Armor() > 0 {
			if player.HasHelmet() {
				armorType = "Kevlar_helm"
			} else {
				armorType = "Kevlar"
			}
		}

		state := models.PlayerState{
			Tick:           tick,
			MatchID:        p.matchID,
			RoundNum:       p.currentRound,
			GameTime:       gameTime,
			SteamID64:      player.SteamID64,
			Name:           player.Name,
			Team:           player.Team,
			ClanName:       getPlayerClanName(player),
			LastPlaceName:  strings.TrimSpace(player.LastPlaceName()),
			Position:       models.Position{X: pos.X, Y: pos.Y, Z: pos.Z},
			ViewX:          player.ViewDirectionX(),
			ViewY:          player.ViewDirectionY(),
			Health:         player.Health(),
			Armor:          player.Armor(),
			ArmorType:      armorType,
			HasHelmet:      player.HasHelmet(),
			HasDefuseKit:   player.HasDefuseKit(),
			Money:          player.Money(),
			EquipmentValue: equipmentValue,
			ActiveWeapon:   activeWeapon,
			IsAlive:        player.IsAlive(),
			IsDucking:      player.IsDucking(),
			IsScoped:       player.IsScoped(),
			IsWalking:      player.IsWalking(),
			IsDefusing:     player.IsDefusing,
			IsPlanting:     player.IsPlanting,
			Inventory: models.PlayerInventory{
				HasDefuse: player.HasDefuseKit(),
				Weapons:   bronze_handlers.ConvertRawWeapons(rawWeapons),
			},
		}

		p.playerStates = append(p.playerStates, state)
	}
}

// recordTeamStates captures current team states
func (p *BronzeParser) recordTeamStates(tick int) {
	if !p.hasPositiveRoundContext() {
		return
	}

	gs := p.demoParser.GameState()
	if gs == nil {
		return
	}

	gameTime := p.demoParser.CurrentTime().Seconds()
	var roundFromStart *float64
	var roundFromFreezeEnd *float64
	var roundSource *string
	if p.roundClock != nil {
		if _, dur, ok := p.roundClock.ElapsedFromStart(); ok {
			val := dur.Seconds()
			roundFromStart = &val
		}
		if _, dur, ok, src := p.roundClock.ElapsedFromFreezeEndOrStart(); ok {
			val := dur.Seconds()
			roundFromFreezeEnd = &val
			roundSource = &src
		}
	}

	// Record CT team state
	if ctTeam := gs.TeamCounterTerrorists(); ctTeam != nil {
		ctState := models.TeamState{
			Tick:                         tick,
			MatchID:                      p.matchID,
			RoundNum:                     p.currentRound,
			RoundStartTick:               p.roundStartTick,
			GameTime:                     gameTime,
			RoundTimeFromFreezeStart:     roundFromStart,
			RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
			RoundTimeFromFreezeEndSource: roundSource,
			Team:                         common.Team(3), // CT
			Score:                        ctTeam.Score(),
			Money:                        sumPlayerMoney(ctTeam.Members()),
			EquipmentValue:               calculateEquipmentValue(ctTeam.Members()),
			ClanName:                     ctTeam.ClanName(),
			AlivePlayers:                 countAlivePlayers(ctTeam.Members()),
		}
		p.teamStates = append(p.teamStates, ctState)
	}

	// Record T team state
	if tTeam := gs.TeamTerrorists(); tTeam != nil {
		tState := models.TeamState{
			Tick:                         tick,
			MatchID:                      p.matchID,
			RoundNum:                     p.currentRound,
			RoundStartTick:               p.roundStartTick,
			GameTime:                     gameTime,
			RoundTimeFromFreezeStart:     roundFromStart,
			RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
			RoundTimeFromFreezeEndSource: roundSource,
			Team:                         common.Team(2), // T
			Score:                        tTeam.Score(),
			Money:                        sumPlayerMoney(tTeam.Members()),
			EquipmentValue:               calculateEquipmentValue(tTeam.Members()),
			ClanName:                     tTeam.ClanName(),
			AlivePlayers:                 countAlivePlayers(tTeam.Members()),
		}
		p.teamStates = append(p.teamStates, tState)
	}
}

// generateMatchMetadata creates metadata from game state
func (p *BronzeParser) generateMatchMetadata() {
	gs := p.demoParser.GameState()
	if gs == nil {
		return
	}

	p.metadata = &models.MatchMetadata{
		MatchID:  p.matchID,
		MapName:  "unknown", // TODO: Extract map name from demo (v5 doesn't expose header)
		Date:     time.Now(),
		TickRate: p.demoParser.TickRate(),
		Duration: int(p.totalTicks),
	}

	// Get CT team info
	if ctTeam := gs.TeamCounterTerrorists(); ctTeam != nil {
		p.metadata.TeamCT.Name = ctTeam.ClanName()
		p.metadata.ScoreCT = ctTeam.Score()

		for _, player := range ctTeam.Members() {
			if player != nil {
				p.metadata.TeamCT.Players = append(p.metadata.TeamCT.Players, player.Name)
			}
		}
		sort.Strings(p.metadata.TeamCT.Players)
	}

	// Get T team info
	if tTeam := gs.TeamTerrorists(); tTeam != nil {
		p.metadata.TeamT.Name = tTeam.ClanName()
		p.metadata.ScoreT = tTeam.Score()

		for _, player := range tTeam.Members() {
			if player != nil {
				p.metadata.TeamT.Players = append(p.metadata.TeamT.Players, player.Name)
			}
		}
		sort.Strings(p.metadata.TeamT.Players)
	}
}

// Helper functions
func teamToString(team common.Team) string {
	switch team {
	case common.TeamTerrorists:
		return "T"
	case common.TeamCounterTerrorists:
		return "CT"
	case common.TeamSpectators:
		return "Spectator"
	default:
		return "Unassigned"
	}
}

func countAlivePlayers(players []*common.Player) int {
	count := 0
	for _, p := range players {
		if p != nil && p.IsAlive() {
			count++
		}
	}
	return count
}

func sumPlayerMoney(players []*common.Player) int {
	total := 0
	for _, p := range players {
		if p != nil {
			total += p.Money()
		}
	}
	return total
}

func calculateEquipmentValue(players []*common.Player) int {
	total := 0
	for _, p := range players {
		if p != nil && p.IsAlive() {
			total += p.EquipmentValueCurrent()
		}
	}
	return total
}

// getClanName returns the clan name for a player's team using the game state
func (p *BronzeParser) getClanName(team common.Team) string {
	gs := p.demoParser.GameState()
	if gs == nil {
		return ""
	}

	switch team {
	case common.TeamCounterTerrorists:
		if ctTeam := gs.TeamCounterTerrorists(); ctTeam != nil {
			return ctTeam.ClanName()
		}
	case common.TeamTerrorists:
		if tTeam := gs.TeamTerrorists(); tTeam != nil {
			return tTeam.ClanName()
		}
	}

	return ""
}

// getPlayerClanName safely retrieves the clan name from a player's TeamState
// In demoinfocs v5, clan name is accessed through player.TeamState.ClanName()
func getPlayerClanName(player *common.Player) string {
	if player == nil {
		return ""
	}
	if player.TeamState != nil {
		return player.TeamState.ClanName()
	}
	return ""
}

// SaveEvents saves all captured events using configured writers (JSON and/or Parquet)
func (p *BronzeParser) SaveEvents() error {
	startTime := time.Now()
	p.manifestFiles = nil
	fmt.Printf("\n💾 Saving bronze layer data...\n")

	// Save bomb events
	if err := p.saveData("bomb_events", p.bombHandler.GetEvents()); err != nil {
		return fmt.Errorf("failed to save bomb events: %w", err)
	}

	// Save damage events
	if err := p.saveData("damage_events", p.damageHandler.GetEvents()); err != nil {
		return fmt.Errorf("failed to save damage events: %w", err)
	}

	// Save kill events
	if err := p.saveData("kill_events", p.killHandler.GetEvents()); err != nil {
		return fmt.Errorf("failed to save kill events: %w", err)
	}

	// Save flash events
	if err := p.saveData("flash_events", p.flashHandler.GetEvents()); err != nil {
		return fmt.Errorf("failed to save flash events: %w", err)
	}

	// Save round events
	if err := p.saveData("round_events", p.roundHandler.GetEvents()); err != nil {
		return fmt.Errorf("failed to save round events: %w", err)
	}

	// Save economy events (if enabled)
	if p.enableEconomyEvents {
		if err := p.saveData("economy_events", p.economyHandler.GetEvents()); err != nil {
			return fmt.Errorf("failed to save economy events: %w", err)
		}
	}

	// Save game flow events (if enabled)
	if p.enableGameFlowEvents {
		if err := p.saveData("game_flow_events", p.gameFlowHandler.GetEvents()); err != nil {
			return fmt.Errorf("failed to save game flow events: %w", err)
		}
	}

	// Save freeze time changed events
	if p.freezeTimeChangedHandler != nil {
		if err := p.saveData("freeze_time_changed_events", p.freezeTimeChangedHandler.GetEvents()); err != nil {
			return fmt.Errorf("failed to save freeze time changed events: %w", err)
		}
	}

	// Save grenade events (always enabled)
	if err := p.saveData("grenade_events", p.grenadeHandler.GetEvents()); err != nil {
		return fmt.Errorf("failed to save grenade events: %w", err)
	}

	// Save weapon fire events (if enabled)
	if p.enableWeaponFires {
		if err := p.saveData("weapon_fire_events", p.weaponFireHandler.GetEvents()); err != nil {
			return fmt.Errorf("failed to save weapon fire events: %w", err)
		}
	}

	// Save player states
	if p.enablePlayerStates && len(p.playerStates) > 0 {
		if err := p.saveData("player_states", p.playerStates); err != nil {
			return fmt.Errorf("failed to save player states: %w", err)
		}
	}

	// Save team states
	if p.enableTeamStates && len(p.teamStates) > 0 {
		if err := p.saveData("team_states", p.teamStates); err != nil {
			return fmt.Errorf("failed to save team states: %w", err)
		}
	}

	if err := p.saveData("event_index", p.eventIndex); err != nil {
		return fmt.Errorf("failed to save event index: %w", err)
	}

	if err := p.saveData("player_event_states", p.playerEventStates); err != nil {
		return fmt.Errorf("failed to save player event states: %w", err)
	}

	if err := p.saveData("team_event_states", p.teamEventStates); err != nil {
		return fmt.Errorf("failed to save team event states: %w", err)
	}

	// DEPRECATED: Now using freezeTimeChangedHandler instead
	// Save freeze time end team states
	// if err := p.saveData("freeze_time_end_team_states", p.freezeTimeEndHandler.GetEvents()); err != nil {
	// 	return fmt.Errorf("failed to save freeze time end team states: %w", err)
	// }

	// Save metadata
	if p.metadata != nil {
		if err := p.saveData("match_metadata", p.metadata); err != nil {
			return fmt.Errorf("failed to save metadata: %w", err)
		}
	}

	if err := p.writeParserManifest(startTime, time.Now()); err != nil {
		return err
	}

	return nil
}

// saveData saves data using configured writers (JSON and/or Parquet)
func (p *BronzeParser) saveData(baseName string, data interface{}) error {
	var errors []error

	// Save as JSON if JSON writer is configured
	if p.jsonWriter != nil {
		filename := baseName + ".json"
		if err := p.saveJSON(filename, data); err != nil {
			errors = append(errors, fmt.Errorf("JSON: %w", err))
		} else if err := p.recordManifestFile(baseName, filename, "json", data); err != nil {
			errors = append(errors, fmt.Errorf("JSON manifest: %w", err))
		} else if p.verbose {
			fmt.Printf("   ✅ Saved %s (%d records)\n", filename, getSliceLength(data))
		}
	}

	// Save as Parquet if Parquet writer is configured
	if p.parquetWriter != nil {
		filename := baseName + ".parquet"
		if err := p.saveParquet(filename, data); err != nil {
			errors = append(errors, fmt.Errorf("Parquet: %w", err))
		} else if err := p.recordManifestFile(baseName, filename, "parquet", data); err != nil {
			errors = append(errors, fmt.Errorf("Parquet manifest: %w", err))
		} else if p.verbose {
			fmt.Printf("   ✅ Saved %s (%d records)\n", filename, getSliceLength(data))
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("errors saving data: %v", errors)
	}

	return nil
}

// saveJSON saves data to a JSON file
func (p *BronzeParser) saveJSON(filename string, data interface{}) error {
	filePath := filepath.Join(p.outputDir, filename)
	file, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	if p.prettyPrint {
		encoder.SetIndent("", "  ")
	}

	if err := encoder.Encode(data); err != nil {
		return err
	}

	return nil
}

// saveParquet saves data to a Parquet file
func (p *BronzeParser) saveParquet(filename string, data interface{}) error {
	filePath := filepath.Join(p.outputDir, filename)

	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(filePath), 0755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	// Create file
	file, err := os.Create(filePath)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}
	defer file.Close()

	// Write data using parquet writer based on type
	if err := p.writeParquetByType(file, data); err != nil {
		return fmt.Errorf("failed to write parquet data for %s: %w", filename, err)
	}

	return nil
}

// writeParquetByType writes data to Parquet file based on type using xitongsys/parquet-go
func (p *BronzeParser) writeParquetByType(file *os.File, data interface{}) error {
	// Get the file path from the file
	filename := file.Name()

	// Close the file since xitongsys will open it directly
	file.Close()

	// Get compression codec
	compression := parquet.CompressionCodec_SNAPPY // Default
	if p.parquetWriter != nil {
		compression = p.parquetWriter.CompressionType
	}

	// Use type switch to write the appropriate type
	switch v := data.(type) {
	case []models.BombEventBronze:
		return writeXitongParquetData("bomb_events", filename, models.MapBombEventsToParquetRows(v), compression)
	case []models.DamageEventBronze:
		return writeXitongParquetData("damage_events", filename, models.MapDamageEventsToParquetRows(v), compression)
	case []models.KillEventBronze:
		return writeXitongParquetData("kill_events", filename, models.MapKillEventsToParquetRows(v), compression)
	case []models.FlashEventBronze:
		return writeXitongParquetData("flash_events", filename, models.MapFlashEventsToParquetRows(v), compression)
	case []models.RoundEventBronze:
		return writeXitongParquetData("round_events", filename, models.MapRoundEventsToParquetRows(v), compression)
	case []models.EconomyEventBronze:
		return writeXitongParquetData("economy_events", filename, models.MapEconomyEventsToParquetRows(v), compression)
	case []models.GameFlowEventBronze:
		return writeXitongParquetData("game_flow_events", filename, models.MapGameFlowEventsToParquetRows(v), compression)
	case []models.GrenadeEventBronze:
		return writeXitongParquetData("grenade_events", filename, models.MapGrenadeEventsToParquetRows(v), compression)
	case []models.WeaponFireEventBronze:
		return writeXitongParquetData("weapon_fire_events", filename, models.MapWeaponFireEventsToParquetRows(v), compression)
	case []models.PlayerState:
		return writeXitongParquetData("player_states", filename, models.MapPlayerStatesToParquetRows(v), compression)
	case []models.PlayerEventState:
		return writeXitongParquetData("player_event_states", filename, models.MapPlayerEventStatesToParquetRows(v), compression)
	case []models.TeamState:
		return writeXitongParquetData("team_states", filename, models.MapTeamStatesToParquetRows(v), compression)
	case []models.TeamEventState:
		return writeXitongParquetData("team_event_states", filename, models.MapTeamEventStatesToParquetRows(v), compression)
	// DEPRECATED: Now using FreezeTimeChangedBronze instead
	// case []models.FreezeTimeEndTeamStateBronze:
	// 	return writeXitongParquetData(filename, v, compression)
	case []models.FreezeTimeChangedBronze:
		return writeXitongParquetData("freeze_time_changed_events", filename, models.MapFreezeTimeChangedEventsToParquetRows(v), compression)
	case []models.EventIndex:
		return writeXitongParquetData("event_index", filename, models.MapEventIndexToParquetRows(v), compression)
	case *models.MatchMetadata:
		return writeXitongParquetData("match_metadata", filename, models.MapMatchMetadataToParquetRows(v), compression)
	default:
		return fmt.Errorf("unsupported data type for parquet: %T", data)
	}
}

// writeXitongParquetData is a helper function for xitongsys parquet writer
func writeXitongParquetData[T any](tableName string, filename string, data []T, compression parquet.CompressionCodec) (writeErr error) {
	if len(data) == 0 {
		return nil
	}

	defer func() {
		if recovered := recover(); recovered != nil {
			writeErr = fmt.Errorf(
				"panic while writing parquet table %s to %s: %v\n%s",
				tableName,
				filename,
				recovered,
				string(debug.Stack()),
			)
		}
	}()

	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	fw, err := local.NewLocalFileWriter(filename)
	if err != nil {
		return fmt.Errorf("failed to create file writer for table %s: %w", tableName, err)
	}
	defer fw.Close()

	pw, err := writer.NewParquetWriter(fw, new(T), 4)
	if err != nil {
		return fmt.Errorf("failed to create parquet writer for table %s: %w", tableName, err)
	}

	pw.CompressionType = compression

	for _, item := range data {
		if err := pw.Write(item); err != nil {
			pw.WriteStop()
			return fmt.Errorf("failed to write record for table %s: %w", tableName, err)
		}
	}

	if err := pw.WriteStop(); err != nil {
		return fmt.Errorf("failed to stop writer for table %s: %w", tableName, err)
	}

	return nil
}

// generateMatchID generates a match ID from demo file path
func generateMatchID(demoPath string) string {
	// Extract filename without extension
	filename := filepath.Base(demoPath)
	matchID := filename[:len(filename)-len(filepath.Ext(filename))]

	// Add timestamp to ensure uniqueness
	timestamp := time.Now().Format("20060102_150405")
	return fmt.Sprintf("%s_%s", matchID, timestamp)
}

func isUnexpectedEOF(err error) bool {
	if err == nil {
		return false
	}
	errMsg := err.Error()
	return strings.Contains(errMsg, "ErrUnexpectedEndOfDemo") ||
		strings.Contains(errMsg, "demo stream ended unexpectedly") ||
		strings.Contains(errMsg, "unexpected EOF")
}

// getSliceLength returns the length of a slice or 0 if nil
func getSliceLength(data interface{}) int {
	return recordCount(data)
}
