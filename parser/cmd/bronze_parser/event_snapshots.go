package main

import (
	"fmt"
	"strings"

	"github.com/Tensorlord/fraglake/parser/internal/bronze_handlers"
	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
)

type eventSnapshotLabel struct {
	eventType         string
	eventSubtype      string
	sourceTable       string
	attachToSourceRow bool
}

func freezeTimeSnapshotLabel(oldIsFreezetime, newIsFreezetime bool) (eventSnapshotLabel, bool) {
	if newIsFreezetime && !oldIsFreezetime {
		return eventSnapshotLabel{
			eventType:         "freeze_time_start",
			eventSubtype:      "freeze_time_start",
			sourceTable:       "freeze_time_changed_events",
			attachToSourceRow: true,
		}, true
	}

	if !newIsFreezetime && oldIsFreezetime {
		return eventSnapshotLabel{
			eventType:         "freeze_time_end",
			eventSubtype:      "freeze_time_end",
			sourceTable:       "freeze_time_changed_events",
			attachToSourceRow: true,
		}, true
	}

	return eventSnapshotLabel{}, false
}

func grenadeDecoyEndSnapshotLabel() eventSnapshotLabel {
	return grenadeEventIndexOnlySnapshotLabel("decoy_end")
}

func grenadeEventIndexOnlySnapshotLabel(eventSubtype string) eventSnapshotLabel {
	return eventSnapshotLabel{
		eventType:         "grenade_event",
		eventSubtype:      eventSubtype,
		sourceTable:       "grenade_events",
		attachToSourceRow: false,
	}
}

func (p *BronzeParser) nextEventID(tick int, eventType string) string {
	if p.eventOrdinals == nil {
		p.eventOrdinals = make(map[string]int)
	}
	key := fmt.Sprintf("%d:%s", tick, eventType)
	p.eventOrdinals[key]++
	ordinal := p.eventOrdinals[key]
	return fmt.Sprintf("%s:%d:%d:%s:%d", p.matchID, p.currentRound, tick, eventType, ordinal)
}

func (p *BronzeParser) captureEventSnapshot(tick int, eventType, eventSubtype, sourceTable string) string {
	return p.captureEventSnapshotWithOptions(tick, eventType, eventSubtype, sourceTable, true, true)
}

func (p *BronzeParser) captureEventSnapshotWithOptions(tick int, eventType, eventSubtype, sourceTable string, includePlayers, includeTeams bool) string {
	gs := p.demoParser.GameState()
	if gs == nil {
		return ""
	}

	eventID := p.nextEventID(tick, eventType)
	gameTime := p.demoParser.CurrentTime().Seconds()
	roundFromStart, roundFromFreezeEnd, roundSource := p.currentTeamStateTiming()
	_, isBombPlanted, bombTimeRemaining, bombTimeSincePlant := p.resolveClockContext()

	var bombPlantTick *int
	if p.currentBombPlantTick > 0 {
		plantTick := p.currentBombPlantTick
		bombPlantTick = &plantTick
	}

	p.eventIndex = append(p.eventIndex, models.EventIndex{
		EventID:                      eventID,
		MatchID:                      p.matchID,
		RoundNum:                     p.currentRound,
		Tick:                         tick,
		GameTime:                     gameTime,
		RoundStartTick:               p.roundStartTick,
		RoundTimeFromFreezeStart:     roundFromStart,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		IsBombPlanted:                isBombPlanted,
		BombPlantTick:                bombPlantTick,
		BombTimeRemaining:            bombTimeRemaining,
		BombTimeSincePlant:           bombTimeSincePlant,
		EventType:                    eventType,
		EventSubtype:                 eventSubtype,
		SourceTable:                  sourceTable,
	})

	if includePlayers {
		playerRoundFromFreezeEnd, playerRoundSource := p.currentPlayerStateTiming()
		for _, player := range gs.Participants().Playing() {
			if player == nil {
				continue
			}

			state := p.buildPlayerState(player, tick, gameTime, playerRoundFromFreezeEnd, playerRoundSource)
			p.playerEventStates = append(p.playerEventStates, models.PlayerEventState{
				EventID:                      eventID,
				EventType:                    eventType,
				EventSubtype:                 eventSubtype,
				SourceTable:                  sourceTable,
				Tick:                         state.Tick,
				GameTime:                     state.GameTime,
				MatchID:                      state.MatchID,
				RoundNum:                     state.RoundNum,
				RoundTimeFromFreezeEnd:       state.RoundTimeFromFreezeEnd,
				RoundTimeFromFreezeEndSource: state.RoundTimeFromFreezeEndSource,
				Interpolated:                 state.Interpolated,
				SteamID64:                    state.SteamID64,
				Name:                         state.Name,
				Team:                         state.Team,
				ClanName:                     state.ClanName,
				LastPlaceName:                state.LastPlaceName,
				Position:                     state.Position,
				ViewX:                        state.ViewX,
				ViewY:                        state.ViewY,
				Health:                       state.Health,
				Armor:                        state.Armor,
				ArmorType:                    state.ArmorType,
				HasHelmet:                    state.HasHelmet,
				HasDefuseKit:                 state.HasDefuseKit,
				Money:                        state.Money,
				EquipmentValue:               state.EquipmentValue,
				ActiveWeapon:                 state.ActiveWeapon,
				IsAlive:                      state.IsAlive,
				IsDucking:                    state.IsDucking,
				IsScoped:                     state.IsScoped,
				IsWalking:                    state.IsWalking,
				IsDefusing:                   state.IsDefusing,
				IsPlanting:                   state.IsPlanting,
				Inventory:                    state.Inventory,
			})
		}
	}

	if includeTeams {
		if ctTeam := gs.TeamCounterTerrorists(); ctTeam != nil {
			state := p.buildTeamState(ctTeam, common.TeamCounterTerrorists, tick, gameTime, roundFromStart, roundFromFreezeEnd, roundSource)
			p.teamEventStates = append(p.teamEventStates, toTeamEventState(state, eventID, eventType, eventSubtype, sourceTable))
		}
		if tTeam := gs.TeamTerrorists(); tTeam != nil {
			state := p.buildTeamState(tTeam, common.TeamTerrorists, tick, gameTime, roundFromStart, roundFromFreezeEnd, roundSource)
			p.teamEventStates = append(p.teamEventStates, toTeamEventState(state, eventID, eventType, eventSubtype, sourceTable))
		}
	}

	return eventID
}

func (p *BronzeParser) currentPlayerStateTiming() (float64, string) {
	roundFromFreezeEnd := 0.0
	roundSource := ""
	if p.roundClock != nil {
		if _, dur, ok, src := p.roundClock.ElapsedFromFreezeEndOrStart(); ok {
			roundFromFreezeEnd = dur.Seconds()
			roundSource = src
		}
	}
	return roundFromFreezeEnd, roundSource
}

func (p *BronzeParser) currentTeamStateTiming() (*float64, *float64, *string) {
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
	return roundFromStart, roundFromFreezeEnd, roundSource
}

func (p *BronzeParser) buildPlayerState(player *common.Player, tick int, gameTime float64, roundFromFreezeEnd float64, roundSource string) models.PlayerState {
	pos := player.Position()
	equipmentValue := player.EquipmentValueCurrent()
	activeWeapon := ""
	if player.ActiveWeapon() != nil {
		activeWeapon = player.ActiveWeapon().String()
	}

	armorType := "None"
	if player.Armor() > 0 {
		if player.HasHelmet() {
			armorType = "Kevlar_helm"
		} else {
			armorType = "Kevlar"
		}
	}

	return models.PlayerState{
		Tick:                         tick,
		MatchID:                      p.matchID,
		RoundNum:                     p.currentRound,
		GameTime:                     gameTime,
		RoundTimeFromFreezeEnd:       roundFromFreezeEnd,
		RoundTimeFromFreezeEndSource: roundSource,
		SteamID64:                    player.SteamID64,
		Name:                         player.Name,
		Team:                         player.Team,
		ClanName:                     getPlayerClanName(player),
		LastPlaceName:                strings.TrimSpace(player.LastPlaceName()),
		Position:                     models.Position{X: pos.X, Y: pos.Y, Z: pos.Z},
		ViewX:                        player.ViewDirectionX(),
		ViewY:                        player.ViewDirectionY(),
		Health:                       player.Health(),
		Armor:                        player.Armor(),
		ArmorType:                    armorType,
		HasHelmet:                    player.HasHelmet(),
		HasDefuseKit:                 player.HasDefuseKit(),
		Money:                        player.Money(),
		EquipmentValue:               equipmentValue,
		ActiveWeapon:                 activeWeapon,
		IsAlive:                      player.IsAlive(),
		IsDucking:                    player.IsDucking(),
		IsScoped:                     player.IsScoped(),
		IsWalking:                    player.IsWalking(),
		IsDefusing:                   player.IsDefusing,
		IsPlanting:                   player.IsPlanting,
		Inventory: models.PlayerInventory{
			HasDefuse: player.HasDefuseKit(),
			Weapons:   bronze_handlers.ConvertRawWeapons(player.Weapons()),
		},
	}
}

func (p *BronzeParser) buildTeamState(team *common.TeamState, teamCode common.Team, tick int, gameTime float64, roundFromStart *float64, roundFromFreezeEnd *float64, roundSource *string) models.TeamState {
	return models.TeamState{
		Tick:                         tick,
		MatchID:                      p.matchID,
		RoundNum:                     p.currentRound,
		RoundStartTick:               p.roundStartTick,
		GameTime:                     gameTime,
		RoundTimeFromFreezeStart:     cloneFloat64Ptr(roundFromStart),
		RoundTimeFromFreezeEnd:       cloneFloat64Ptr(roundFromFreezeEnd),
		RoundTimeFromFreezeEndSource: cloneStringPtr(roundSource),
		Team:                         teamCode,
		Score:                        team.Score(),
		Money:                        sumPlayerMoney(team.Members()),
		EquipmentValue:               calculateEquipmentValue(team.Members()),
		ClanName:                     team.ClanName(),
		AlivePlayers:                 countAlivePlayers(team.Members()),
	}
}

func toTeamEventState(state models.TeamState, eventID, eventType, eventSubtype, sourceTable string) models.TeamEventState {
	return models.TeamEventState{
		EventID:                      eventID,
		EventType:                    eventType,
		EventSubtype:                 eventSubtype,
		SourceTable:                  sourceTable,
		Tick:                         state.Tick,
		GameTime:                     state.GameTime,
		MatchID:                      state.MatchID,
		RoundNum:                     state.RoundNum,
		RoundStartTick:               state.RoundStartTick,
		RoundTimeFromFreezeStart:     cloneFloat64Ptr(state.RoundTimeFromFreezeStart),
		RoundTimeFromFreezeEnd:       cloneFloat64Ptr(state.RoundTimeFromFreezeEnd),
		RoundTimeFromFreezeEndSource: cloneStringPtr(state.RoundTimeFromFreezeEndSource),
		Team:                         state.Team,
		Score:                        state.Score,
		Money:                        state.Money,
		EquipmentValue:               state.EquipmentValue,
		ClanName:                     state.ClanName,
		AlivePlayers:                 state.AlivePlayers,
	}
}

func cloneFloat64Ptr(value *float64) *float64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneStringPtr(value *string) *string {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func (p *BronzeParser) resolveOrCreateFlashEventID(e events.PlayerFlashed, tick int) string {
	if p.flashEventIDsByProjectile == nil {
		p.flashEventIDsByProjectile = make(map[int64]string)
	}
	if p.flashEventIDsByEntity == nil {
		p.flashEventIDsByEntity = make(map[int]string)
	}
	if p.flashFallbackEventIDs == nil {
		p.flashFallbackEventIDs = make(map[string]string)
	}

	if e.Projectile != nil {
		projectileID := e.Projectile.UniqueID()
		if eventID, ok := p.flashEventIDsByProjectile[projectileID]; ok {
			return eventID
		}
		if e.Projectile.Entity != nil {
			entityID := e.Projectile.Entity.ID()
			if eventID, ok := p.flashEventIDsByEntity[entityID]; ok {
				p.flashEventIDsByProjectile[projectileID] = eventID
				return eventID
			}
		}
	}

	fallbackKey := p.flashFallbackKey(e.Projectile, tick)
	if eventID, ok := p.flashFallbackEventIDs[fallbackKey]; ok {
		return eventID
	}

	eventID := p.captureEventSnapshot(tick, "flash_event", "flash_explode_fallback", "flash_events")
	if eventID == "" {
		return ""
	}

	p.flashFallbackEventIDs[fallbackKey] = eventID
	if e.Projectile != nil {
		projectileID := e.Projectile.UniqueID()
		p.flashEventIDsByProjectile[projectileID] = eventID
		if e.Projectile.Entity != nil {
			p.flashEventIDsByEntity[e.Projectile.Entity.ID()] = eventID
		}
	}

	return eventID
}

func (p *BronzeParser) flashFallbackKey(projectile *common.GrenadeProjectile, tick int) string {
	if projectile == nil {
		return fmt.Sprintf("%s:%d:%d:flash:nil", p.matchID, p.currentRound, tick)
	}
	if projectile.Entity != nil {
		return fmt.Sprintf("%s:%d:%d:flash:entity:%d", p.matchID, p.currentRound, tick, projectile.Entity.ID())
	}
	return fmt.Sprintf("%s:%d:%d:flash:projectile:%d", p.matchID, p.currentRound, tick, projectile.UniqueID())
}
