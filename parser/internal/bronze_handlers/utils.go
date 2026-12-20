package bronze_handlers

import (
	"fmt"
	"sort"
	"strings"

	"github.com/Tensorlord/fraglake/parser/internal/models"
	"github.com/Tensorlord/fraglake/parser/internal/roundclock"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
)

// playerSteamID returns the SteamID64 of a player, or 0 if nil
func playerSteamID(p *common.Player) uint64 {
	if p == nil {
		return 0
	}
	return p.SteamID64
}

// playerName returns the name of a player, or "Unknown" if nil
func playerName(p *common.Player) string {
	if p == nil {
		return "Unknown"
	}
	return p.Name
}

// playerLastPlaceName returns the last known place name for a player, or "" if nil.
func playerLastPlaceName(p *common.Player) string {
	if p == nil {
		return ""
	}
	return strings.TrimSpace(p.LastPlaceName())
}

// playerTeam returns the team of a player, or Unassigned if nil
func playerTeam(p *common.Player) common.Team {
	if p == nil {
		return common.TeamUnassigned
	}
	return p.Team
}

// hasEntity returns true if the player exists and has a valid entity
func hasEntity(p *common.Player) bool {
	return p != nil && p.Entity != nil
}

// ConvertRawWeapons converts demoinfocs weapons to basic weapon info for bronze layer
func ConvertRawWeapons(weapons []*common.Equipment) []models.WeaponInfo {
	result := make([]models.WeaponInfo, 0, len(weapons))
	for _, weapon := range weapons {
		if weapon == nil {
			continue
		}
		info := models.WeaponInfo{
			Name:        weapon.String(),
			Type:        equipmentClassLabel(weapon.Class()),
			AmmoInClip:  weapon.AmmoInMagazine(),
			AmmoReserve: weapon.AmmoReserve(),
		}
		result = append(result, info)
	}
	sort.SliceStable(result, func(i, j int) bool {
		if result[i].Name != result[j].Name {
			return result[i].Name < result[j].Name
		}
		if result[i].Type != result[j].Type {
			return result[i].Type < result[j].Type
		}
		if result[i].AmmoInClip != result[j].AmmoInClip {
			return result[i].AmmoInClip < result[j].AmmoInClip
		}
		return result[i].AmmoReserve < result[j].AmmoReserve
	})
	return result
}

// equipmentClassLabel converts equipment class to readable string
func equipmentClassLabel(class common.EquipmentClass) string {
	// For bronze layer, just return the raw class name as string
	// Silver layer can handle the transformation if needed
	return fmt.Sprintf("%v", class)
}

func armorTypeLabel(armor int, hasHelmet bool) string {
	if armor <= 0 {
		return "none"
	}
	if hasHelmet {
		return "kevlar+helmet"
	}
	return "kevlar"
}

// resolveRoundTimes returns round time from freeze start and freeze end (with fallback source).
func resolveRoundTimes(clock *roundclock.Clock) (*float64, *float64, *string) {
	if clock == nil {
		return nil, nil, nil
	}

	var fromStart *float64
	if _, dur, ok := clock.ElapsedFromStart(); ok {
		val := dur.Seconds()
		fromStart = &val
	}

	var fromFreezeEnd *float64
	var source *string
	if _, dur, ok, src := clock.ElapsedFromFreezeEndOrStart(); ok {
		val := dur.Seconds()
		fromFreezeEnd = &val
		source = &src
	}

	return fromStart, fromFreezeEnd, source
}
