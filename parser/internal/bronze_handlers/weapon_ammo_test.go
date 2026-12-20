package bronze_handlers

import (
	"testing"

	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	st "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/sendtables"
)

// weaponEntity is the game entity of a gun as the demo library presents it: m_iClip1 already decoded to the number of
// rounds in the magazine. Methods the parser does not call are left to the nil embedded interface.
type weaponEntity struct {
	st.Entity
	magazine uint32
}

func (e weaponEntity) Property(string) st.Property { return nil }

func (e weaponEntity) PropertyValue(name string) (st.PropertyValue, bool) {
	switch name {
	case "m_iClip1":
		return st.PropertyValue{Any: e.magazine}, true
	case "m_iPrimaryReserveAmmoCount":
		return st.PropertyValue{Any: int32(90)}, true
	}
	return st.PropertyValue{}, false
}

func TestMagazineAmmo_IsTheNumberOfRoundsInTheMagazine(t *testing.T) {
	for name, rounds := range map[string]uint32{"loaded": 29, "one round": 1, "empty": 0} {
		t.Run(name, func(t *testing.T) {
			weapon := common.NewEquipment(common.EqAK47)
			weapon.Entity = weaponEntity{magazine: rounds}

			handler := NewWeaponFireEventHandlerBronze("test-match", nil, nil)
			handler.SetSampleRate(1)
			handler.HandleWeaponFire(
				events.WeaponFire{Shooter: &common.Player{SteamID64: 76561198000000009}, Weapon: weapon},
				100, 1.0, 1.0, false, 0, nil, nil, "",
			)

			fired := handler.GetEvents()
			if len(fired) != 1 {
				t.Fatalf("expected 1 weapon fire event, got %d", len(fired))
			}
			if fired[0].AmmoInClip != int(rounds) {
				t.Errorf("weapon fire ammo_in_clip: expected %d, got %d", rounds, fired[0].AmmoInClip)
			}

			inventory := ConvertRawWeapons([]*common.Equipment{weapon})
			if len(inventory) != 1 {
				t.Fatalf("expected 1 weapon in the inventory, got %d", len(inventory))
			}
			if inventory[0].AmmoInClip != int(rounds) {
				t.Errorf("inventory ammo_in_clip: expected %d, got %d", rounds, inventory[0].AmmoInClip)
			}
		})
	}
}
