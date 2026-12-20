package bronze_handlers

import (
	"testing"

	"github.com/golang/geo/r3"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/common"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	st "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/sendtables"

	"github.com/Tensorlord/fraglake/parser/internal/models"
)

type stubEntity struct {
	id     int
	serial int
	pos    r3.Vector
}

func (e *stubEntity) ServerClass() st.ServerClass                    { return nil }
func (e *stubEntity) ID() int                                        { return e.id }
func (e *stubEntity) SerialNum() int                                 { return e.serial }
func (e *stubEntity) Properties() []st.Property                      { return nil }
func (e *stubEntity) Property(string) st.Property                    { return nil }
func (e *stubEntity) BindProperty(string, any, st.PropertyValueType) {}
func (e *stubEntity) PropertyValue(string) (st.PropertyValue, bool)  { return st.PropertyValue{}, false }
func (e *stubEntity) PropertyValueMust(string) st.PropertyValue      { return st.PropertyValue{} }
func (e *stubEntity) Position() r3.Vector                            { return e.pos }
func (e *stubEntity) OnPositionUpdate(func(r3.Vector))               {}
func (e *stubEntity) OnDestroy(func())                               {}
func (e *stubEntity) Destroy()                                       {}
func (e *stubEntity) OnCreateFinished(func())                        {}

func TestHandleGrenadeProjectileThrowAndDestroy_MapsProjectileAndExplosion(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	h.SetRoundNumber(5)
	h.HandleRoundStart(100)

	projectile := common.NewGrenadeProjectile()
	projectile.WeaponInstance = common.NewEquipment(common.EqHE)

	throwEvent := events.GrenadeProjectileThrow{Projectile: projectile}
	h.HandleGrenadeProjectileThrow(throwEvent, 120, 12.0, 2.0, false, 0, nil, nil, "")

	if got := h.GetEventCount(); got != 1 {
		t.Fatalf("expected 1 grenade event, got %d", got)
	}

	event := h.GetEvents()[0]
	if event.ProjectileID != projectile.UniqueID() {
		t.Fatalf("expected projectile id %d, got %d", projectile.UniqueID(), event.ProjectileID)
	}
	if event.GrenadeType != common.EqHE {
		t.Fatalf("expected grenade type EqHE, got %v", event.GrenadeType)
	}
	if mappedIdx, ok := h.projectileIDToEvent[projectile.UniqueID()]; !ok || mappedIdx != 0 {
		t.Fatalf("expected projectile mapping to event index 0, got idx=%d ok=%v", mappedIdx, ok)
	}

	projectile.Entity = &stubEntity{id: 40, serial: 1, pos: r3.Vector{X: 10, Y: 20, Z: 30}}
	destroyEvent := events.GrenadeProjectileDestroy{Projectile: projectile}
	h.HandleGrenadeProjectileDestroy(destroyEvent, 130)

	afterDestroy := h.GetEvents()[0]
	if afterDestroy.ExplodeTick != 130 {
		t.Fatalf("expected explode tick 130 after destroy fallback, got %d", afterDestroy.ExplodeTick)
	}
	if afterDestroy.ExplodePosition != (models.Position{X: 10, Y: 20, Z: 30}) {
		t.Fatalf("unexpected explode position after destroy: %+v", afterDestroy.ExplodePosition)
	}
}

func TestHandleExplosionEffectAndInfernoSnapshot_TracksLifecycleByEntityID(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	entityID := 77
	h.events = []models.GrenadeEventBronze{
		{GrenadeType: common.EqMolotov, EntityID: &entityID},
	}
	h.entityIDToEvent[entityID] = 0

	h.HandleExplosion(entityID, models.Position{X: 5, Y: 6, Z: 7}, 200)
	if got := h.events[0].ExplodeTick; got != 200 {
		t.Fatalf("expected explode tick 200, got %d", got)
	}
	if got := h.events[0].ExplodePosition; got != (models.Position{X: 5, Y: 6, Z: 7}) {
		t.Fatalf("unexpected explode position: %+v", got)
	}
	molotovKey := getGrenadeTypeString(int32(common.EqMolotov))
	if idx, ok := h.lastExplodedByType[molotovKey]; !ok || idx != 0 {
		t.Fatalf("expected last exploded key %q index 0, got idx=%d ok=%v", molotovKey, idx, ok)
	}

	inferno := &common.Inferno{Entity: &stubEntity{id: entityID, serial: 2}}
	h.HandleInfernoSnapshot(map[int]*common.Inferno{entityID: inferno}, 210)
	if got := h.events[0].StartTick; got != 210 {
		t.Fatalf("expected start tick 210 from inferno appearance, got %d", got)
	}
	if _, ok := h.infernoActive[entityID]; !ok {
		t.Fatalf("expected inferno entity %d to be marked active", entityID)
	}

	h.HandleInfernoSnapshot(map[int]*common.Inferno{}, 260)
	if got := h.events[0].EndTick; got != 260 {
		t.Fatalf("expected end tick 260 from inferno disappearance, got %d", got)
	}
	if len(h.infernoActive) != 0 {
		t.Fatalf("expected inferno active set to be cleared, got %d entries", len(h.infernoActive))
	}
}

func TestHandleInfernoEffect_NilInfernoFallsBackToLastExplodedFireTypes(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	h.events = []models.GrenadeEventBronze{
		{GrenadeType: common.EqMolotov, ExplodeTick: 100},
		{GrenadeType: common.EqIncendiary, ExplodeTick: 120},
	}
	h.lastExplodedByType["Molotov"] = 0
	h.lastExplodedByType["Incendiary"] = 1

	h.HandleInfernoEffect(nil, 300, true)
	h.HandleInfernoEffect(nil, 350, false)

	if h.events[0].StartTick != 300 || h.events[0].EndTick != 350 {
		t.Fatalf("expected molotov fallback window [300,350], got [%d,%d]", h.events[0].StartTick, h.events[0].EndTick)
	}
	if h.events[1].StartTick != 300 || h.events[1].EndTick != 350 {
		t.Fatalf("expected incendiary fallback window [300,350], got [%d,%d]", h.events[1].StartTick, h.events[1].EndTick)
	}
}

func TestSetEventIDByEntityID_AttachesOnlyMappedEvent(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	entityID := 101
	otherEntityID := 202
	h.events = []models.GrenadeEventBronze{
		{GrenadeType: common.EqMolotov, EntityID: &entityID},
		{GrenadeType: common.EqIncendiary, EntityID: &otherEntityID},
	}
	h.entityIDToEvent[entityID] = 0
	h.entityIDToEvent[otherEntityID] = 1

	if !h.SetEventIDByEntityID(entityID, "event-molotov") {
		t.Fatal("expected entity-id event attachment to report success")
	}
	if h.events[0].EventID != "event-molotov" {
		t.Fatalf("expected mapped event ID to be set, got %q", h.events[0].EventID)
	}
	if h.events[1].EventID != "" {
		t.Fatalf("expected unrelated fire grenade event ID to remain empty, got %q", h.events[1].EventID)
	}
	if h.SetEventIDByEntityID(999, "missing-event") {
		t.Fatal("expected missing entity-id event attachment to report false")
	}
}

func TestSetEventIDByOnlyRecentFireGrenade_AttachesSingleSafeCandidate(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	h.events = []models.GrenadeEventBronze{
		{GrenadeType: common.EqMolotov, ExplodeTick: 100},
		{GrenadeType: common.EqIncendiary, ExplodeTick: 120},
	}
	h.lastExplodedByType["Molotov"] = 0

	if !h.SetEventIDByOnlyRecentFireGrenade("event-fire") {
		t.Fatal("expected single fire candidate event attachment to report success")
	}
	if h.events[0].EventID != "event-fire" {
		t.Fatalf("expected single fire candidate to receive event ID, got %q", h.events[0].EventID)
	}
	if h.events[1].EventID != "" {
		t.Fatalf("expected non-candidate fire grenade event ID to remain empty, got %q", h.events[1].EventID)
	}
}

func TestSetEventIDByOnlyRecentFireGrenade_SkipsAmbiguousFireTypes(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	h.events = []models.GrenadeEventBronze{
		{GrenadeType: common.EqMolotov, ExplodeTick: 100},
		{GrenadeType: common.EqIncendiary, ExplodeTick: 120},
	}
	h.lastExplodedByType["Molotov"] = 0
	h.lastExplodedByType["Incendiary"] = 1

	if h.SetEventIDByOnlyRecentFireGrenade("event-fire") {
		t.Fatal("expected ambiguous fire candidate event attachment to report false")
	}
	if h.events[0].EventID != "" {
		t.Fatalf("expected molotov event ID to remain empty, got %q", h.events[0].EventID)
	}
	if h.events[1].EventID != "" {
		t.Fatalf("expected incendiary event ID to remain empty, got %q", h.events[1].EventID)
	}
}

func TestHandleGrenadeDamageAssociation_StrictMatchingTimingAndDedupe(t *testing.T) {
	h := NewGrenadeEventHandlerBronze("match-1", nil, nil)
	h.events = []models.GrenadeEventBronze{
		{ThrowerSteamID: 111, GrenadeType: common.EqHE, ExplodeTick: 100},
		{ThrowerSteamID: 222, GrenadeType: common.EqHE, ExplodeTick: 100},
		{ThrowerSteamID: 111, GrenadeType: common.EqMolotov, StartTick: 200, EndTick: 300, ExplodeTick: 190},
	}

	h.HandleGrenadeDamageAssociation("AK-47", common.EqAK47, 101, 111, 64)
	if len(h.events[0].DamageTicks) != 0 {
		t.Fatalf("expected non-grenade weapon to be ignored, got %+v", h.events[0].DamageTicks)
	}

	h.HandleGrenadeDamageAssociation("HE Grenade", common.EqHE, 101, 111, 64)
	h.HandleGrenadeDamageAssociation("HE Grenade", common.EqHE, 101, 111, 64)
	h.HandleGrenadeDamageAssociation("HE Grenade", common.EqHE, 104, 111, 64)
	if len(h.events[0].DamageTicks) != 1 || h.events[0].DamageTicks[0] != 101 {
		t.Fatalf("expected only one HE tick at 101 for thrower 111, got %+v", h.events[0].DamageTicks)
	}

	h.HandleGrenadeDamageAssociation("HE Grenade", common.EqHE, 101, 222, 64)
	if len(h.events[1].DamageTicks) != 1 || h.events[1].DamageTicks[0] != 101 {
		t.Fatalf("expected HE tick 101 for thrower 222 event, got %+v", h.events[1].DamageTicks)
	}

	h.HandleGrenadeDamageAssociation("Incendiary Grenade", common.EqIncendiary, 250, 111, 64)
	h.HandleGrenadeDamageAssociation("Molotov", common.EqMolotov, 500, 111, 64)
	if len(h.events[2].DamageTicks) != 1 || h.events[2].DamageTicks[0] != 250 {
		t.Fatalf("expected only in-window fire tick 250 for molotov/incendiary, got %+v", h.events[2].DamageTicks)
	}
}

func TestIsWithinDamageWindow_Boundaries(t *testing.T) {
	tests := []struct {
		name     string
		event    models.GrenadeEventBronze
		weapon   common.EquipmentType
		tick     int
		tickRate int
		want     bool
	}{
		{
			name:   "he immediate inclusive upper bound",
			event:  models.GrenadeEventBronze{ExplodeTick: 100},
			weapon: common.EqHE,
			tick:   102,
			want:   true,
		},
		{
			name:   "he outside window",
			event:  models.GrenadeEventBronze{ExplodeTick: 100},
			weapon: common.EqHE,
			tick:   103,
			want:   false,
		},
		{
			name:   "flash immediate window",
			event:  models.GrenadeEventBronze{ExplodeTick: 100},
			weapon: common.EqFlash,
			tick:   101,
			want:   true,
		},
		{
			name:   "molotov effect window preferred",
			event:  models.GrenadeEventBronze{StartTick: 200, EndTick: 300, ExplodeTick: 190},
			weapon: common.EqMolotov,
			tick:   250,
			want:   true,
		},
		{
			name:     "molotov fallback to explode window",
			event:    models.GrenadeEventBronze{ExplodeTick: 100},
			weapon:   common.EqMolotov,
			tick:     520,
			tickRate: 64,
			want:     true,
		},
		{
			name:     "molotov fallback outside window",
			event:    models.GrenadeEventBronze{ExplodeTick: 100},
			weapon:   common.EqMolotov,
			tick:     600,
			tickRate: 64,
			want:     false,
		},
		{
			name:   "smoke tiny edge-case window",
			event:  models.GrenadeEventBronze{ExplodeTick: 100},
			weapon: common.EqSmoke,
			tick:   101,
			want:   true,
		},
		{
			name:   "smoke outside edge-case window",
			event:  models.GrenadeEventBronze{ExplodeTick: 100},
			weapon: common.EqSmoke,
			tick:   102,
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isWithinDamageWindow(&tt.event, tt.weapon, tt.tick, tt.tickRate)
			if got != tt.want {
				t.Fatalf("isWithinDamageWindow() = %v, want %v", got, tt.want)
			}
		})
	}
}
