package link

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

func TestLNM13_ShadowModeAndExpectedDifferences(t *testing.T) {
	t.Run("shadow host", func(t *testing.T) {
		path := filepath.Join(proceduresRoot(t), "processes", "link.yaml")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "aegis.shadow.") {
			t.Fatal("production declaration contains a shadow prefix")
		}
		shadowRaw := strings.ReplaceAll(string(raw), `aegis.`, `aegis.shadow.`)
		def, err := effectrt.ParseDefinition([]byte(shadowRaw), path+"#shadow")
		if err != nil {
			t.Fatal(err)
		}
		def.Settings = map[string]any{"compact_membership": false}
		rig := newLinkRig(t)
		rig.def = def
		productionData := rig.data
		shadowData := newMemoryStore()
		engine := rig.engineWithStores(t, rig.proc, shadowData, rig.publisher)
		payload, err := json.Marshal(alertEvent("AegisRoute", "firing", 0))
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.Handle(context.Background(), effectrt.Delivery{
			Type: "link", Subject: "aegis.shadow.alert", Data: payload, MsgID: "shadow-42", Seq: 42,
			StreamTime: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
		}); err != nil {
			t.Fatal(err)
		}
		key := "link." + aegisRouteHash
		requireRecordState(t, shadowData, key, "open", "42")
		if _, err := productionData.Get(context.Background(), key); err == nil || !errorsIsNotFound(err) {
			t.Fatalf("shadow wrote the production data bucket: %v", err)
		}
		requireSubjects(t, rig.publisher, "aegis.shadow.link", 1)
		requireSubjects(t, rig.publisher, "aegis.link", 0)
	})

	t.Run("racing opening in the replay", func(t *testing.T) {
		v1 := newLinkRig(t)
		v1Engine := v1.engine(t)
		v1.open(t, v1Engine, "AegisRoute", 42)
		second := alertEvent("AegisRoute", "firing", 1)
		if err := v1.alert(t, v1Engine, "v1-43", 43, second); err != nil {
			t.Fatal(err)
		}
		v2 := newLinkRig(t)
		v2Engine := v2.engine(t)
		if err := v2.alert(t, v2Engine, "v2-43", 43, second); err != nil {
			t.Fatal(err)
		}
		if err := v2.alert(t, v2Engine, "v2-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		key := "link." + aegisRouteHash
		oldRecord := requireRecordState(t, v1.data, key, "open", "42")
		newRecord := requireRecordState(t, v2.data, key, "open", "43")
		if oldRecord["state"] != newRecord["state"] || oldRecord["ticket"] != newRecord["ticket"] {
			t.Fatalf("unexpected v1/v2 value difference: %+v %+v", oldRecord, newRecord)
		}
		oldMembers := normalizedMembership(t, v1.data, "42")
		newMembers := normalizedMembership(t, v2.data, "43")
		if strings.Join(oldMembers, "\n") != strings.Join(newMembers, "\n") {
			t.Fatalf("unexpected membership difference\nv1=%v\nv2=%v", oldMembers, newMembers)
		}
		opened := func(rig *linkRig) int {
			count := 0
			for _, event := range rig.publisher.subject("aegis.link") {
				if event.data["opened"] == true {
					count++
				}
			}
			return count
		}
		if opened(v1) != 1 || opened(v2) != 1 {
			t.Fatal("episode counts differ beyond the allowed opening-sequence race")
		}
	})
}

func errorsIsNotFound(err error) bool { return err != nil && err == store.ErrNotFound }

func normalizedMembership(t *testing.T, data *memoryStore, episode string) []string {
	t.Helper()
	entries, err := data.List(context.Background(), "member.")
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, entry := range entries {
		var value map[string]any
		if err := json.Unmarshal(entry.Value, &value); err != nil {
			t.Fatal(err)
		}
		delete(value, "episode")
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		parts := strings.Split(entry.Key, ".")
		normalizedKey := strings.Join(append(parts[:2], append([]string{"<episode>"}, parts[3:]...)...), ".")
		out = append(out, normalizedKey+"="+string(encoded))
	}
	return out
}
