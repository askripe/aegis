package migrate

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestMigrationSeedShadowValidationAndRecovery(t *testing.T) {
	ctx := context.Background()
	if _, err := SeedShadow(ctx, nil, newTestStore()); err == nil {
		t.Fatal("nil production store was accepted")
	}
	if _, err := SeedShadow(ctx, newTestStore(), nil); err == nil {
		t.Fatal("nil shadow store was accepted")
	}

	production, shadow := newTestStore(), newTestStore()
	values := map[string]string{
		"link.h":            `{"state":"open","episode":"4711"}`,
		"member.h.4711.R.0": `{"link":"link.h","episode":"4711","record":"R","alert":0}`,
		"ticket.DEMO-12":     `{"link":"link.h"}`,
	}
	for key, value := range values {
		production.seed(key, value)
	}
	beforeProduction := production.snapshot(t)
	if _, err := SeedShadow(ctx, production, shadow); err != nil {
		t.Fatal(err)
	}
	firstSeed := shadow.snapshot(t)
	if _, err := SeedShadow(ctx, production, shadow); err != nil {
		t.Fatalf("identical seed rerun: %v", err)
	}
	if !reflect.DeepEqual(firstSeed, shadow.snapshot(t)) {
		t.Fatal("identical seed rerun rewrote a shadow value or revision")
	}
	if !reflect.DeepEqual(beforeProduction, production.snapshot(t)) {
		t.Fatal("seed-shadow changed production data")
	}
	for _, operation := range production.operationSnapshot() {
		if !strings.HasPrefix(operation, "list:") {
			t.Fatalf("seed-shadow performed production operation %q", operation)
		}
	}

	member := firstSeed["member.h.4711.R.0"]
	if err := shadow.Delete(ctx, member.Key, member.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := SeedShadow(ctx, production, shadow); err != nil {
		t.Fatalf("resume interrupted seed: %v", err)
	}
	restored, err := shadow.Get(ctx, member.Key)
	if err != nil || !bytes.Equal(restored.Value, member.Value) {
		t.Fatalf("resumed member = %s, %v", restored.Value, err)
	}

	link := firstSeed["link.h"]
	if _, err := shadow.Update(ctx, link.Key, []byte(`{"state":"closed","episode":"4711"}`), link.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := SeedShadow(ctx, production, shadow); err == nil {
		t.Fatal("divergent shadow work was overwritten or accepted")
	}
	divergent, err := shadow.Get(ctx, link.Key)
	if err != nil || !bytes.Contains(divergent.Value, []byte(`"closed"`)) {
		t.Fatalf("failed seed changed divergent value: %s, %v", divergent.Value, err)
	}

	t.Run("additional_shadow_key_is_not_deleted", func(t *testing.T) {
		production, shadow := newTestStore(), newTestStore()
		production.seed("link.h", `{"state":"open","episode":"1"}`)
		shadow.seed("link.extra", `{"state":"open","episode":"2"}`)
		if _, err := SeedShadow(ctx, production, shadow); err == nil {
			t.Fatal("seed accepted a destination with additional prior work")
		}
		entries, err := shadow.List(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Key != "link.extra" {
			t.Fatalf("failed seed deleted or added shadow keys: %+v", entries)
		}
	})
}
