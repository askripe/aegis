package migrate

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/store"
)

type inventoryStoreWithoutList struct{ store.Store }

func TestMigrationInventoryValidationAndEmptyReports(t *testing.T) {
	ctx := context.Background()
	if _, err := Inventory(ctx, InventoryOptions{}); err == nil {
		t.Fatal("inventory accepted a nil data store")
	}
	raw := newTestStore()
	if _, err := Inventory(ctx, InventoryOptions{Data: inventoryStoreWithoutList{Store: raw}}); err == nil {
		t.Fatal("inventory accepted a data store without list capability")
	}
	if err := WriteInventory(ctx, nil, InventoryOptions{Data: raw}); err == nil {
		t.Fatal("inventory accepted nil stdout")
	}

	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "malformed_link", key: "link.h", value: `{`},
		{name: "link_without_state", key: "link.h", value: `{"episode":"1"}`},
		{name: "link_without_episode", key: "link.h", value: `{"state":"open"}`},
		{name: "malformed_index", key: "ticket.DEMO-1", value: `[]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := newTestStore()
			data.seed(test.key, test.value)
			if _, err := Inventory(ctx, InventoryOptions{Data: data}); err == nil {
				t.Fatalf("inventory accepted %s %s", test.key, test.value)
			}
		})
	}

	t.Run("malformed_process_record", func(t *testing.T) {
		proc := newTestStore()
		proc.seed("proc.ticket.p1", `[]`)
		if _, err := Inventory(ctx, InventoryOptions{Data: newTestStore(), Proc: proc}); err == nil {
			t.Fatal("inventory accepted an invalid process record")
		}
	})
	t.Run("consumer_reader_required", func(t *testing.T) {
		if _, err := Inventory(ctx, InventoryOptions{Data: newTestStore(), V1Consumers: []string{"linking"}}); err == nil {
			t.Fatal("consumer inventory accepted a missing reader and stream")
		}
	})
	t.Run("trailing_json_is_rejected", func(t *testing.T) {
		data := newTestStore()
		data.seed("link.h", `{"state":"open","episode":"1"} {"state":"closed","episode":"2"}`)
		if _, err := Inventory(ctx, InventoryOptions{Data: data}); err == nil || !strings.Contains(err.Error(), "trailing JSON") {
			t.Fatalf("trailing JSON error = %v", err)
		}
	})

	t.Run("empty_index_and_empty_collections_are_explicit", func(t *testing.T) {
		data := newTestStore()
		data.seed("ticket.DEMO-EMPTY", `{"link":"","links":[]}`)
		report, err := Inventory(ctx, InventoryOptions{Data: data})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.IndexWithoutLink) != 1 || report.IndexWithoutLink[0] != "DEMO-EMPTY" {
			t.Fatalf("empty index report = %+v", report.IndexWithoutLink)
		}
		var output bytes.Buffer
		if err := WriteInventory(ctx, &output, InventoryOptions{Data: newTestStore()}); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(output.String(), "null") || !strings.Contains(output.String(), `"index_without_link":[]`) || !strings.HasSuffix(output.String(), "\n") {
			t.Fatalf("empty report uses null or invalid JSON collections: %s", output.String())
		}
	})
}

func TestMigrationTakeoverDefinitionValidation(t *testing.T) {
	if _, err := TakeoverConsumerConfig(nil, 1, 0); err == nil {
		t.Fatal("takeover accepted a nil definition")
	}
	if got := ReplayClosureDedupKey(0); got != "yts-req:v1seq:0" {
		t.Fatalf("zero closure replay key = %q", got)
	}
}
