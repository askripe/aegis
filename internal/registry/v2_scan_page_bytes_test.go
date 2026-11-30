package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/store"
)

// TestF1056StoreScanPageByteCap checks the store.scan page cap of F-1056 (owner
// answer E-68 to blocker F-1055, option (a) of D-210, P-135): 500 values of
// about 1 KiB each come back in pages whose encoded output stays at most 192
// KiB, every page but the last carries a cursor, and the pages together list
// all 500 keys in ascending order without duplicates; a single value larger
// than the cap fails `limit` `too_large`; a value that fits alone is returned
// as a one-item page.
func TestF1056StoreScanPageByteCap(t *testing.T) {
	ctx := context.Background()
	t.Run("500 values of 1 KiB page under the cap", func(t *testing.T) {
		data := newMemoryStore()
		pad := strings.Repeat("x", 1000)
		for index := 0; index < 500; index++ {
			_, err := data.Create(ctx, fmt.Sprintf("link.%04d", index), json.RawMessage(fmt.Sprintf(`{"n":%d,"pad":%q}`, index, pad)))
			requireNoError(t, err)
		}
		core := Core{Buckets: map[string]store.Store{"data": data}}
		args := json.RawMessage(`{"bucket_alias":"data","prefix":"link.","cursor":null,"limit":500}`)
		keys := []string{}
		pages := 0
		for {
			page, err := core.Scan(ctx, args)
			requireNoError(t, err)
			pages++
			encoded, err := json.Marshal(page)
			requireNoError(t, err)
			if len(encoded) > scanPageMaxBytes {
				t.Fatalf("page %d encodes to %d bytes, over the %d byte cap", pages, len(encoded), scanPageMaxBytes)
			}
			if len(page.Items) == 0 {
				t.Fatalf("page %d is empty", pages)
			}
			for _, item := range page.Items {
				keys = append(keys, item.Key)
			}
			if page.NextCursor == nil {
				break
			}
			args = json.RawMessage(fmt.Sprintf(`{"bucket_alias":"data","prefix":"link.","cursor":%q,"limit":500}`, *page.NextCursor))
			if pages > 10 {
				t.Fatal("scan cursor did not terminate")
			}
		}
		if pages < 3 {
			t.Fatalf("500 values of 1 KiB came back in %d pages, want at least 3", pages)
		}
		if len(keys) != 500 {
			t.Fatalf("pages listed %d keys, want 500", len(keys))
		}
		for index, key := range keys {
			if key != fmt.Sprintf("link.%04d", index) {
				t.Fatalf("key %d = %s: pages are not in ascending order without gaps or duplicates", index, key)
			}
		}
	})
	t.Run("one value over the cap fails limit too_large", func(t *testing.T) {
		data := newMemoryStore()
		_, err := data.Create(ctx, "link.big", json.RawMessage(fmt.Sprintf(`{"pad":%q}`, strings.Repeat("x", scanPageMaxBytes))))
		requireNoError(t, err)
		core := Core{Buckets: map[string]store.Store{"data": data}}
		_, err = core.Scan(ctx, json.RawMessage(`{"bucket_alias":"data","prefix":"link."}`))
		requireCallError(t, err, "limit", "too_large")
	})
	t.Run("a value over the cap after others ends the page before it", func(t *testing.T) {
		data := newMemoryStore()
		_, err := data.Create(ctx, "link.a", json.RawMessage(`{"n":1}`))
		requireNoError(t, err)
		_, err = data.Create(ctx, "link.b", json.RawMessage(fmt.Sprintf(`{"pad":%q}`, strings.Repeat("x", scanPageMaxBytes))))
		requireNoError(t, err)
		core := Core{Buckets: map[string]store.Store{"data": data}}
		page, err := core.Scan(ctx, json.RawMessage(`{"bucket_alias":"data","prefix":"link."}`))
		requireNoError(t, err)
		if len(page.Items) != 1 || page.Items[0].Key != "link.a" || page.NextCursor == nil {
			t.Fatalf("first page = %d items, cursor %v; want link.a alone with a cursor", len(page.Items), page.NextCursor)
		}
		_, err = core.Scan(ctx, json.RawMessage(fmt.Sprintf(`{"bucket_alias":"data","prefix":"link.","cursor":%q}`, *page.NextCursor)))
		requireCallError(t, err, "limit", "too_large")
	})
	t.Run("a value that fits alone is a one-item page", func(t *testing.T) {
		data := newMemoryStore()
		near := strings.Repeat("x", scanPageMaxBytes-200)
		for _, key := range []string{"link.a", "link.b"} {
			_, err := data.Create(ctx, key, json.RawMessage(fmt.Sprintf(`{"pad":%q}`, near)))
			requireNoError(t, err)
		}
		core := Core{Buckets: map[string]store.Store{"data": data}}
		page, err := core.Scan(ctx, json.RawMessage(`{"bucket_alias":"data","prefix":"link."}`))
		requireNoError(t, err)
		if len(page.Items) != 1 || page.Items[0].Key != "link.a" || page.NextCursor == nil {
			t.Fatalf("first page = %d items, cursor %v; want link.a alone with a cursor", len(page.Items), page.NextCursor)
		}
		next, err := core.Scan(ctx, json.RawMessage(fmt.Sprintf(`{"bucket_alias":"data","prefix":"link.","cursor":%q}`, *page.NextCursor)))
		requireNoError(t, err)
		if len(next.Items) != 1 || next.Items[0].Key != "link.b" || next.NextCursor != nil {
			t.Fatalf("second page = %d items, cursor %v; want link.b alone and no cursor", len(next.Items), next.NextCursor)
		}
	})
}
