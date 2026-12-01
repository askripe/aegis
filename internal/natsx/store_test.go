package natsx

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// bucketMsgs is the number of messages in the backing stream of a bucket.
func bucketMsgs(t *testing.T, js jetstream.JetStream, bucket string) uint64 {
	t.Helper()
	s, err := js.Stream(context.Background(), "KV_"+bucket)
	if err != nil {
		t.Fatalf("stream KV_%s: %v", bucket, err)
	}
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info KV_%s: %v", bucket, err)
	}
	return info.State.Msgs
}

// TestStoreCreate verifies bucket mapping, immutable creation, and oversized-value errors.
// See openspec/specs/storage/spec.md, IF-1, IF-2 and MOD-6.
// See openspec/specs/ingestion/spec.md, MOD-11.
func TestStoreCreateOnce(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	ctx := context.Background()
	outbox, err := c.Store(store.KindOutbox)
	if err != nil {
		t.Fatalf("outbox store was not ensured: %v", err)
	}

	// Each Store maps to one NATS KV bucket.
	for _, tc := range []struct {
		name   string
		st     store.Store
		bucket string
	}{{"records", c.Records(), "aegis_records"}, {"data", c.Data(), "aegis"}, {"outbox", outbox, "aegis_outbox"}} {
		t.Run(tc.name, func(t *testing.T) {
			key, first, second := "record.bc1-"+tc.name, []byte(`{"n":1}`), []byte(`{"n":2}`)
			rev, err := tc.st.Create(ctx, key, first)
			if err != nil {
				t.Fatalf("first Create: %v", err)
			}
			if rev == 0 {
				t.Fatal("first Create returned revision 0")
			}
			// A second Create returns ErrExists and changes nothing.
			if _, err := tc.st.Create(ctx, key, second); !errors.Is(err, store.ErrExists) {
				t.Fatalf("second Create: %v, want ErrExists", err)
			}
			e, err := tc.st.Get(ctx, key)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if !bytes.Equal(e.Value, first) || e.Revision != rev || e.Key != key || e.Created.IsZero() {
				t.Fatalf("Get = %q rev %d key %q created %v, want %q rev %d", e.Value, e.Revision, e.Key, e.Created, first, rev)
			}
			// The value is in the KV bucket itself.
			kv, err := js.KeyValue(ctx, tc.bucket)
			if err != nil {
				t.Fatalf("KeyValue %s: %v", tc.bucket, err)
			}
			ke, err := kv.Get(ctx, key)
			if err != nil || !bytes.Equal(ke.Value(), first) || ke.Revision() != rev {
				t.Fatalf("bucket %s holds %v %v, want %q rev %d", tc.bucket, ke, err, first, rev)
			}
		})
	}

	t.Run("too_large", func(t *testing.T) {
		// A value exceeds the server's maximum payload, one MiB by default.
		max := c.nc.MaxPayload()
		key := "record.bc1-large"
		before := bucketMsgs(t, js, "aegis_records")
		_, err := c.Records().Create(ctx, key, bytes.Repeat([]byte("a"), int(max)+1))
		if !errors.Is(err, store.ErrTooLarge) {
			t.Fatalf("Create of %d bytes: %v, want ErrTooLarge", max+1, err)
		}
		if _, err := c.Records().Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Get after a too large Create: %v, want ErrNotFound", err)
		}
		if after := bucketMsgs(t, js, "aegis_records"); after != before {
			t.Fatalf("bucket messages %d -> %d after a too large Create", before, after)
		}
	})

	t.Run("cas_list_watch_capabilities", func(t *testing.T) {
		// STR-1/STR-2 expand the base contract; list/watch remain concrete
		// capabilities so small v1 fakes need only Update/Delete forwarding.
		for _, tc := range []struct {
			typ  reflect.Type
			want []string
		}{
			{reflect.TypeFor[store.Store](), []string{"Create", "Delete", "Get", "Put", "Update"}},
			{reflect.TypeOf(c.Records()), []string{"Create", "Delete", "Get", "List", "Put", "Update", "Watch"}},
			{reflect.TypeOf(c.Data()), []string{"Create", "Delete", "Get", "List", "Put", "Update", "Watch"}},
		} {
			var names []string
			for i := range tc.typ.NumMethod() {
				names = append(names, tc.typ.Method(i).Name)
			}
			if !slices.Equal(names, tc.want) {
				t.Errorf("%s has methods %v, want %v", tc.typ, names, tc.want)
			}
		}
	})
}

func TestMOD6V2RecordsAreImmutable(t *testing.T) {
	conn, server, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()
	js := inspect(t, server)
	records := conn.Records()
	const key = "record.immutable"
	original, replacement := []byte(`{"body":{"alerts":[]}}`), []byte(`{"body":{}}`)
	revision, err := records.Create(ctx, key, original)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, "KV_aegis_records")
	if err != nil {
		t.Fatal(err)
	}
	before, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := records.Create(ctx, key, replacement); !errors.Is(err, store.ErrExists) {
		t.Fatalf("Create on existing key = %v, want ErrExists", err)
	}
	if _, err := records.Put(ctx, key, replacement); !errors.Is(err, store.ErrCreateOnly) {
		t.Fatalf("Put on existing key = %v, want ErrCreateOnly", err)
	}
	if _, err := records.Put(ctx, "record.absent", replacement); !errors.Is(err, store.ErrCreateOnly) {
		t.Fatalf("Put on absent key = %v, want ErrCreateOnly", err)
	}
	if _, err := records.Update(ctx, key, replacement, revision); !errors.Is(err, store.ErrCreateOnly) {
		t.Fatalf("Update at the current revision = %v, want ErrCreateOnly", err)
	}
	if err := records.Delete(ctx, key, revision); !errors.Is(err, store.ErrDeleteNotAllowed) {
		t.Fatalf("Delete at the current revision = %v, want ErrDeleteNotAllowed", err)
	}
	entry, err := records.Get(ctx, key)
	if err != nil || entry.Revision != revision || !bytes.Equal(entry.Value, original) {
		t.Fatalf("record changed: entry=%+v, err=%v", entry, err)
	}
	after, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.State.LastSeq != before.State.LastSeq || after.State.Msgs != before.State.Msgs {
		t.Fatalf("rejected writes changed the bucket: before=%+v after=%+v", before.State, after.State)
	}
}

func TestMOD6V2RecordsBucketCannotBackMutableStore(t *testing.T) {
	for _, cfg := range []Config{
		{Role: RoleHost, RecordsBucket: "aegis_outbox"},
		{Role: RoleHost, Buckets: map[string]string{store.KindOutbox: "shared", store.KindRecords: "shared"}},
	} {
		err := validateV2Config(&cfg)
		if err == nil || !strings.Contains(err.Error(), "cannot also back the outbox store") {
			t.Fatalf("shared records and outbox bucket was not rejected: %v", err)
		}
	}
}

// TestStorePut verifies mutable link writes and key validation.
// See openspec/specs/storage/spec.md, LNK-16, IF-2 and IF-4.
func TestStorePut(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	ctx := context.Background()
	data := c.Data() // the data bucket aegis, where mutable links live

	key, first, second := "link.lt1", []byte(`{"state":"open","episode":"1"}`), []byte(`{"state":"closed","episode":"2"}`)
	r1, err := data.Put(ctx, key, first)
	if err != nil {
		t.Fatalf("first Put: %v", err)
	}
	if r1 == 0 {
		t.Fatal("first Put returned revision 0")
	}
	// Put on the same key overwrites it and returns a higher revision.
	r2, err := data.Put(ctx, key, second)
	if err != nil {
		t.Fatalf("second Put: %v", err)
	}
	if r2 <= r1 {
		t.Fatalf("second Put returned revision %d, want > %d", r2, r1)
	}
	e, err := data.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get after Put: %v", err)
	}
	if !bytes.Equal(e.Value, second) || e.Revision != r2 {
		t.Fatalf("Get after Put = %q rev %d, want %q rev %d", e.Value, e.Revision, second, r2)
	}

	// An invalid key writes nothing.
	for _, bad := range []string{"link..x", ".x", "x y"} {
		t.Run(bad, func(t *testing.T) {
			before := bucketMsgs(t, js, "aegis")
			if _, err := data.Put(ctx, bad, first); !errors.Is(err, store.ErrInvalidKey) {
				t.Fatalf("Put(%q): %v, want ErrInvalidKey", bad, err)
			}
			if after := bucketMsgs(t, js, "aegis"); after != before {
				t.Fatalf("Put(%q) wrote: bucket messages %d -> %d", bad, before, after)
			}
		})
	}

	// A value over the server's maximum payload writes nothing; the key keeps
	// its value.
	max := c.nc.MaxPayload()
	before := bucketMsgs(t, js, "aegis")
	if _, err := data.Put(ctx, key, bytes.Repeat([]byte("a"), int(max)+1)); !errors.Is(err, store.ErrTooLarge) {
		t.Fatalf("Put of %d bytes: %v, want ErrTooLarge", max+1, err)
	}
	if after := bucketMsgs(t, js, "aegis"); after != before {
		t.Fatalf("a too large Put wrote: bucket messages %d -> %d", before, after)
	}
	if e, err := data.Get(ctx, key); err != nil || !bytes.Equal(e.Value, second) {
		t.Fatalf("after a too large Put the key holds %q %v, want %q", e.Value, err, second)
	}

	// Create on the key after Put still returns ErrExists.
	if _, err := data.Create(ctx, key, first); !errors.Is(err, store.ErrExists) {
		t.Fatalf("Create after Put: %v, want ErrExists", err)
	}
}

// TestStoreGet verifies present and absent read results.
// See openspec/specs/storage/spec.md, IF-3.
func TestStoreGetMissing(t *testing.T) {
	c, _, _ := openTest(t)
	for _, st := range []store.Store{c.Records(), c.Data()} {
		if _, err := st.Get(context.Background(), "record.absent"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Get on an absent key: %v, want ErrNotFound", err)
		}
	}
}

// TestStoreKeyValidation verifies the complete accepted key grammar.
// See openspec/specs/storage/spec.md, IF-4.
func TestStoreInvalidKey(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	for _, key := range []string{"record..x", ".x", "x y"} {
		t.Run(key, func(t *testing.T) {
			before := bucketMsgs(t, js, "aegis_records")
			if _, err := c.Records().Create(context.Background(), key, []byte(`{}`)); !errors.Is(err, store.ErrInvalidKey) {
				t.Fatalf("Create(%q): %v, want ErrInvalidKey", key, err)
			}
			if after := bucketMsgs(t, js, "aegis_records"); after != before {
				t.Fatalf("Create(%q) wrote: bucket messages %d -> %d", key, before, after)
			}
		})
	}
}
