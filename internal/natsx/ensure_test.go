package natsx

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// TestEnsure verifies creation and compatibility handling for streams and buckets.
// See openspec/specs/storage/spec.md, IF-14.
func TestEnsureStores(t *testing.T) {
	ctx := context.Background()

	t.Run("create_then_reuse", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		lb := &logBuf{}
		c, err := Open(ctx, testConfig(s, lb))
		if err != nil {
			t.Fatalf("Open on an empty server: %v", err)
		}
		c.Close()
		want := map[string]struct {
			subjects []string
			maxAge   time.Duration
		}{
			"AEGIS":            {[]string{"aegis.>"}, 0},
			"KV_aegis":         {nil, 0},
			"KV_aegis_records": {nil, 168 * time.Hour},
			"KV_aegis_outbox":  {nil, 168 * time.Hour},
		}
		before := map[string]jetstream.StreamInfo{}
		for name, w := range want {
			info := streamInfo(t, js, name)
			if info.Config.Storage != jetstream.FileStorage {
				t.Errorf("%s storage %s, want file", name, info.Config.Storage)
			}
			if info.Config.MaxAge != w.maxAge {
				t.Errorf("%s max age %s, want %s", name, info.Config.MaxAge, w.maxAge)
			}
			if w.subjects != nil && !slices.Equal(info.Config.Subjects, w.subjects) {
				t.Errorf("%s subjects %v, want %v", name, info.Config.Subjects, w.subjects)
			}
			before[name] = info
		}
		ready := lb.find("store ready")
		if len(ready) != 4 {
			t.Fatalf("%d store ready lines, want 4:\n%s", len(ready), lb)
		}
		wantKeys(t, ready, "store", "kind", "created")
		for i, w := range [][2]string{{"AEGIS", "stream"}, {"aegis", "bucket"}, {"aegis_records", "bucket"}, {"aegis_outbox", "bucket"}} {
			if ready[i].String("store") != w[0] || ready[i].String("kind") != w[1] || ready[i].String("created") != "true" {
				t.Errorf("store ready line %d = %v, want store %s kind %s created true", i, ready[i].Fields, w[0], w[1])
			}
		}

		// A second Open succeeds and changes nothing.
		lb2 := &logBuf{}
		c2, err := Open(ctx, testConfig(s, lb2))
		if err != nil {
			t.Fatalf("second Open: %v", err)
		}
		c2.Close()
		for name := range want {
			after := streamInfo(t, js, name)
			if !after.Created.Equal(before[name].Created) || !configEqual(after.Config, before[name].Config) {
				t.Errorf("%s changed by the second Open:\nbefore %+v\nafter  %+v", name, before[name].Config, after.Config)
			}
		}
		for _, l := range lb2.find("store ready") {
			if l.String("created") != "false" {
				t.Errorf("second Open: %v, want created false", l.Fields)
			}
		}
		if n := len(lb2.find("store ready")); n != 4 {
			t.Errorf("second Open wrote %d store ready lines, want 4", n)
		}
		if d := lb2.find("store property differs"); len(d) != 0 {
			t.Errorf("second Open wrote %d store property differs lines", len(d))
		}
		lb.checkTable(t)
		lb2.checkTable(t)
	})

	// A mismatch in storage, subjects or TTL stops the start and names the store
	// and the property.
	for _, tc := range []struct {
		name     string
		prepare  func(t *testing.T, js jetstream.JetStream)
		store    string
		property string
	}{
		{"records_ttl", func(t *testing.T, js jetstream.JetStream) {
			createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis_records", TTL: time.Hour, Storage: jetstream.FileStorage})
		}, "aegis_records", "ttl"},
		{"outbox_ttl", func(t *testing.T, js jetstream.JetStream) {
			createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis_outbox", TTL: time.Hour, Storage: jetstream.FileStorage})
		}, "aegis_outbox", "ttl"},
		{"stream_subjects", func(t *testing.T, js jetstream.JetStream) {
			createStream(t, js, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"other.>"}, Storage: jetstream.FileStorage})
		}, "AEGIS", "subjects"},
		{"data_storage", func(t *testing.T, js jetstream.JetStream) {
			createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis", Storage: jetstream.MemoryStorage})
		}, "aegis", "storage"},
	} {
		t.Run("mismatch_"+tc.name, func(t *testing.T) {
			s := testnats.Start(t)
			js := inspect(t, s)
			tc.prepare(t, js)
			lb := &logBuf{}
			c, err := Open(ctx, testConfig(s, lb))
			if err == nil {
				c.Close()
				t.Fatal("Open succeeded on a mismatching store")
			}
			msg := err.Error()
			if !strings.Contains(msg, "store "+tc.store+" ") || !strings.Contains(msg, "property "+tc.property+" ") {
				t.Fatalf("Open error %q does not name store %s and property %s", msg, tc.store, tc.property)
			}
			lb.checkTable(t)
		})
	}

	// Other differing properties emit one WARN line each and startup continues.
	// See openspec/specs/storage/spec.md, IF-14.
	t.Run("other_properties_warn", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		createStream(t, js, jetstream.StreamConfig{Name: "AEGIS", Subjects: []string{"aegis.>"}, Storage: jetstream.FileStorage, Duplicates: time.Minute, MaxMsgs: 1000})
		createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis", Storage: jetstream.FileStorage, History: 5})
		createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis_records", Storage: jetstream.FileStorage, TTL: 168 * time.Hour, MaxValueSize: 1024})
		lb := &logBuf{}
		c, err := Open(ctx, testConfig(s, lb))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		c.Close()
		lines := lb.find("store property differs")
		wantKeys(t, lines, "store", "property", "want", "have")
		var got []string
		for _, l := range lines {
			if l.Level != "WARN" {
				t.Errorf("level %s, want WARN", l.Level)
			}
			got = append(got, l.String("store")+" "+l.String("property")+" "+l.String("want")+" "+l.String("have"))
		}
		want := []string{
			"AEGIS duplicate_window 2m0s 1m0s",
			"AEGIS max_msgs -1 1000",
			"aegis history 1 5",
			"aegis_records max_value_size -1 1024",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("store property differs lines:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		lb.checkTable(t)
	})
}

func streamInfo(t *testing.T, js jetstream.JetStream, name string) jetstream.StreamInfo {
	t.Helper()
	s, err := js.Stream(context.Background(), name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info %s: %v", name, err)
	}
	return *info
}

func configEqual(a, b jetstream.StreamConfig) bool {
	return a.Name == b.Name && slices.Equal(a.Subjects, b.Subjects) && a.Storage == b.Storage &&
		a.MaxAge == b.MaxAge && a.Duplicates == b.Duplicates && a.MaxMsgs == b.MaxMsgs &&
		a.MaxBytes == b.MaxBytes && a.MaxMsgsPerSubject == b.MaxMsgsPerSubject && a.MaxMsgSize == b.MaxMsgSize &&
		a.MaxConsumers == b.MaxConsumers && a.Retention == b.Retention && a.Discard == b.Discard && a.Replicas == b.Replicas
}

func createStream(t *testing.T, js jetstream.JetStream, cfg jetstream.StreamConfig) {
	t.Helper()
	if _, err := js.CreateStream(context.Background(), cfg); err != nil {
		t.Fatalf("CreateStream %s: %v", cfg.Name, err)
	}
}

func createKV(t *testing.T, js jetstream.JetStream, cfg jetstream.KeyValueConfig) {
	t.Helper()
	if _, err := js.CreateKeyValue(context.Background(), cfg); err != nil {
		t.Fatalf("CreateKeyValue %s: %v", cfg.Bucket, err)
	}
}
