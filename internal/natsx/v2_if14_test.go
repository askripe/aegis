package natsx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIF14StoreCompatibilityAtStartup(t *testing.T) {
	t.Run("ingress_touches_no_bucket", func(t *testing.T) {
		s, lb, cfg := prepareIngress(t, func(cfg *Config, _ *jetstream.StreamConfig) { cfg.CheckOnly = true })
		c, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("ingress Open: %v\n%s", err, lb.String())
		}
		c.Close()
		if names := streamNames(t, s); !slices.Equal(names, []string{"AEGIS"}) {
			t.Fatalf("streams after ingress startup = %v, want only AEGIS", names)
		}
		if !s.ConsumerExists("AEGIS", "stage-ingest") {
			t.Fatal("ingress did not retain the stage-ingest consumer it checked")
		}
	})

	t.Run("short_duplicate_window", func(t *testing.T) {
		_, _, cfg := prepareIngress(t, func(_ *Config, sc *jetstream.StreamConfig) { sc.Duplicates = 2 * time.Minute })
		c, err := Open(context.Background(), cfg)
		if err == nil {
			c.Close()
			t.Fatal("ingress Open succeeded with duplicate window below dedup window")
		}
		if !strings.Contains(err.Error(), "duplicate_window") {
			t.Fatalf("error %q does not name duplicate_window", err)
		}
	})

	t.Run("data_bucket_with_TTL", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis", TTL: ServiceTTL, LimitMarkerTTL: time.Minute, Storage: jetstream.FileStorage})
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role = RoleHost
		cfg.Replicas = 1
		c, err := Open(context.Background(), cfg)
		if err == nil {
			c.Close()
			t.Fatal("host Open succeeded with data bucket TTL")
		}
		if !strings.Contains(err.Error(), "aegis") || !strings.Contains(err.Error(), "TTL") {
			t.Fatalf("error %q does not name data bucket and TTL", err)
		}
	})

	for _, tc := range []struct {
		name     string
		store    string
		property string
		prepare  func(*testing.T, jetstream.JetStream, Config)
	}{
		{
			name: "process_bucket_memory_storage", store: "aegis_proc", property: "storage",
			prepare: func(t *testing.T, js jetstream.JetStream, cfg Config) {
				createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis_proc", TTL: ServiceTTL, History: 1, Storage: jetstream.MemoryStorage, Replicas: cfg.Replicas})
			},
		},
		{
			name: "stream_memory_storage", store: "AEGIS", property: "storage",
			prepare: func(t *testing.T, js jetstream.JetStream, cfg Config) {
				sc := v2TestStreamConfig(cfg)
				sc.Storage = jetstream.MemoryStorage
				sc.MaxBytes = mib
				createStream(t, js, sc)
			},
		},
		{
			name: "stream_other_subjects", store: "AEGIS", property: "subjects",
			prepare: func(t *testing.T, js jetstream.JetStream, cfg Config) {
				sc := v2TestStreamConfig(cfg)
				sc.Subjects = []string{"other.>"}
				createStream(t, js, sc)
			},
		},
		{
			name: "stream_TTL", store: "AEGIS", property: "TTL",
			prepare: func(t *testing.T, js jetstream.JetStream, cfg Config) {
				sc := v2TestStreamConfig(cfg)
				sc.MaxAge = 24 * time.Hour
				createStream(t, js, sc)
			},
		},
		{
			name: "blob_store_memory_storage", store: "aegis_blobs", property: "storage",
			prepare: func(t *testing.T, js jetstream.JetStream, cfg Config) {
				if _, err := js.CreateObjectStore(context.Background(), jetstream.ObjectStoreConfig{Bucket: cfg.BlobBucket, TTL: ServiceTTL, Storage: jetstream.MemoryStorage, Replicas: cfg.Replicas}); err != nil {
					t.Fatalf("CreateObjectStore %s: %v", cfg.BlobBucket, err)
				}
			},
		},
		{
			name: "blob_store_TTL", store: "aegis_blobs", property: "TTL",
			prepare: func(t *testing.T, js jetstream.JetStream, cfg Config) {
				if _, err := js.CreateObjectStore(context.Background(), jetstream.ObjectStoreConfig{Bucket: cfg.BlobBucket, TTL: 24 * time.Hour, Storage: jetstream.FileStorage, Replicas: cfg.Replicas}); err != nil {
					t.Fatalf("CreateObjectStore %s: %v", cfg.BlobBucket, err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testnats.Start(t)
			js := inspect(t, s)
			lb := &logBuf{}
			cfg := testConfig(s, lb)
			cfg.Role, cfg.Replicas = RoleHost, 1
			if err := validateV2Config(&cfg); err != nil {
				t.Fatalf("validate host config: %v", err)
			}
			tc.prepare(t, js, cfg)
			c, err := Open(context.Background(), cfg)
			if err == nil {
				c.Close()
				t.Fatalf("host Open succeeded with incompatible %s %s", tc.store, tc.property)
			}
			if !strings.Contains(err.Error(), tc.store) || !strings.Contains(err.Error(), tc.property) {
				t.Fatalf("error %q does not name %s and %s", err, tc.store, tc.property)
			}
		})
	}

	t.Run("stream_discard_old_is_incompatible", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role, cfg.Replicas = RoleHost, 1
		cfg.DuplicateWindow = DefaultDuplicateWindow
		sc := v2TestStreamConfig(cfg)
		sc.Discard = jetstream.DiscardOld
		createStream(t, js, sc)
		c, err := Open(context.Background(), cfg)
		if err == nil {
			c.Close()
			t.Fatal("host started with discard-old stream")
		}
		if !strings.Contains(err.Error(), "discard") {
			t.Fatalf("error %q does not name discard policy", err)
		}
	})

	t.Run("limiter_prefix_in_effects_bucket", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		effects := mustV2Store(t, c, store.KindEffects)
		if _, err := effects.Create(context.Background(), "defer.cmd-1", []byte("{}")); err != nil {
			t.Fatalf("defer write rejected: %v", err)
		}
		if _, err := effects.Create(context.Background(), "rl.youtrack.write", []byte("{}")); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("rl write in effects: %v, want ErrKeyNotAllowed", err)
		}
		if _, err := effects.Get(context.Background(), "rl.youtrack.write"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("rejected limiter key exists: %v", err)
		}
	})

	t.Run("ticket_record_prefix_in_data_bucket", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		if _, err := c.Data().Create(context.Background(), "tkr.H.4868", []byte(`{"state":"open"}`)); err != nil {
			t.Fatalf("tkr write rejected: %v", err)
		}
		if _, err := c.Data().Create(context.Background(), "tkx.H.4868", []byte("{}")); !errors.Is(err, store.ErrKeyNotAllowed) {
			t.Fatalf("tkx write: %v, want ErrKeyNotAllowed", err)
		}
		if _, err := c.Data().Get(context.Background(), "tkx.H.4868"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("rejected tkx key exists: %v", err)
		}
	})

	t.Run("limiter_pause_survives_90_minutes", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, nil)
		// Hosts do not ensure the limiter; an effector does.
		if _, ok := c.Bucket(store.KindRate); ok {
			t.Fatal("host unexpectedly ensured aegis_rate")
		}
		eff, _, _ := openV2Test(t, RoleEffector, nil)
		rate := mustV2Store(t, eff, store.KindRate)
		if _, err := rate.Create(context.Background(), "rl.youtrack.write", []byte(`{"blocked":true}`)); err != nil {
			t.Fatal(err)
		}
		entry, err := rate.Get(context.Background(), "rl.youtrack.write")
		if err != nil {
			t.Fatalf("limiter value missing: %v", err)
		}
		info := streamInfo(t, eff.js, "KV_aegis_rate")
		if info.Config.MaxAge != RateTTL {
			t.Fatalf("aegis_rate TTL = %s, want 24h", info.Config.MaxAge)
		}
		clock := store.NewServerClock()
		oldServerWrite := entry.Created.Add(-90 * time.Minute)
		clock.Observe(oldServerWrite)
		if !serverAlive(clock, oldServerWrite, RateTTL) {
			t.Fatal("90-minute idle limiter pause expired before its 24h TTL")
		}
	})

	t.Run("configured_stream_size", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, func(cfg *Config) {
			cfg.MaxBytes = map[string]int64{store.KindStream: 8 * gib}
		})
		info := streamInfo(t, c.js, "AEGIS")
		if info.Config.MaxBytes != 8*gib || info.Config.MaxAge != StreamTTL || info.Config.Discard != jetstream.DiscardNew || info.Config.Duplicates != DefaultDuplicateWindow {
			t.Fatalf("stream config = %+v, want 8GiB, 30d, discard new, 10m", info.Config)
		}
	})

	t.Run("platform_values_own_existing_store", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role = RoleHost
		cfg.Replicas = 1
		cfg.DuplicateWindow = DefaultDuplicateWindow
		cfg.MaxBytes = map[string]int64{store.KindStream: 8 * gib}
		sc := v2TestStreamConfig(cfg)
		sc.MaxBytes = 6 * gib
		createStream(t, js, sc)
		before := streamInfo(t, js, "AEGIS").Config
		c, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Open: %v\n%s", err, lb.String())
		}
		c.Close()
		after := streamInfo(t, js, "AEGIS").Config
		if !configEqual(before, after) || after.MaxBytes != 6*gib {
			t.Fatalf("existing stream changed:\nbefore %+v\nafter %+v", before, after)
		}
		var found bool
		for _, line := range lb.find("store property differs") {
			if line.String("store") == "AEGIS" && line.String("property") == "max_bytes" && line.Level == "WARN" {
				found = true
			}
		}
		if !found {
			t.Fatalf("no max_bytes warning:\n%s", lb.String())
		}
	})

	t.Run("existing_bucket_differences_warn_without_repair", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis_catalog", History: 1, MaxBytes: mib, Storage: jetstream.FileStorage})
		before := streamInfo(t, js, "KV_aegis_catalog").Config
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role, cfg.Replicas = RoleHost, 1
		c, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		c.Close()
		after := streamInfo(t, js, "KV_aegis_catalog").Config
		if !configEqual(before, after) || after.MaxMsgsPerSubject != 1 || after.MaxBytes != mib {
			t.Fatalf("catalog was repaired:\nbefore %+v\nafter %+v", before, after)
		}
		warnings := lb.find("store property differs")
		var historyWarning, sizeWarning bool
		for _, line := range warnings {
			if line.String("store") == "aegis_catalog" && line.String("property") == "history" {
				historyWarning = true
			}
			if line.String("store") == "aegis_catalog" && line.String("property") == "max_bytes" {
				sizeWarning = true
			}
		}
		if !historyWarning || !sizeWarning {
			t.Fatalf("catalog warnings = %v", warnings)
		}
	})

	t.Run("check_only_never_creates", func(t *testing.T) {
		s := testnats.Start(t)
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role = RoleHost
		cfg.Replicas = 1
		cfg.CheckOnly = true
		c, err := Open(context.Background(), cfg)
		if err == nil {
			c.Close()
			t.Fatal("check-only Open created an absent store")
		}
		if names := streamNames(t, s); len(names) != 0 {
			t.Fatalf("check-only startup created streams %v", names)
		}
	})

	t.Run("full_stream_rejects_without_discard_and_reports_saturation", func(t *testing.T) {
		c, _, _ := openV2Test(t, RoleHost, func(cfg *Config) {
			cfg.MaxBytes = map[string]int64{store.KindStream: 1024}
		})
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		consume(t, c, bus.ConsumerSpec{Name: "ticket", Subject: "aegis.ticket"}, func(context.Context, bus.Message) error {
			once.Do(func() { close(entered) })
			<-release
			return nil
		})
		first := publishV2(t, c, bus.Publication{Subject: "aegis.ticket", MsgID: "full:first", Data: bytes.Repeat([]byte("x"), 700)})
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("ticket message was not delivered")
		}
		_, err := c.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.ticket", MsgID: "full:second", Data: bytes.Repeat([]byte("y"), 700)})
		if !errors.Is(err, bus.ErrStreamFull) {
			close(release)
			t.Fatalf("second publish = %v, want ErrStreamFull", err)
		}
		info := streamInfo(t, c.js, "AEGIS")
		if info.State.Msgs != 1 || info.State.LastSeq != first.Sequence {
			close(release)
			t.Fatalf("full stream state = %+v, want original message retained", info.State)
		}
		saturation, err := c.BusV2().Saturation(context.Background())
		if err != nil || !saturation.AboveThreshold || saturation.Ratio <= bus.StreamAlertThreshold || saturation.Messages != 1 {
			close(release)
			t.Fatalf("saturation = %+v, %v; want alert above 70%%", saturation, err)
		}
		close(release)
		eventuallyWithin(t, "ticket acknowledgement", func() bool { return consumerInfo(t, c.js, "ticket").NumAckPending == 0 })
		stream, err := c.js.Stream(context.Background(), "AEGIS")
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Purge(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.ticket", MsgID: "full:recovered", Data: []byte("ok")}); err != nil {
			t.Fatalf("publish did not recover after space was released: %v", err)
		}
	})

	t.Run("role_store_table_and_no_extra_buckets", func(t *testing.T) {
		c, s, _ := openV2Test(t, RoleHost, nil)
		for _, kind := range roleKinds(Config{Role: RoleHost}) {
			spec := makeBucketSpec(Config{KVBucket: "aegis", RecordsBucket: "aegis_records"}, kind)
			info := streamInfo(t, c.js, "KV_"+spec.name).Config
			if info.Storage != jetstream.FileStorage || info.MaxAge != spec.ttl || info.MaxMsgsPerSubject != int64(spec.history) || info.MaxBytes != spec.maxSize || info.Replicas != 1 {
				t.Errorf("%s config = %+v, want %+v", kind, info, spec)
			}
			if kind == store.KindData && !info.AllowMsgTTL {
				t.Error("data bucket does not allow per-message TTL")
			}
		}
		objects := streamInfo(t, c.js, "OBJ_aegis_blobs").Config
		if objects.MaxAge != ServiceTTL || objects.MaxBytes != 2*gib || objects.Storage != jetstream.FileStorage {
			t.Errorf("object store config = %+v", objects)
		}
		blob := []byte("reconciliation-report")
		if _, err := c.Blobs().PutBytes(context.Background(), "ticket/report", blob); err != nil {
			t.Fatalf("Object Store PutBytes: %v", err)
		}
		if got, err := c.Blobs().GetBytes(context.Background(), "ticket/report"); err != nil || !bytes.Equal(got, blob) {
			t.Fatalf("Object Store GetBytes = %q, %v", got, err)
		}
		if names := streamNames(t, s); len(names) != 11 {
			t.Fatalf("host created %d streams (%v), want exactly stream + 9 KV + object", len(names), names)
		}

		dry, _, _ := openV2Test(t, RoleEffector, func(cfg *Config) { cfg.DryRun = true })
		shadow := streamInfo(t, dry.js, "KV_aegis_shadow_effects").Config
		effects := streamInfo(t, dry.js, "KV_aegis_effects").Config
		if shadow.MaxAge != effects.MaxAge || shadow.MaxBytes != effects.MaxBytes || shadow.MaxMsgsPerSubject != effects.MaxMsgsPerSubject {
			t.Fatalf("shadow effects config %+v differs from effects %+v", shadow, effects)
		}
		if _, err := dry.js.Stream(context.Background(), "KV_aegis"); !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatalf("effector created data bucket: %v", err)
		}
	})

	t.Run("concurrent_create_if_absent", func(t *testing.T) {
		s := testnats.Start(t)
		lb := &logBuf{}
		const instances = 6
		var wg sync.WaitGroup
		errs := make(chan error, instances)
		conns := make(chan *Conn, instances)
		for range instances {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cfg := testConfig(s, lb)
				cfg.Role = RoleHost
				cfg.Replicas = 1
				c, err := Open(context.Background(), cfg)
				if err != nil {
					errs <- err
					return
				}
				conns <- c
			}()
		}
		wg.Wait()
		close(errs)
		close(conns)
		for err := range errs {
			t.Errorf("concurrent Open: %v", err)
		}
		for c := range conns {
			c.Close()
		}
		if names := streamNames(t, s); len(names) != 11 {
			t.Fatalf("concurrent ensure created streams %v", names)
		}
	})

	t.Run("effects_allowlist_includes_required_bridge_only", func(t *testing.T) {
		policy, ok := store.PolicyForKind(store.KindEffects)
		if !ok {
			t.Fatal("missing effects policy")
		}
		for _, key := range []string{"done.c", "sent.c", "mark.h", "defer.c", "pre.c", "cancel.c", "bridge.cmd-1.1"} {
			if err := policy.CheckKey(key); err != nil {
				t.Errorf("allowed effects key %s: %v", key, err)
			}
		}
		for _, key := range []string{"rl.x", "unknown.x", "done.", " member.x"} {
			if err := policy.CheckKey(key); !errors.Is(err, store.ErrKeyNotAllowed) {
				t.Errorf("forbidden effects key %q: %v", key, err)
			}
		}
	})
}

func TestIF14StoreTableDefaults(t *testing.T) {
	// Independent transcription of the IF-14 capacity table; production uses
	// defaultMaxBytes when it creates an absent store.
	wantSizes := map[string]int64{
		store.KindStream:   6 * gib,
		store.KindData:     4 * gib,
		store.KindRecords:  1 * gib,
		store.KindProc:     2 * gib,
		store.KindEffects:  1 * gib,
		store.KindOutbox:   256 * mib,
		store.KindTimers:   64 * mib,
		store.KindLocks:    16 * mib,
		store.KindRate:     16 * mib,
		store.KindRegistry: 16 * mib,
		store.KindCatalog:  16 * mib,
		store.KindBlobs:    2 * gib,
		shadowEffectsKind:  1 * gib,
	}
	if len(defaultMaxBytes) != len(wantSizes) {
		t.Fatalf("capacity table has %d rows, want %d: %+v", len(defaultMaxBytes), len(wantSizes), defaultMaxBytes)
	}
	for kind, want := range wantSizes {
		if got := defaultMaxBytes[kind]; got != want {
			t.Errorf("%s max_bytes = %d, want %d", kind, got, want)
		}
	}
	for _, tc := range []struct {
		kind    string
		ttl     time.Duration
		history uint8
	}{
		{store.KindData, 0, 1}, {store.KindRecords, ServiceTTL, 1}, {store.KindProc, ServiceTTL, 1},
		{store.KindEffects, ServiceTTL, 1}, {store.KindOutbox, ServiceTTL, 1}, {store.KindTimers, 0, 1},
		{store.KindLocks, LocksTTL, 1}, {store.KindRate, RateTTL, 1}, {store.KindRegistry, RegistryTTL, 1}, {store.KindCatalog, 0, 5},
	} {
		t.Run(fmt.Sprint(tc.kind), func(t *testing.T) {
			spec := makeBucketSpec(Config{}, tc.kind)
			if spec.ttl != tc.ttl || spec.history != tc.history || spec.maxSize != wantSizes[tc.kind] {
				t.Fatalf("spec = %+v, want ttl %s history %d size %d", spec, tc.ttl, tc.history, wantSizes[tc.kind])
			}
		})
	}
}
