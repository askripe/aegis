package natsx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

func TestSTR4ReplicationProfile(t *testing.T) {
	t.Run("configuration_validation", func(t *testing.T) {
		cfg := Config{Role: RoleHost}
		if err := validateV2Config(&cfg); err != nil || cfg.Replicas != 3 {
			t.Fatalf("default replicas = %d, %v; want 3", cfg.Replicas, err)
		}
		for _, replicas := range []int{1, 3, 5} {
			cfg := Config{Role: RoleHost, Replicas: replicas}
			if err := validateV2Config(&cfg); err != nil {
				t.Errorf("replicas %d rejected: %v", replicas, err)
			}
		}
		for _, replicas := range []int{-1, 2, 4, 6} {
			cfg := Config{Role: RoleHost, Replicas: replicas}
			if err := validateV2Config(&cfg); err == nil {
				t.Errorf("replicas %d accepted", replicas)
			}
		}
	})

	t.Run("three_node_cluster_profile_and_lower_replica_warning", func(t *testing.T) {
		cluster := testnats.StartThreeNode(t)
		lb := &logBuf{}
		cfg := testConfig(cluster.Servers[0], lb)
		cfg.URL = cluster.URL()
		cfg.Role = RoleHost // Replicas zero exercises the production default R3.
		c, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Open R3 cluster: %v\n%s", err, lb.String())
		}
		js := inspect(t, cluster.Servers[0])
		if info := streamInfo(t, js, "AEGIS").Config; info.Replicas != 3 {
			t.Fatalf("AEGIS replicas = %d, want 3", info.Replicas)
		}
		for _, kind := range roleKinds(cfg) {
			spec := makeBucketSpec(cfg, kind)
			if info := streamInfo(t, js, "KV_"+spec.name).Config; info.Replicas != 3 {
				t.Errorf("%s replicas = %d, want 3", kind, info.Replicas)
			}
		}
		if info := streamInfo(t, js, "OBJ_aegis_blobs").Config; info.Replicas != 3 {
			t.Fatalf("object store replicas = %d, want 3", info.Replicas)
		}
		// STR-7's default-replica scenario is also an actual R3 bucket assertion.
		if info := streamInfo(t, js, "KV_aegis_outbox").Config; info.Replicas != 3 {
			t.Fatalf("default aegis_outbox replicas = %d, want 3", info.Replicas)
		}
		second, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("second R3 host: %v", err)
		}
		// Each round creates a fresh key and races both hosts' CAS from its
		// revision at once. nats-server can refuse every CAS of a round while
		// the acknowledged Create is still being applied, so a round without a
		// winner is repeated on a new key (at most five rounds); a won round
		// must have exactly one winner and ErrRevision for the other host.
		const maxCASRounds = 5
		raceRounds := func(name string, write func(conn *Conn, key string, revision uint64) error) {
			for round := 1; round <= maxCASRounds; round++ {
				key := fmt.Sprintf("link.cluster-race.%s.%d", name, round)
				revision, err := c.Data().Create(context.Background(), key, []byte("initial"))
				if err != nil {
					t.Fatalf("%s round %d: create: %v", name, round, err)
				}
				start := make(chan struct{})
				casErrors := make(chan error, 2)
				for _, conn := range []*Conn{c, second} {
					go func(conn *Conn) {
						<-start
						casErrors <- write(conn, key, revision)
					}(conn)
				}
				close(start)
				var winners, conflicts int
				for range 2 {
					err := <-casErrors
					switch {
					case err == nil:
						winners++
					case errors.Is(err, store.ErrRevision):
						conflicts++
					default:
						t.Fatalf("R3 CAS %s round %d: %v", name, round, err)
					}
				}
				if winners == 0 {
					t.Logf("R3 CAS %s round %d: winners 0 conflicts %d; repeating on a fresh key", name, round, conflicts)
					continue
				}
				if winners != 1 || conflicts != 1 {
					t.Fatalf("R3 CAS %s round %d: winners %d conflicts %d, want one each", name, round, winners, conflicts)
				}
				return
			}
			t.Fatalf("R3 CAS %s: no round had a winner in %d rounds", name, maxCASRounds)
		}
		raceRounds("update", func(conn *Conn, key string, revision uint64) error {
			_, err := conn.Data().Update(context.Background(), key, []byte("winner"), revision)
			return err
		})
		raceRounds("delete", func(conn *Conn, key string, revision uint64) error {
			return conn.Data().Delete(context.Background(), key, revision)
		})
		second.Close()
		c.Close()

		// Replace only the registry with an R1 store. Startup must warn and leave
		// that platform-owned setting untouched.
		if err := js.DeleteStream(context.Background(), "KV_aegis_registry"); err != nil {
			t.Fatal(err)
		}
		registrySpec := makeBucketSpec(cfg, store.KindRegistry)
		createKV(t, js, jetstream.KeyValueConfig{
			Bucket: registrySpec.name, TTL: registrySpec.ttl, History: registrySpec.history,
			MaxBytes: registrySpec.maxSize, Storage: jetstream.FileStorage, Replicas: 1,
		})
		lb2 := &logBuf{}
		cfg.Logger = lb2.logger()
		c2, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Open with lower registry replicas: %v\n%s", err, lb2.String())
		}
		c2.Close()
		if got := streamInfo(t, js, "KV_aegis_registry").Config.Replicas; got != 1 {
			t.Fatalf("aegis repaired registry replicas to %d, want unchanged 1", got)
		}
		lines := lb2.find("replicas below profile")
		if len(lines) != 1 || lines[0].Level != "WARN" || lines[0].String("store") != "aegis_registry" || lines[0].String("want") != "3" || lines[0].String("have") != "1" {
			t.Fatalf("replicas below profile lines = %v\n%s", lines, lb2.String())
		}
	})
}

func TestSTR7RecordLocationForProcessTypes(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()

	t.Run("link_record_readable_by_v1", func(t *testing.T) {
		value := []byte(`{"state":"open","ticket":"DEMO-12","episode":"4711","revision_bookkeeping":{"slot":2},"event_window":[10,11]}`)
		if _, err := c.Data().Create(ctx, "link.H", value); err != nil {
			t.Fatal(err)
		}
		entry, err := c.Data().Get(ctx, "link.H")
		if err != nil {
			t.Fatal(err)
		}
		var v1 struct {
			State   string `json:"state"`
			Ticket  string `json:"ticket"`
			Episode string `json:"episode"`
		}
		if err := json.Unmarshal(entry.Value, &v1); err != nil {
			t.Fatal(err)
		}
		if v1.State != "open" || v1.Ticket != "DEMO-12" || v1.Episode != "4711" {
			t.Fatalf("v1 view = %+v", v1)
		}
	})

	t.Run("open_link_has_no_expiry_or_idle_timer", func(t *testing.T) {
		info := streamInfo(t, c.js, "KV_aegis").Config
		if info.MaxAge != 0 {
			t.Fatalf("data bucket TTL = %s, want none", info.MaxAge)
		}
		message := lastStoreMessage(t, c, "aegis", "link.H")
		if ttl := message.Header.Get(jetstream.MsgTTLHeader); ttl != "" {
			t.Fatalf("link.H carries TTL %q", ttl)
		}
		timers := mustV2Store(t, c, store.KindTimers)
		entries, err := store.List(ctx, timers, "t.")
		if err != nil {
			t.Fatalf("list timer keys: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("open link has idle timer entries: %+v", entries)
		}
		if _, err := c.Data().Get(ctx, "link.H"); err != nil {
			t.Fatalf("open link expired: %v", err)
		}
	})

	t.Run("ticket_record_outside_process_bucket", func(t *testing.T) {
		if _, err := c.Data().Create(ctx, "tkr.H.4868", []byte(`{"state":"open","ticket":"DEMO-12"}`)); err != nil {
			t.Fatal(err)
		}
		if ttl := lastStoreMessage(t, c, "aegis", "tkr.H.4868").Header.Get(jetstream.MsgTTLHeader); ttl != "" {
			t.Fatalf("ticket record carries TTL %q", ttl)
		}
		if got := streamInfo(t, c.js, "KV_aegis_proc").Config.MaxAge; got != ServiceTTL {
			t.Fatalf("process bucket TTL = %s, want 7d", got)
		}
		proc := mustV2Store(t, c, store.KindProc)
		if _, err := proc.Get(ctx, "proc.ticket.H.4868"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("ticket record was copied to aegis_proc: %v", err)
		}
		if _, err := c.Data().Get(ctx, "tkr.H.4868"); err != nil {
			t.Fatalf("ticket record missing from no-TTL data bucket: %v", err)
		}
	})

	t.Run("default_replicas_and_outbox_name", func(t *testing.T) {
		cfg := Config{Role: RoleHost}
		if err := validateV2Config(&cfg); err != nil || cfg.Replicas != 3 {
			t.Fatalf("default replicas = %d, %v", cfg.Replicas, err)
		}
		if got := makeBucketSpec(cfg, store.KindOutbox).name; got != "aegis_outbox" {
			t.Fatalf("default outbox = %q", got)
		}
	})
}

func TestSTR8MembershipKeyTTL(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()
	data := c.Data()

	t.Run("membership_and_compaction_get_ttl_but_link_does_not", func(t *testing.T) {
		for _, key := range []string{"member.H.4711.R.0", "memberc.H.4711"} {
			if _, err := data.Create(ctx, key, []byte(`{"link":"H"}`)); err != nil {
				t.Fatalf("Create(%s): %v", key, err)
			}
			header := lastStoreMessage(t, c, "aegis", key).Header.Get(jetstream.MsgTTLHeader)
			ttl, err := time.ParseDuration(header)
			if err != nil || ttl != DefaultMemberTTL {
				t.Fatalf("%s Nats-TTL = %q (%s), want 120d", key, header, err)
			}
		}
		for _, key := range []string{"link.TTL", "tkr.TTL.1", "ticket.DEMO-TTL"} {
			if _, err := data.Create(ctx, key, []byte(`{}`)); err != nil {
				t.Fatal(err)
			}
			if ttl := lastStoreMessage(t, c, "aegis", key).Header.Get(jetstream.MsgTTLHeader); ttl != "" {
				t.Fatalf("non-membership key %s carries TTL %q", key, ttl)
			}
		}
	})

	t.Run("create_or_keep_replay_does_not_extend_ttl", func(t *testing.T) {
		key := "member.H.4711.R.0"
		before, err := data.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
		if _, err := data.Create(ctx, key, []byte("replacement")); !errors.Is(err, store.ErrExists) {
			t.Fatalf("membership replay = %v, want ErrExists", err)
		}
		after, err := data.Get(ctx, key)
		if err != nil || after.Revision != before.Revision || !after.Created.Equal(before.Created) || string(after.Value) != string(before.Value) {
			t.Fatalf("replay rewrote membership: before %+v after %+v err %v", before, after, err)
		}
	})

	t.Run("old_membership_expires_and_link_remains", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "short", LimitMarkerTTL: time.Second, Storage: jetstream.FileStorage})
		if err != nil {
			t.Fatal(err)
		}
		policy, _ := store.PolicyForKind(store.KindData)
		short := &kvStore{bucket: "short", kv: kv, policy: &policy, memberTTL: time.Second, clock: store.NewServerClock()}
		if _, err := short.Create(ctx, "link.H", []byte("open")); err != nil {
			t.Fatal(err)
		}
		if _, err := short.Create(ctx, "member.H.4711.R.0", []byte("member")); err != nil {
			t.Fatal(err)
		}
		eventuallyWithin(t, "short membership TTL expiry", func() bool {
			_, err := short.Get(ctx, "member.H.4711.R.0")
			return errors.Is(err, store.ErrNotFound)
		})
		if entry, err := short.Get(ctx, "link.H"); err != nil || string(entry.Value) != "open" {
			t.Fatalf("link changed when membership expired: %+v, %v", entry, err)
		}
		if ttl := lastStoreMessage(t, &Conn{js: js}, "short", "link.H").Header.Get(jetstream.MsgTTLHeader); ttl != "" {
			t.Fatalf("link received TTL %q", ttl)
		}
	})

	t.Run("data_bucket_without_per_message_ttl_fails_before_write", func(t *testing.T) {
		s := testnats.Start(t)
		js := inspect(t, s)
		createKV(t, js, jetstream.KeyValueConfig{Bucket: "aegis", Storage: jetstream.FileStorage})
		lb := &logBuf{}
		cfg := testConfig(s, lb)
		cfg.Role = RoleHost
		cfg.Replicas = 1
		conn, err := Open(ctx, cfg)
		if err == nil {
			conn.Close()
			t.Fatal("host started without data per-message TTL support")
		}
		if !strings.Contains(err.Error(), "per-message TTL") {
			t.Fatalf("startup error = %v", err)
		}
		kv, kvErr := js.KeyValue(ctx, "aegis")
		if kvErr != nil {
			t.Fatal(kvErr)
		}
		keys, keysErr := kv.Keys(ctx)
		if keysErr != nil && !errors.Is(keysErr, jetstream.ErrNoKeysFound) {
			t.Fatalf("list keys after failed startup: %v", keysErr)
		}
		if len(keys) != 0 {
			t.Fatalf("membership was written during failed startup: keys %v", keys)
		}
	})

	t.Run("ttl_configuration_boundaries", func(t *testing.T) {
		for _, ttl := range []time.Duration{30 * 24 * time.Hour, DefaultMemberTTL, 365 * 24 * time.Hour} {
			cfg := Config{Role: RoleHost, MemberTTL: ttl}
			if err := validateV2Config(&cfg); err != nil {
				t.Errorf("member TTL %s rejected: %v", ttl, err)
			}
		}
		for _, ttl := range []time.Duration{29 * 24 * time.Hour, 366 * 24 * time.Hour} {
			cfg := Config{Role: RoleHost, MemberTTL: ttl}
			if err := validateV2Config(&cfg); err == nil {
				t.Errorf("member TTL %s accepted", ttl)
			}
		}
	})
}

type compactOrderStore struct {
	store.Store
	ops []string
}

func (s *compactOrderStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	s.ops = append(s.ops, "create "+key)
	return s.Store.Create(ctx, key, value)
}

func (s *compactOrderStore) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	s.ops = append(s.ops, "list "+prefix)
	return store.List(ctx, s.Store, prefix)
}

func (s *compactOrderStore) Delete(ctx context.Context, key string, revision uint64) error {
	s.ops = append(s.ops, "delete "+key)
	return s.Store.Delete(ctx, key, revision)
}

func TestSTR2CompactOrderStoreDeleteConformance(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()
	s := &compactOrderStore{Store: c.Data()}
	key := "link.delete-conformance"
	if err := s.Delete(ctx, key, 1); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete absent key: %v, want ErrRevision", err)
	}
	stale, err := s.Create(ctx, key, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := s.Update(ctx, key, []byte("second"), stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, key, stale); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("Delete stale revision: %v, want ErrRevision", err)
	}
	if err := s.Delete(ctx, key, current); err != nil {
		t.Fatalf("Delete current revision: %v", err)
	}
	if err := s.Delete(ctx, key, current); !errors.Is(err, store.ErrRevision) {
		t.Fatalf("replay Delete: %v, want ErrRevision", err)
	}
}

func TestSTR9MembershipCompactionOfClosedEpisodes(t *testing.T) {
	c, _, _ := openV2Test(t, RoleHost, nil)
	ctx := context.Background()
	data := c.Data()
	value := []byte(`{"link":"H","episode":"4711","members":5,"first_seq":100,"last_seq":500}`)
	for i := range 5 {
		key := "member.H.4711.R" + string(rune('a'+i)) + ".0"
		if _, err := data.Create(ctx, key, []byte(`{"record":"secret-record-key"}`)); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("compaction_before_cleanup_refused", func(t *testing.T) {
		if err := store.CompactMembership(ctx, data, "H", "4711", value, false); !errors.Is(err, store.ErrCompactionDisabled) {
			t.Fatalf("disabled compaction = %v, want ErrCompactionDisabled", err)
		}
		if got := len(mustList(t, data, "member.H.4711.")); got != 5 {
			t.Fatalf("disabled compaction left %d members, want 5", got)
		}
		if got := len(mustList(t, data, "memberc.H.4711")); got != 0 {
			t.Fatalf("disabled compaction created %d summaries", got)
		}
	})

	t.Run("compaction_after_cleanup_create_then_delete", func(t *testing.T) {
		ordered := &compactOrderStore{Store: data}
		if err := store.CompactMembership(ctx, ordered, "H", "4711", value, true); err != nil {
			t.Fatalf("CompactMembership: %v", err)
		}
		if len(ordered.ops) != 7 || ordered.ops[0] != "create memberc.H.4711" || ordered.ops[1] != "list member.H.4711." {
			t.Fatalf("operation order = %v, want create then list then five deletes", ordered.ops)
		}
		for _, op := range ordered.ops[2:] {
			if !strings.HasPrefix(op, "delete member.H.4711.") {
				t.Fatalf("unexpected operation %q in %v", op, ordered.ops)
			}
		}
		entries := mustList(t, data, "memberc.H.4711")
		if len(entries) != 1 {
			t.Fatalf("compacted entries = %+v", entries)
		}
		var decoded map[string]any
		if err := json.Unmarshal(entries[0].Value, &decoded); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{"link": "H", "episode": "4711", "members": float64(5), "first_seq": float64(100), "last_seq": float64(500)}
		if !reflect.DeepEqual(decoded, want) {
			t.Fatalf("compacted JSON = %#v, want %#v (no record keys)", decoded, want)
		}
		if got := len(mustList(t, data, "member.H.4711.")); got != 0 {
			t.Fatalf("%d member keys remain after compaction", got)
		}
		header := lastStoreMessage(t, c, "aegis", "memberc.H.4711").Header.Get(jetstream.MsgTTLHeader)
		ttl, err := time.ParseDuration(header)
		if err != nil || ttl != DefaultMemberTTL {
			t.Fatalf("memberc TTL = %q, %v", header, err)
		}
	})

	t.Run("existing_summary_is_kept_and_replay_finishes_deletes", func(t *testing.T) {
		for _, key := range []string{"member.X.9.R1.0", "member.X.9.R2.0"} {
			if _, err := data.Create(ctx, key, []byte("member")); err != nil {
				t.Fatal(err)
			}
		}
		original := []byte(`{"link":"X","episode":"9","members":2,"first_seq":1,"last_seq":2}`)
		if _, err := data.Create(ctx, "memberc.X.9", original); err != nil {
			t.Fatal(err)
		}
		entries := mustList(t, data, "member.X.9.")
		if err := data.Delete(ctx, entries[0].Key, entries[0].Revision); err != nil {
			t.Fatal(err)
		}
		if err := store.CompactMembership(ctx, data, "X", "9", []byte(`{"replacement":true}`), true); err != nil {
			t.Fatalf("replayed compaction: %v", err)
		}
		summary, err := data.Get(ctx, "memberc.X.9")
		if err != nil || string(summary.Value) != string(original) {
			t.Fatalf("replayed compaction replaced first summary: %q, %v", summary.Value, err)
		}
		if got := len(mustList(t, data, "member.X.9.")); got != 0 {
			t.Fatalf("replayed compaction left %d members", got)
		}
	})

	t.Run("empty_episode_and_invalid_identity", func(t *testing.T) {
		empty := []byte(`{"link":"EMPTY","episode":"1","members":0,"first_seq":0,"last_seq":0}`)
		if err := store.CompactMembership(ctx, data, "EMPTY", "1", empty, true); err != nil {
			t.Fatalf("empty compaction: %v", err)
		}
		if entry, err := data.Get(ctx, "memberc.EMPTY.1"); err != nil || string(entry.Value) != string(empty) {
			t.Fatalf("empty summary = %+v, %v", entry, err)
		}
		if err := store.CompactMembership(ctx, data, "bad.hash", "1", empty, true); !errors.Is(err, store.ErrInvalidKey) {
			t.Fatalf("invalid identity = %v", err)
		}
		if _, err := data.Get(ctx, "memberc.bad.hash.1"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("invalid compaction wrote a key: %v", err)
		}
	})
}
