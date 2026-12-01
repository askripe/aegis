package natsx

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	DefaultReplicas        = 3
	DefaultDuplicateWindow = 10 * time.Minute
	DefaultMemberTTL       = 120 * 24 * time.Hour
	StreamTTL              = 30 * 24 * time.Hour
	ServiceTTL             = 7 * 24 * time.Hour
	RegistryTTL            = 120 * time.Second
	RateTTL                = 24 * time.Hour
	LocksTTL               = 60 * time.Second
	DefaultBlobBucket      = "aegis_blobs"
	DefaultStageConsumer   = "stage-ingest"
	shadowEffectsKind      = "shadow_effects"

	// NATS requires a delete-marker TTL when per-message TTL is enabled. It is a
	// local creation default; existing stores are compared only on AllowMsgTTL,
	// which is the hard STR-8 capability.
	MembershipLimitMarkerTTL = time.Minute
)

const (
	kib = int64(1 << 10)
	mib = int64(1 << 20)
	gib = int64(1 << 30)
)

var createStoreMu sync.Mutex

// The embedded NATS 2.11.4 server performs account resource accounting without
// synchronization when two stream-create requests arrive together. Serializing
// only the create call keeps race-enabled multi-instance tests meaningful; all
// lookups, comparisons, and create-conflict handling remain concurrent.
func createStreamSynced(ctx context.Context, js jetstream.JetStream, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	createStoreMu.Lock()
	defer createStoreMu.Unlock()
	return js.CreateStream(ctx, cfg)
}

func createKeyValueSynced(ctx context.Context, js jetstream.JetStream, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	createStoreMu.Lock()
	defer createStoreMu.Unlock()
	return js.CreateKeyValue(ctx, cfg)
}

func createObjectStoreSynced(ctx context.Context, js jetstream.JetStream, cfg jetstream.ObjectStoreConfig) (jetstream.ObjectStore, error) {
	createStoreMu.Lock()
	defer createStoreMu.Unlock()
	return js.CreateObjectStore(ctx, cfg)
}

func ensureConsumerSynced(ctx context.Context, js jetstream.JetStream, stream string, cfg jetstream.ConsumerConfig, create bool) (jetstream.Consumer, error) {
	createStoreMu.Lock()
	defer createStoreMu.Unlock()
	cons, err := js.Consumer(ctx, stream, cfg.Durable)
	if err == nil || !errors.Is(err, jetstream.ErrConsumerNotFound) || !create {
		return cons, err
	}
	cons, err = js.CreateConsumer(ctx, stream, cfg)
	if err != nil {
		// A different process may have won the create race.
		return js.Consumer(ctx, stream, cfg.Durable)
	}
	return cons, nil
}

var defaultMaxBytes = map[string]int64{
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

func validateV2Config(cfg *Config) error {
	if cfg.Role != RoleIngress && cfg.Role != RoleHost && cfg.Role != RoleEffector {
		return fmt.Errorf("natsx: unknown role %q", cfg.Role)
	}
	if cfg.Stream == "" {
		cfg.Stream = "AEGIS"
	}
	if cfg.KVBucket == "" {
		cfg.KVBucket = "aegis"
	}
	if cfg.RecordsBucket == "" {
		cfg.RecordsBucket = "aegis_records"
	}
	if cfg.BlobBucket == "" {
		cfg.BlobBucket = DefaultBlobBucket
	}
	if cfg.StageConsumer == "" {
		cfg.StageConsumer = DefaultStageConsumer
	}
	if cfg.StageSubject == "" {
		cfg.StageSubject = "aegis.in.alertmanager.notification"
	}
	if cfg.Replicas == 0 {
		cfg.Replicas = DefaultReplicas
	}
	if cfg.Replicas != 1 && cfg.Replicas != 3 && cfg.Replicas != 5 {
		return fmt.Errorf("natsx: replicas must be 1, 3, or 5, got %d", cfg.Replicas)
	}
	if cfg.DuplicateWindow == 0 {
		cfg.DuplicateWindow = DefaultDuplicateWindow
	}
	if cfg.DuplicateWindow < 2*time.Minute || cfg.DuplicateWindow > 60*time.Minute {
		return fmt.Errorf("natsx: duplicate_window %s outside 2m..60m", cfg.DuplicateWindow)
	}
	if cfg.MemberTTL == 0 {
		cfg.MemberTTL = DefaultMemberTTL
	}
	if cfg.MemberTTL < 30*24*time.Hour || cfg.MemberTTL > 365*24*time.Hour {
		return fmt.Errorf("natsx: member_ttl %s outside 30d..365d", cfg.MemberTTL)
	}
	if cfg.IngressDedupWindow == 0 && cfg.Role == RoleIngress {
		cfg.IngressDedupWindow = DefaultDuplicateWindow
	}
	if cfg.IngressDedupWindow != 0 && (cfg.IngressDedupWindow < 2*time.Minute || cfg.IngressDedupWindow > 60*time.Minute) {
		return fmt.Errorf("natsx: ingress dedup_window %s outside 2m..60m", cfg.IngressDedupWindow)
	}
	if cfg.Role == RoleIngress && cfg.IngressDedupWindow > cfg.DuplicateWindow {
		return fmt.Errorf("natsx: duplicate_window %s below ingress dedup_window %s", cfg.DuplicateWindow, cfg.IngressDedupWindow)
	}
	for kind, maxBytes := range cfg.MaxBytes {
		if _, ok := defaultMaxBytes[kind]; !ok {
			return fmt.Errorf("natsx: max_bytes for unknown store %q", kind)
		}
		if maxBytes < 0 {
			return fmt.Errorf("natsx: max_bytes.%s must be positive, got %d", kind, maxBytes)
		}
	}
	for kind := range cfg.Buckets {
		if _, ok := defaultMaxBytes[kind]; !ok || kind == store.KindStream || kind == store.KindBlobs {
			return fmt.Errorf("natsx: physical bucket override for unknown or non-KV store %q", kind)
		}
	}
	records := bucketName(*cfg, store.KindRecords)
	for _, kind := range roleKinds(*cfg) {
		if kind != store.KindRecords && bucketName(*cfg, kind) == records {
			return fmt.Errorf("natsx: records bucket %q cannot also back the %s store", records, kind)
		}
	}
	return nil
}

type bucketSpec struct {
	kind    string
	name    string
	ttl     time.Duration
	history uint8
	maxSize int64
	policy  store.KeyPolicy
}

func bucketName(cfg Config, kind string) string {
	if name := cfg.Buckets[kind]; name != "" {
		return name
	}
	names := map[string]string{
		store.KindData:     cfg.KVBucket,
		store.KindRecords:  cfg.RecordsBucket,
		store.KindProc:     "aegis_proc",
		store.KindEffects:  "aegis_effects",
		store.KindOutbox:   "aegis_outbox",
		store.KindTimers:   "aegis_timers",
		store.KindLocks:    "aegis_locks",
		store.KindRate:     "aegis_rate",
		store.KindRegistry: "aegis_registry",
		store.KindCatalog:  "aegis_catalog",
		shadowEffectsKind:  "aegis_shadow_effects",
	}
	return names[kind]
}

func makeBucketSpec(cfg Config, kind string) bucketSpec {
	ttl := time.Duration(0)
	switch kind {
	case store.KindRecords, store.KindProc, store.KindEffects, shadowEffectsKind, store.KindOutbox:
		ttl = ServiceTTL
	case store.KindLocks:
		ttl = LocksTTL
	case store.KindRate:
		ttl = RateTTL
	case store.KindRegistry:
		ttl = RegistryTTL
	}
	history := uint8(1)
	if kind == store.KindCatalog {
		history = 5
	}
	maxSize := cfg.MaxBytes[kind]
	if maxSize == 0 {
		maxSize = defaultMaxBytes[kind]
	}
	policy, _ := store.PolicyForKind(kind)
	if kind == shadowEffectsKind {
		policy, _ = store.PolicyForKind(store.KindEffects)
	}
	return bucketSpec{kind: kind, name: bucketName(cfg, kind), ttl: ttl, history: history, maxSize: maxSize, policy: policy}
}

func roleKinds(cfg Config) []string {
	switch cfg.Role {
	case RoleHost:
		return []string{store.KindData, store.KindRecords, store.KindProc, store.KindEffects, store.KindOutbox, store.KindTimers, store.KindLocks, store.KindRegistry, store.KindCatalog}
	case RoleEffector:
		kinds := []string{store.KindEffects, store.KindLocks, store.KindRate, store.KindRegistry, store.KindCatalog}
		if cfg.DryRun {
			kinds = append(kinds, shadowEffectsKind)
		}
		return kinds
	default:
		return nil
	}
}

// ensureV2 performs create-if-absent then compare for exactly the role's stores.
// No UpdateStream, UpdateKeyValue, or UpdateObjectStore call exists in this path.
func (c *Conn) ensureV2(ctx context.Context, cfg Config) error {
	if err := c.ensureV2Stream(ctx, cfg); err != nil {
		return err
	}
	if cfg.Role == RoleIngress {
		// ING-9 requires this read-only consumer check, and no KV/Object Store API
		// is called by the ingress role.
		if _, err := c.js.Consumer(ctx, cfg.Stream, cfg.StageConsumer); err != nil {
			return fmt.Errorf("natsx: ingress consumer %s on stream %s: %w", cfg.StageConsumer, cfg.Stream, err)
		}
		return nil
	}
	if cfg.Role == RoleHost && !cfg.SkipStageConsumer {
		// The host's ING-9 create-if-absent duty. Administrative check-only
		// opens (provision, inventory, resume, the shadow production read)
		// verify the stores only; aegis provision must reach migrate.Provision
		// on a fresh installation where no consumer exists yet, and it is
		// migrate.Provision that creates stage-ingest and proc-<type>
		// (IF-15, MIG-3 step 5).
		if err := c.ensureStageConsumer(ctx, cfg); err != nil {
			return err
		}
	}
	for _, kind := range roleKinds(cfg) {
		s, err := c.ensureV2Bucket(ctx, cfg, makeBucketSpec(cfg, kind))
		if err != nil {
			return err
		}
		c.stores[kind] = s
		switch kind {
		case store.KindData:
			c.data = s
		case store.KindRecords:
			c.records = s
		}
	}
	blobs, err := c.ensureV2Objects(ctx, cfg)
	if err != nil {
		return err
	}
	c.blobs = blobs
	return nil
}

// ensureStageConsumer performs the host's ING-9 create-if-absent duty. Only
// the settings owned by ING-9 are compared; no other consumer setting is
// invented or repaired by the storage foundation.
func (c *Conn) ensureStageConsumer(ctx context.Context, cfg Config) error {
	want := jetstream.ConsumerConfig{
		Durable:       cfg.StageConsumer,
		FilterSubject: cfg.StageSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       DefaultAckWait,
		MaxDeliver:    -1,
		MaxAckPending: 32,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	}
	cons, err := ensureConsumerSynced(ctx, c.js, cfg.Stream, want, !cfg.CheckOnly)
	if err != nil {
		return fmt.Errorf("natsx: stage consumer %s: ensure: %w", cfg.StageConsumer, err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return fmt.Errorf("natsx: stage consumer %s: info: %w", cfg.StageConsumer, err)
	}
	have := info.Config
	if have.Durable != want.Durable || have.FilterSubject != want.FilterSubject || have.AckPolicy != want.AckPolicy || have.MaxAckPending != want.MaxAckPending {
		return fmt.Errorf("natsx: stage consumer %s settings differ: have %+v want %+v", cfg.StageConsumer, have, want)
	}
	return nil
}

func configuredMaxBytes(cfg Config, kind string) int64 {
	if value := cfg.MaxBytes[kind]; value != 0 {
		return value
	}
	return defaultMaxBytes[kind]
}

func (c *Conn) ensureV2Stream(ctx context.Context, cfg Config) error {
	want := jetstream.StreamConfig{
		Name:       cfg.Stream,
		Subjects:   []string{StreamSubjects},
		Storage:    jetstream.FileStorage,
		MaxAge:     StreamTTL,
		MaxBytes:   configuredMaxBytes(cfg, store.KindStream),
		Discard:    jetstream.DiscardNew,
		Duplicates: cfg.DuplicateWindow,
		Replicas:   cfg.Replicas,
	}
	s, err := c.js.Stream(ctx, cfg.Stream)
	created := false
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("natsx: stream %s: lookup: %w", cfg.Stream, err)
	}
	if isNotFound(err) {
		if cfg.CheckOnly {
			return fmt.Errorf("natsx: stream %s absent in check-only mode: %w", cfg.Stream, err)
		}
		s, err = createStreamSynced(ctx, c.js, want)
		if err != nil {
			// Another instance may have won the create race. Always re-read and
			// compare rather than updating the winner's configuration.
			s, err = c.js.Stream(ctx, cfg.Stream)
			if err != nil {
				return fmt.Errorf("natsx: stream %s: create-if-absent: %w", cfg.Stream, err)
			}
		} else {
			created = true
		}
	}
	info, err := s.Info(ctx)
	if err != nil {
		return fmt.Errorf("natsx: stream %s: info: %w", cfg.Stream, err)
	}
	have := info.Config
	if have.Storage != jetstream.FileStorage {
		return mismatch(cfg.Stream, "storage", jetstream.FileStorage.String(), have.Storage.String())
	}
	if !slices.Equal(have.Subjects, want.Subjects) {
		return mismatch(cfg.Stream, "subjects", fmt.Sprint(want.Subjects), fmt.Sprint(have.Subjects))
	}
	if have.MaxAge != want.MaxAge {
		return mismatch(cfg.Stream, "TTL", want.MaxAge.String(), have.MaxAge.String())
	}
	if have.Discard != jetstream.DiscardNew {
		return mismatch(cfg.Stream, "discard", jetstream.DiscardNew.String(), have.Discard.String())
	}
	if cfg.Role == RoleIngress && have.Duplicates != cfg.IngressDedupWindow {
		// ING-12 with ING-5: the platform values must set the stream duplicate
		// window to ingress.dedup_window exactly; a wider stream window would
		// silently apply no ingress window at all.
		return fmt.Errorf("natsx: stream %s duplicate_window %s does not equal ingress dedup_window %s: set nats.duplicate_window in the platform values to ingress.dedup_window", cfg.Stream, have.Duplicates, cfg.IngressDedupWindow)
	}
	c.differs(cfg.Stream, "duplicate_window", want.Duplicates.String(), have.Duplicates.String())
	c.differs(cfg.Stream, "max_bytes", i64toa(want.MaxBytes), i64toa(have.MaxBytes))
	c.replicaDifference(cfg.Stream, cfg.Replicas, have.Replicas)
	c.log.Info("store ready", "store", cfg.Stream, "kind", "stream", "created", created)
	return nil
}

func (c *Conn) ensureV2Bucket(ctx context.Context, cfg Config, spec bucketSpec) (*kvStore, error) {
	want := jetstream.KeyValueConfig{
		Bucket:   spec.name,
		TTL:      spec.ttl,
		History:  spec.history,
		MaxBytes: spec.maxSize,
		Storage:  jetstream.FileStorage,
		Replicas: cfg.Replicas,
	}
	if spec.kind == store.KindData {
		want.LimitMarkerTTL = MembershipLimitMarkerTTL
	}
	kv, err := c.js.KeyValue(ctx, spec.name)
	created := false
	if err != nil && !isNotFound(err) {
		return nil, fmt.Errorf("natsx: bucket %s: lookup: %w", spec.name, err)
	}
	if isNotFound(err) {
		if cfg.CheckOnly {
			return nil, fmt.Errorf("natsx: bucket %s absent in check-only mode: %w", spec.name, err)
		}
		kv, err = createKeyValueSynced(ctx, c.js, want)
		if err != nil {
			createErr := err
			kv, err = c.js.KeyValue(ctx, spec.name)
			if err != nil {
				return nil, fmt.Errorf("natsx: bucket %s: create-if-absent (create: %v): %w", spec.name, createErr, err)
			}
		} else {
			created = true
		}
	}
	status, err := kv.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("natsx: bucket %s: status: %w", spec.name, err)
	}
	bs, ok := status.(*jetstream.KeyValueBucketStatus)
	if !ok {
		return nil, fmt.Errorf("natsx: bucket %s: unexpected status type %T", spec.name, status)
	}
	have := bs.StreamInfo().Config
	if have.Storage != jetstream.FileStorage {
		return nil, mismatch(spec.name, "storage", jetstream.FileStorage.String(), have.Storage.String())
	}
	if have.MaxAge != spec.ttl {
		return nil, mismatch(spec.name, "TTL", spec.ttl.String(), have.MaxAge.String())
	}
	if spec.kind == store.KindData && (have.Retention != jetstream.LimitsPolicy || have.Discard != jetstream.DiscardNew) {
		return nil, fmt.Errorf("natsx: bucket %s requires limits retention and discard new for the fan-out journal", spec.name)
	}
	if spec.kind == store.KindData && !have.AllowMsgTTL {
		return nil, mismatch(spec.name, "per-message TTL", "allowed", "not allowed")
	}
	c.differs(spec.name, "history", i64toa(int64(spec.history)), i64toa(have.MaxMsgsPerSubject))
	c.differs(spec.name, "max_bytes", i64toa(spec.maxSize), i64toa(have.MaxBytes))
	c.replicaDifference(spec.name, cfg.Replicas, have.Replicas)
	c.log.Info("store ready", "store", spec.name, "kind", "bucket", "created", created)
	policy := spec.policy
	return &kvStore{
		bucket:         spec.name,
		kv:             kv,
		policy:         &policy,
		memberTTL:      cfg.MemberTTL,
		deleteDisabled: spec.kind == store.KindRecords,
		clock:          c.clock,
	}, nil
}

func (c *Conn) ensureV2Objects(ctx context.Context, cfg Config) (jetstream.ObjectStore, error) {
	want := jetstream.ObjectStoreConfig{
		Bucket:   cfg.BlobBucket,
		TTL:      ServiceTTL,
		MaxBytes: configuredMaxBytes(cfg, store.KindBlobs),
		Storage:  jetstream.FileStorage,
		Replicas: cfg.Replicas,
	}
	objects, err := c.js.ObjectStore(ctx, cfg.BlobBucket)
	created := false
	if err != nil && !isNotFound(err) {
		return nil, fmt.Errorf("natsx: object store %s: lookup: %w", cfg.BlobBucket, err)
	}
	if isNotFound(err) {
		if cfg.CheckOnly {
			return nil, fmt.Errorf("natsx: object store %s absent in check-only mode: %w", cfg.BlobBucket, err)
		}
		objects, err = createObjectStoreSynced(ctx, c.js, want)
		if err != nil {
			createErr := err
			objects, err = c.js.ObjectStore(ctx, cfg.BlobBucket)
			if err != nil {
				return nil, fmt.Errorf("natsx: object store %s: create-if-absent (create: %v): %w", cfg.BlobBucket, createErr, err)
			}
		} else {
			created = true
		}
	}
	status, err := objects.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("natsx: object store %s: status: %w", cfg.BlobBucket, err)
	}
	bs, ok := status.(*jetstream.ObjectBucketStatus)
	if !ok {
		return nil, fmt.Errorf("natsx: object store %s: unexpected status type %T", cfg.BlobBucket, status)
	}
	have := bs.StreamInfo().Config
	if have.Storage != jetstream.FileStorage {
		return nil, mismatch(cfg.BlobBucket, "storage", jetstream.FileStorage.String(), have.Storage.String())
	}
	if have.MaxAge != ServiceTTL {
		return nil, mismatch(cfg.BlobBucket, "TTL", ServiceTTL.String(), have.MaxAge.String())
	}
	c.differs(cfg.BlobBucket, "max_bytes", i64toa(want.MaxBytes), i64toa(have.MaxBytes))
	c.replicaDifference(cfg.BlobBucket, cfg.Replicas, have.Replicas)
	c.log.Info("store ready", "store", cfg.BlobBucket, "kind", "object", "created", created)
	return objects, nil
}

func (c *Conn) replicaDifference(name string, want, have int) {
	if have < want {
		c.log.Warn("replicas below profile", "store", name, "want", want, "have", have)
		return
	}
	c.differs(name, "replicas", itoa(want), itoa(have))
}
