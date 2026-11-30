package natsx

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// These are the resource properties created by the core and compared at startup.
// See openspec/specs/storage/spec.md, IF-14.
const (
	// wantDuplicates is the two-minute duplicate window JetStream materializes
	// when stream creation omits the value.
	wantDuplicates = 2 * time.Minute
	// wantUnlimited represents a limit that the core leaves unlimited.
	wantUnlimited = -1
	// wantHistory is the one retained revision JetStream materializes when KV
	// creation omits the history value.
	wantHistory = 1
)

// ensure creates the stream and the legacy buckets when absent. An
// existing store that differs in storage, subjects (stream) or TTL (buckets)
// stops the start with an error naming the store and the property; any other
// listed property that differs is one WARN line "store property differs" and the
// start continues. Nothing is updated, deleted, or recreated.
// See openspec/specs/storage/design.md, "Store separation".
// See openspec/specs/storage/spec.md, IF-14.
func (c *Conn) ensure(ctx context.Context, cfg Config) error {
	if cfg.Role != RoleLegacy {
		return c.ensureV2(ctx, cfg)
	}
	if err := c.ensureStream(ctx, cfg.Stream); err != nil {
		return err
	}
	data, err := c.ensureBucket(ctx, cfg.KVBucket, 0)
	if err != nil {
		return err
	}
	records, err := c.ensureBucket(ctx, cfg.RecordsBucket, RecordsTTL)
	if err != nil {
		return err
	}
	outbox, err := c.ensureBucket(ctx, "aegis_outbox", ServiceTTL)
	if err != nil {
		return err
	}
	c.data = &kvStore{bucket: cfg.KVBucket, kv: data, clock: c.clock}
	c.records = &kvStore{bucket: cfg.RecordsBucket, kv: records, deleteDisabled: true, clock: c.clock}
	if c.stores != nil {
		c.stores["data"] = c.data
		c.stores["records"] = c.records
		c.stores[store.KindOutbox] = &kvStore{bucket: "aegis_outbox", kv: outbox, clock: c.clock}
	}
	return nil
}

// ensureStream and ensureBucket pass the start ctx, which has no deadline, to
// each API call, so jetstream applies its own default bound while the startup
// context can still end calls during a requested stop.
func (c *Conn) ensureStream(ctx context.Context, name string) error {
	s, err := c.js.Stream(ctx, name)
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("natsx: stream %s: lookup: %w", name, err)
	}
	if err != nil {
		_, err = c.js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     name,
			Subjects: []string{StreamSubjects},
			Storage:  jetstream.FileStorage,
		})
		if err != nil {
			return fmt.Errorf("natsx: stream %s: create: %w", name, err)
		}
		c.log.Info("store ready", "store", name, "kind", "stream", "created", true)
		return nil
	}
	have := s.CachedInfo().Config
	if have.Storage != jetstream.FileStorage {
		return mismatch(name, "storage", jetstream.FileStorage.String(), have.Storage.String())
	}
	if !slices.Equal(have.Subjects, []string{StreamSubjects}) {
		return mismatch(name, "subjects", fmt.Sprint([]string{StreamSubjects}), fmt.Sprint(have.Subjects))
	}
	// Report compatible but differing duplicate-window and limit properties.
	c.differs(name, "duplicate_window", wantDuplicates.String(), have.Duplicates.String())
	c.differs(name, "max_consumers", itoa(wantUnlimited), itoa(have.MaxConsumers))
	c.differs(name, "max_msgs", itoa(wantUnlimited), i64toa(have.MaxMsgs))
	c.differs(name, "max_bytes", itoa(wantUnlimited), i64toa(have.MaxBytes))
	c.differs(name, "max_age", time.Duration(0).String(), have.MaxAge.String())
	c.differs(name, "max_msgs_per_subject", itoa(wantUnlimited), i64toa(have.MaxMsgsPerSubject))
	c.differs(name, "max_msg_size", itoa(wantUnlimited), itoa(int(have.MaxMsgSize)))
	c.log.Info("store ready", "store", name, "kind", "stream", "created", false)
	return nil
}

func (c *Conn) ensureBucket(ctx context.Context, bucket string, ttl time.Duration) (jetstream.KeyValue, error) {
	kv, err := c.js.KeyValue(ctx, bucket)
	if err != nil && !isNotFound(err) {
		return nil, fmt.Errorf("natsx: bucket %s: lookup: %w", bucket, err)
	}
	if err != nil {
		kv, err = c.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:  bucket,
			TTL:     ttl,
			Storage: jetstream.FileStorage,
		})
		if err != nil {
			return nil, fmt.Errorf("natsx: bucket %s: create: %w", bucket, err)
		}
		c.log.Info("store ready", "store", bucket, "kind", "bucket", "created", true)
		return kv, nil
	}
	st, err := kv.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("natsx: bucket %s: status: %w", bucket, err)
	}
	bs, ok := st.(*jetstream.KeyValueBucketStatus)
	if !ok {
		return nil, fmt.Errorf("natsx: bucket %s: unexpected status type %T", bucket, st)
	}
	// KV bucket status exposes its TTL as the backing stream's MaxAge.
	have := bs.StreamInfo().Config
	if have.Storage != jetstream.FileStorage {
		return nil, mismatch(bucket, "storage", jetstream.FileStorage.String(), have.Storage.String())
	}
	if have.MaxAge != ttl {
		return nil, mismatch(bucket, "ttl", ttl.String(), have.MaxAge.String())
	}
	// Report compatible but differing history and maximum-value properties.
	c.differs(bucket, "history", i64toa(wantHistory), i64toa(have.MaxMsgsPerSubject))
	c.differs(bucket, "max_value_size", itoa(wantUnlimited), itoa(int(have.MaxMsgSize)))
	c.log.Info("store ready", "store", bucket, "kind", "bucket", "created", false)
	return kv, nil
}

// mismatch names the incompatible store and property in a startup error.
// See openspec/specs/storage/spec.md, IF-14.
func mismatch(store, property, want, have string) error {
	return fmt.Errorf("natsx: store %s exists with property %s = %s, want %s", store, property, have, want)
}

// differs writes one warning when a compatible property differs.
func (c *Conn) differs(store, property, want, have string) {
	if want != have {
		c.log.Warn("store property differs", "store", store, "property", property, "want", want, "have", have)
	}
}

func itoa(n int) string     { return strconv.Itoa(n) }
func i64toa(n int64) string { return strconv.FormatInt(n, 10) }
