package natsx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// kvStore implements one store.Store with one JetStream KV bucket. A nil policy
// is the v1 adapter; v2 stores additionally enforce key prefixes and write modes.
type kvStore struct {
	bucket         string
	kv             jetstream.KeyValue
	policy         *store.KeyPolicy
	memberTTL      time.Duration
	deleteDisabled bool
	clock          *store.ServerClock
}

var (
	_ store.Store   = (*kvStore)(nil)
	_ store.Lister  = (*kvStore)(nil)
	_ store.Watcher = (*kvStore)(nil)
)

func (s *kvStore) checkWrite(key string) error {
	if s.policy == nil {
		return nil
	}
	return s.policy.CheckKey(key)
}

// Create maps to KeyValue.Create within CallTimeout. member and memberc are the
// only keys that receive KeyTTL; replays return ErrExists without extending it.
func (s *kvStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := s.checkWrite(key); err != nil {
		return 0, fmt.Errorf("natsx: create %s: %w", s.bucket, err)
	}
	ctx, cancel := callCtx(ctx)
	defer cancel()
	var opts []jetstream.KVCreateOpt
	if s.policy != nil && store.MembershipKey(key) {
		if s.memberTTL <= 0 {
			return 0, fmt.Errorf("natsx: create %s: membership TTL is not configured", s.bucket)
		}
		opts = append(opts, jetstream.KeyTTL(s.memberTTL))
	}
	rev, err := s.kv.Create(ctx, key, value, opts...)
	if err != nil {
		return 0, mapErr(s.bucket, "create", err)
	}
	return rev, nil
}

// Get returns the latest value, revision, and NATS server timestamp.
func (s *kvStore) Get(ctx context.Context, key string) (store.Entry, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	e, err := s.kv.Get(ctx, key)
	if err != nil {
		return store.Entry{}, mapErr(s.bucket, "get", err)
	}
	return s.entry(e), nil
}

// Put preserves the v1 overwrite operation. v2 data records require Update and
// membership keys are create-only.
func (s *kvStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := s.checkWrite(key); err != nil {
		return 0, fmt.Errorf("natsx: put %s: %w", s.bucket, err)
	}
	if s.policy != nil {
		if s.policy.CreateOnlyKey(key) {
			return 0, fmt.Errorf("natsx: put %s %s: %w", s.bucket, key, store.ErrCreateOnly)
		}
		if s.policy.CASOnly {
			return 0, fmt.Errorf("natsx: put %s %s: %w", s.bucket, key, store.ErrCASRequired)
		}
	}
	ctx, cancel := callCtx(ctx)
	defer cancel()
	rev, err := s.kv.Put(ctx, key, value)
	if err != nil {
		return 0, mapErr(s.bucket, "put", err)
	}
	return rev, nil
}

// Update is revision-conditioned compare-and-swap. A stale revision never
// changes the value and maps to store.ErrRevision on both R1 and replicated KV.
func (s *kvStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if err := s.checkWrite(key); err != nil {
		return 0, fmt.Errorf("natsx: update %s: %w", s.bucket, err)
	}
	if s.policy != nil && s.policy.CreateOnlyKey(key) {
		return 0, fmt.Errorf("natsx: update %s %s: %w", s.bucket, key, store.ErrCreateOnly)
	}
	if revision == 0 {
		return 0, fmt.Errorf("natsx: update %s %s: %w: revision must be greater than zero", s.bucket, key, store.ErrRevision)
	}
	ctx, cancel := callCtx(ctx)
	defer cancel()
	rev, err := s.kv.Update(ctx, key, value, revision)
	if err != nil {
		return 0, mapErr(s.bucket, "update", err)
	}
	return rev, nil
}

// Delete uses JetStream's LastRevision option. Records are immutable and reject
// deletion before a server call; data and runtime buckets support CAS deletion.
func (s *kvStore) Delete(ctx context.Context, key string, revision uint64) error {
	if s.deleteDisabled {
		return fmt.Errorf("natsx: delete %s %s: %w", s.bucket, key, store.ErrDeleteNotAllowed)
	}
	if err := s.checkWrite(key); err != nil {
		return fmt.Errorf("natsx: delete %s: %w", s.bucket, err)
	}
	if revision == 0 {
		return fmt.Errorf("natsx: delete %s %s: %w: revision must be greater than zero", s.bucket, key, store.ErrRevision)
	}
	ctx, cancel := callCtx(ctx)
	defer cancel()
	if err := s.kv.Delete(ctx, key, jetstream.LastRevision(revision)); err != nil {
		return mapErr(s.bucket, "delete", err)
	}
	return nil
}

func (s *kvStore) entry(e jetstream.KeyValueEntry) store.Entry {
	entry := store.Entry{
		Key:       e.Key(),
		Value:     bytes.Clone(e.Value()),
		Revision:  e.Revision(),
		Created:   e.Created(),
		Operation: store.OperationPut,
	}
	switch e.Operation() {
	case jetstream.KeyValueDelete:
		entry.Operation = store.OperationDelete
	case jetstream.KeyValuePurge:
		entry.Operation = store.OperationPurge
	}
	if s.clock != nil {
		s.clock.Observe(entry.Created)
	}
	return entry
}

// List returns the latest entries whose keys start with prefix, sorted by key.
// A literal prefix is used rather than exposing NATS wildcard syntax to callers.
func (s *kvStore) List(ctx context.Context, prefix string) ([]store.Entry, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	w, err := s.Watch(ctx, prefix)
	if err != nil {
		return nil, err
	}
	defer w.Stop()
	var entries []store.Entry
	for {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("natsx: list %s: %w", s.bucket, context.Cause(ctx))
		case entry, ok := <-w.Updates():
			if !ok {
				return nil, fmt.Errorf("natsx: list %s: %w", s.bucket, store.ErrWatchClosed)
			}
			if entry == nil {
				sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
				return entries, nil
			}
			if entry.Operation == store.OperationPut {
				entries = append(entries, *entry)
			}
		}
	}
}

// Watch emits the latest values, a nil initial-sync marker, and later updates.
// Its lifetime is the caller's context, not the five-second single-call bound.
func (s *kvStore) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	native, err := s.kv.WatchAll(ctx)
	if err != nil {
		return nil, mapErr(s.bucket, "watch", err)
	}
	state, err := bucketState(ctx, s.kv)
	if err != nil {
		native.Stop()
		if errors.Is(err, errStatusType) {
			return nil, fmt.Errorf("natsx: watch %s: %w", s.bucket, err)
		}
		return nil, mapErr(s.bucket, "watch status", err)
	}
	if filter := nativeFilter(prefix, state.NumSubjects); filter != "" {
		native.Stop()
		native, err = s.kv.Watch(ctx, filter)
		if err != nil {
			return nil, mapErr(s.bucket, "watch", err)
		}
	}
	wctx, cancel := context.WithCancel(ctx)
	w := &kvWatch{
		native:           native,
		cancel:           cancel,
		out:              make(chan *store.Entry),
		done:             make(chan struct{}),
		snapshotSubjects: state.NumSubjects,
		snapshotLastSeq:  state.LastSeq,
		state:            func(ctx context.Context) (jetstream.StreamState, error) { return bucketState(ctx, s.kv) },
	}
	go w.forward(wctx, s, prefix)
	return w, nil
}

// errStatusType marks a bucket status that is not a KV bucket status.
var errStatusType = errors.New("unexpected status type")

// bucketState reads the stream state behind a KV bucket.
func bucketState(ctx context.Context, kv jetstream.KeyValue) (jetstream.StreamState, error) {
	status, err := kv.Status(ctx)
	if err != nil {
		return jetstream.StreamState{}, err
	}
	bucketStatus, ok := status.(*jetstream.KeyValueBucketStatus)
	if !ok {
		return jetstream.StreamState{}, fmt.Errorf("%w %T", errStatusType, status)
	}
	return bucketStatus.StreamInfo().State, nil
}

// nativeFilter returns the server-side subject filter for the native watcher
// of prefix, or "" for the bucket-wide watcher. A non-empty filtered consumer
// hides the bucket revisions needed to distinguish initial values from
// concurrent replacements. Filtering is sufficient for a proven-empty bucket;
// all other prefixes use the bucket-wide snapshot boundary and literal client
// filtering.
func nativeFilter(prefix string, numSubjects uint64) string {
	if prefix != "" && strings.HasSuffix(prefix, ".") && numSubjects == 0 {
		return prefix + ">"
	}
	return ""
}

type kvWatch struct {
	native jetstream.KeyWatcher
	cancel context.CancelFunc
	out    chan *store.Entry
	done   chan struct{}
	once   sync.Once
	err    error
	// snapshotSubjects and snapshotLastSeq are the status taken before the
	// watcher was created: the initial view must reach them.
	snapshotSubjects uint64
	snapshotLastSeq  uint64
	// state reads the bucket's current stream state for the completeness
	// decision of the initial view.
	state func(context.Context) (jetstream.StreamState, error)
}

func (w *kvWatch) Updates() <-chan *store.Entry { return w.out }

// initialComplete reports whether the initial view holds every key that
// exists. seen and maxRevision are what the replay delivered so far. fresh is
// the status read once the replay looks caught up although the snapshot's own
// count and last sequence were not reached, or nil when none was read: the
// stream's last sequence keeps its historical value after messages were
// removed, so only a stream that stayed quiet since the snapshot proves that
// what the replay did not deliver no longer exists.
func (w *kvWatch) initialComplete(seen int, maxRevision uint64, fresh *jetstream.StreamState) bool {
	if maxRevision >= w.snapshotLastSeq && uint64(seen) >= w.snapshotSubjects {
		return true
	}
	if fresh == nil {
		return false
	}
	if fresh.NumSubjects == 0 {
		return true
	}
	if maxRevision < w.snapshotLastSeq && fresh.LastSeq != w.snapshotLastSeq {
		return false
	}
	return uint64(seen) >= w.snapshotSubjects || uint64(seen) >= fresh.NumSubjects
}

func (w *kvWatch) Stop() error {
	w.once.Do(func() {
		w.err = w.native.Stop()
		w.cancel()
		<-w.done
	})
	return w.err
}

func (w *kvWatch) forward(ctx context.Context, owner *kvStore, prefix string) {
	defer close(w.done)
	defer close(w.out)
	initialDone := false
	maxRevision := uint64(0)
	// checked remembers that the status was read for this maxRevision; a new
	// maximum makes the next caught-up check read it again.
	checked := false
	seen := make(map[string]struct{})
	initial := make(map[string]jetstream.KeyValueEntry)
	send := func(entry *store.Entry) bool {
		select {
		case <-ctx.Done():
			return false
		case w.out <- entry:
			return true
		}
	}
	flushInitial := func() bool {
		entries := make([]jetstream.KeyValueEntry, 0, len(initial))
		for _, entry := range initial {
			entries = append(entries, entry)
		}
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].Revision() == entries[j].Revision() {
				return entries[i].Key() < entries[j].Key()
			}
			return entries[i].Revision() < entries[j].Revision()
		})
		for _, entry := range entries {
			value := owner.entry(entry)
			if !send(&value) {
				return false
			}
		}
		initial = nil
		seen = nil
		initialDone = true
		return send(nil)
	}
	// complete reports whether the initial view holds every key that exists.
	// The snapshot taken before the watcher was created is the target while
	// the stream is busy. A message removed between that snapshot and the
	// replay (bucket max_age, per-message TTL sweeps) is never delivered, so on
	// a quiet stream the snapshot's count and last sequence may be unreachable;
	// a fresh status, read at most once per highest delivered revision, then
	// decides.
	complete := func() bool {
		if w.initialComplete(len(seen), maxRevision, nil) {
			return true
		}
		if checked {
			return false
		}
		state, err := w.state(ctx)
		if err != nil {
			return false
		}
		checked = true
		return w.initialComplete(len(seen), maxRevision, &state)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-w.native.Updates():
			if !ok {
				return
			}
			if entry == nil {
				// nats.go ends the initial replay on its own count of received
				// updates, which live writes can satisfy early: the marker is
				// trusted only when the stream end was reached.
				if initialDone || !complete() {
					continue
				}
				if !flushInitial() {
					return
				}
				continue
			}
			if initialDone {
				if strings.HasPrefix(entry.Key(), prefix) {
					value := owner.entry(entry)
					if !send(&value) {
						return
					}
				}
				continue
			}
			seen[entry.Key()] = struct{}{}
			if entry.Revision() > maxRevision {
				maxRevision = entry.Revision()
				checked = false
			}
			if strings.HasPrefix(entry.Key(), prefix) {
				initial[entry.Key()] = entry
			}
			// A quiet consumer (no pending messages) whose stream end was
			// reached, with every existing key delivered, has the complete
			// initial view.
			if entry.Delta() != 0 || !complete() {
				continue
			}
			if !flushInitial() {
				return
			}
		}
	}
}

// mapErr preserves the nats.go cause while mapping known outcomes to store
// sentinels. Replicated streams use the same ErrKeyRevisionMismatch mapping in
// nats.go, so errors.Is works on both single-node and clustered CAS conflicts.
func mapErr(bucket, op string, err error) error {
	switch {
	case errors.Is(err, jetstream.ErrKeyRevisionMismatch):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrRevision, err)
	case errors.Is(err, jetstream.ErrKeyExists):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrExists, err)
	case errors.Is(err, jetstream.ErrKeyNotFound), errors.Is(err, jetstream.ErrKeyDeleted):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrNotFound, err)
	case errors.Is(err, jetstream.ErrInvalidKey):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrInvalidKey, err)
	case errors.Is(err, nats.ErrMaxPayload):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrTooLarge, err)
	default:
		return fmt.Errorf("natsx: %s %s: %w", op, bucket, err)
	}
}
