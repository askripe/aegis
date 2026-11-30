// Package store defines bucket-scoped data-store contracts. Package natsx
// implements them with JetStream KV and Object Store. Create preserves immutable
// records, Put is the v1 overwrite operation, and Update/Delete provide the v2
// revision-conditioned operations.
package store

import (
	"context"
	"errors"
	"time"
)

// Sentinel errors distinguish conflicts, absent values, invalid or forbidden
// keys, values that exceed the server limit, and disabled lifecycle operations.
// Implementations wrap them for errors.Is.
var (
	ErrExists             = errors.New("store: key exists")
	ErrNotFound           = errors.New("store: key not found")
	ErrInvalidKey         = errors.New("store: invalid key")
	ErrTooLarge           = errors.New("store: value too large")
	ErrRevision           = errors.New("store: revision conflict")
	ErrKeyNotAllowed      = errors.New("store: key outside bucket prefixes")
	ErrDeleteNotAllowed   = errors.New("store: delete not allowed")
	ErrCreateOnly         = errors.New("store: key is create-only")
	ErrCASRequired        = errors.New("store: revision-conditioned write required")
	ErrCompactionDisabled = errors.New("store: membership compaction disabled")
	ErrWatchClosed        = errors.New("store: watch closed before initial sync")
)

// Entry is one stored value. Created is the timestamp assigned by the NATS
// server to this revision, never a timestamp copied from the value.
type Entry struct {
	Key       string
	Value     []byte
	Revision  uint64    // the KV revision (sequence in the bucket's backing stream)
	Created   time.Time // server time of the write
	Operation Operation // meaningful for watch events; Put for ordinary reads
}

// Operation is the kind of a KV revision.
type Operation uint8

const (
	OperationPut Operation = iota
	OperationDelete
	OperationPurge
)

// Store is ONE bucket. Update and Delete are compare-and-swap operations: both
// succeed only when revision is the latest revision of key.
type Store interface {
	// Create writes value under key only if key does not exist. It never overwrites.
	Create(ctx context.Context, key string, value []byte) (revision uint64, err error)
	// Get returns the latest value, revision, and server timestamp of key.
	Get(ctx context.Context, key string) (Entry, error)
	// Put is the legacy unconditional overwrite. v2 buckets may reject it with
	// ErrCASRequired or ErrCreateOnly.
	Put(ctx context.Context, key string, value []byte) (revision uint64, err error)
	// Update writes only when key's latest revision equals revision.
	Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error)
	// Delete removes key only when its latest revision equals revision.
	Delete(ctx context.Context, key string, revision uint64) error
}

// Lister is the optional list capability implemented by JetStream KV stores.
// Prefix is a literal key prefix, not a NATS wildcard. Results are sorted by key.
type Lister interface {
	List(ctx context.Context, prefix string) ([]Entry, error)
}

// Watcher is the optional watch capability implemented by JetStream KV stores.
// Prefix is a literal key prefix. The watch emits current entries first, then a
// nil entry as its initial-sync marker, then subsequent revisions.
type Watcher interface {
	Watch(ctx context.Context, prefix string) (Watch, error)
}

// Watch is one running KV watch. Stop is idempotent and closes Updates.
type Watch interface {
	Updates() <-chan *Entry
	Stop() error
}

// List is a convenience wrapper that reports ErrWatchClosed if s cannot list.
func List(ctx context.Context, s Store, prefix string) ([]Entry, error) {
	l, ok := s.(Lister)
	if !ok {
		return nil, ErrWatchClosed
	}
	return l.List(ctx, prefix)
}

// StartWatch is a convenience wrapper that reports ErrWatchClosed if s cannot watch.
func StartWatch(ctx context.Context, s Store, prefix string) (Watch, error) {
	w, ok := s.(Watcher)
	if !ok {
		return nil, ErrWatchClosed
	}
	return w.Watch(ctx, prefix)
}
