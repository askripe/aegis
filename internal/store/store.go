// Package store defines the core's bucket-scoped data-store interface. Package
// natsx implements it with JetStream KV. The interface has no delete operation;
// Create preserves immutable records while Put supports mutable link state.
// See openspec/specs/storage/design.md, "Implementation map".
// See openspec/specs/storage/spec.md, IF-1, MOD-6, and LNK-16.
package store

import (
	"context"
	"errors"
	"time"
)

// The sentinel errors distinguish create conflicts, absent values, invalid keys,
// and values that exceed the server limit. Implementations wrap them for errors.Is.
// See openspec/specs/storage/spec.md, IF-2, IF-3, and IF-4.
// See openspec/specs/ingestion/spec.md, MOD-11.
var (
	ErrExists     = errors.New("store: key exists")      // Create on a key that already exists
	ErrNotFound   = errors.New("store: key not found")   // Get on an absent key
	ErrInvalidKey = errors.New("store: invalid key")     // key outside the KV key rule
	ErrTooLarge   = errors.New("store: value too large") // value over the NATS maximum payload
)

// Entry is one stored value.
type Entry struct {
	Key      string
	Value    []byte
	Revision uint64    // the KV revision (sequence in the bucket's backing stream)
	Created  time.Time // server time of the write
}

// Store is ONE bucket. The core holds one Store per bucket: records (aegis_records) and data (aegis).
type Store interface {
	// Create writes value under key only if key does not exist. It never overwrites.
	Create(ctx context.Context, key string, value []byte) (revision uint64, err error)
	// Get returns the latest value of key.
	Get(ctx context.Context, key string) (Entry, error)
	// Put writes value under key whether or not key exists; link transitions use it as their overwrite operation.
	// See openspec/specs/storage/spec.md, LNK-16.
	Put(ctx context.Context, key string, value []byte) (revision uint64, err error)
}
