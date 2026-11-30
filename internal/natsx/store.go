package natsx

import (
	"context"
	"errors"
	"fmt"

	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// kvStore implements one store.Store with one JetStream KV bucket. It exposes
// create, get, and overwrite operations but no delete operation.
// See openspec/specs/storage/design.md, "Implementation map".
// See openspec/specs/storage/spec.md, IF-1, MOD-6, and LNK-16.
type kvStore struct {
	bucket string
	kv     jetstream.KeyValue
}

var _ store.Store = (*kvStore)(nil)

// Create maps to KeyValue.Create within CallTimeout.
// See openspec/specs/storage/spec.md, IF-2 and IF-5.
func (s *kvStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	rev, err := s.kv.Create(ctx, key, value)
	if err != nil {
		return 0, mapErr(s.bucket, "create", err)
	}
	return rev, nil
}

// Get maps to KeyValue.Get within CallTimeout.
// See openspec/specs/storage/spec.md, IF-3 and IF-5.
func (s *kvStore) Get(ctx context.Context, key string) (store.Entry, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	e, err := s.kv.Get(ctx, key)
	if err != nil {
		return store.Entry{}, mapErr(s.bucket, "get", err)
	}
	return store.Entry{Key: e.Key(), Value: e.Value(), Revision: e.Revision(), Created: e.Created()}, nil
}

// Put maps to KeyValue.Put within CallTimeout and can create or overwrite a key.
// It uses the same invalid-key and oversized-value mapping as Create and Get.
// See openspec/specs/storage/spec.md, LNK-16 and IF-5.
func (s *kvStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	rev, err := s.kv.Put(ctx, key, value)
	if err != nil {
		return 0, mapErr(s.bucket, "put", err)
	}
	return rev, nil
}

// mapErr preserves the nats.go cause while mapping known outcomes to store
// sentinels; another cause remains a wrapped store failure.
// See openspec/specs/storage/spec.md, IF-2 through IF-4.
// See openspec/specs/ingestion/spec.md, MOD-11.
func mapErr(bucket, op string, err error) error {
	switch {
	case errors.Is(err, jetstream.ErrKeyExists):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrExists, err)
	case errors.Is(err, jetstream.ErrKeyNotFound):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrNotFound, err)
	case errors.Is(err, jetstream.ErrInvalidKey):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrInvalidKey, err)
	case errors.Is(err, nats.ErrMaxPayload):
		return fmt.Errorf("natsx: %s %s: %w: %w", op, bucket, store.ErrTooLarge, err)
	default:
		return fmt.Errorf("natsx: %s %s: %w", op, bucket, err)
	}
}
