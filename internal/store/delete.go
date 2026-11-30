package store

import (
	"context"
	"errors"
)

// DeleteAtRevision deletes key at revision and treats an already absent key as
// success. JetStream KV reports a revision conflict when another actor wins the
// delete race, so an ErrRevision result is confirmed with one follow-up read.
// A present key, or any other read result, preserves the original conflict.
func DeleteAtRevision(ctx context.Context, bucket Store, key string, revision uint64) error {
	err := bucket.Delete(ctx, key, revision)
	if err == nil || errors.Is(err, ErrNotFound) {
		return nil
	}
	if !errors.Is(err, ErrRevision) {
		return err
	}
	if _, getErr := bucket.Get(ctx, key); errors.Is(getErr, ErrNotFound) {
		return nil
	}
	return err
}
