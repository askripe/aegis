package migrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/askripe/aegis/internal/store"
)

// SeedShadow copies the data bucket once using create-only shadow writes and
// returns the number of keys it created. A repeated identical seed is a no-op;
// any missing or divergent shadow value is reported rather than overwriting
// prior shadow work.
func SeedShadow(ctx context.Context, production, shadow store.Store) (int, error) {
	if production == nil || shadow == nil {
		return 0, errors.New("migrate: seed-shadow production and shadow stores are required")
	}
	copied := 0
	source, err := store.List(ctx, production, "")
	if err != nil {
		return 0, fmt.Errorf("migrate: seed-shadow read production: %w", err)
	}
	existing, err := store.List(ctx, shadow, "")
	if err != nil {
		return 0, fmt.Errorf("migrate: seed-shadow read shadow: %w", err)
	}
	existingByKey := make(map[string]store.Entry, len(existing))
	sourceByKey := make(map[string]store.Entry, len(source))
	for _, entry := range existing {
		existingByKey[entry.Key] = entry
	}
	for _, entry := range source {
		sourceByKey[entry.Key] = entry
	}
	for key := range existingByKey {
		if _, present := sourceByKey[key]; !present {
			return 0, fmt.Errorf("migrate: seed-shadow destination has additional key %s", key)
		}
	}
	for _, entry := range source {
		if current, present := existingByKey[entry.Key]; present {
			if !bytes.Equal(entry.Value, current.Value) {
				return 0, fmt.Errorf("migrate: seed-shadow destination differs at %s", entry.Key)
			}
			continue
		}
		// A prior interrupted seed may have created only a prefix. Resume by
		// creating missing keys, never by replacing an existing shadow value.
		if _, err := shadow.Create(ctx, entry.Key, entry.Value); err != nil {
			return copied, fmt.Errorf("migrate: seed-shadow create %s: %w", entry.Key, err)
		}
		copied++
	}
	return copied, nil
}
