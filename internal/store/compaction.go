package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// CompactMembership applies one STR-9 compact pending item. The transition
// supplies the exact {link,episode,members,first_seq,last_seq} JSON value. This
// function owns the required order: create-or-keep memberc first, then list and
// CAS-delete only member keys that still exist. Replaying after a crash is safe.
func CompactMembership(ctx context.Context, s Store, linkHash, episode string, value []byte, enabled bool) error {
	if !enabled {
		return ErrCompactionDisabled
	}
	if linkHash == "" || episode == "" || strings.Contains(linkHash, ".") || strings.Contains(episode, ".") {
		return fmt.Errorf("%w: invalid membership identity %q %q", ErrInvalidKey, linkHash, episode)
	}
	compactedKey := "memberc." + linkHash + "." + episode
	if _, err := s.Create(ctx, compactedKey, value); err != nil && !errors.Is(err, ErrExists) {
		return fmt.Errorf("store: compact membership %s: %w", compactedKey, err)
	}
	entries, err := List(ctx, s, "member."+linkHash+"."+episode+".")
	if err != nil {
		return fmt.Errorf("store: list membership %s.%s: %w", linkHash, episode, err)
	}
	for _, entry := range entries {
		if err := DeleteAtRevision(ctx, s, entry.Key, entry.Revision); err != nil {
			return fmt.Errorf("store: delete compacted member %s: %w", entry.Key, err)
		}
	}
	return nil
}
