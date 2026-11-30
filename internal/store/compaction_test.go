package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

var membershipCompactionConflict = fmt.Errorf("membership test conflict: %w", ErrRevision)

type membershipCompactionState struct {
	entries    map[string]Entry
	revision   uint64
	deleteKeys []string
	getKeys    []string
}

type membershipCompactor struct {
	state    *membershipCompactionState
	snapshot []Entry
}

func newMembershipCompactor() *membershipCompactor {
	return &membershipCompactor{state: &membershipCompactionState{entries: make(map[string]Entry)}}
}

func (s *membershipCompactor) Create(_ context.Context, key string, value []byte) (uint64, error) {
	if _, exists := s.state.entries[key]; exists {
		return 0, ErrExists
	}
	s.state.revision++
	entry := Entry{Key: key, Value: append([]byte(nil), value...), Revision: s.state.revision}
	s.state.entries[key] = entry
	return entry.Revision, nil
}

func (s *membershipCompactor) Get(_ context.Context, key string) (Entry, error) {
	s.state.getKeys = append(s.state.getKeys, key)
	entry, exists := s.state.entries[key]
	if !exists {
		return Entry{}, ErrNotFound
	}
	return entry, nil
}

func (s *membershipCompactor) Put(context.Context, string, []byte) (uint64, error) {
	return 0, errors.New("unexpected Put")
}

func (s *membershipCompactor) Update(context.Context, string, []byte, uint64) (uint64, error) {
	return 0, errors.New("unexpected Update")
}

func (s *membershipCompactor) Delete(_ context.Context, key string, revision uint64) error {
	s.state.deleteKeys = append(s.state.deleteKeys, key)
	entry, exists := s.state.entries[key]
	if !exists || entry.Revision != revision {
		return membershipCompactionConflict
	}
	delete(s.state.entries, key)
	return nil
}

func (s *membershipCompactor) List(_ context.Context, prefix string) ([]Entry, error) {
	if s.snapshot != nil {
		return append([]Entry(nil), s.snapshot...), nil
	}
	var entries []Entry
	for key, entry := range s.state.entries {
		if strings.HasPrefix(key, prefix) {
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}

func TestSTR9MembershipCompactionTwoCompactors(t *testing.T) {
	ctx := context.Background()
	first := newMembershipCompactor()
	second := &membershipCompactor{state: first.state}
	keys := []string{"member.H.7.R1.0", "member.H.7.R2.0"}
	for _, key := range keys {
		if _, err := first.Create(ctx, key, []byte("member")); err != nil {
			t.Fatalf("Create(%s): %v", key, err)
		}
	}
	snapshot, err := first.List(ctx, "member.H.7.")
	if err != nil {
		t.Fatal(err)
	}
	first.snapshot = snapshot
	second.snapshot = snapshot
	value := []byte(`{"link":"H","episode":"7","members":2,"first_seq":1,"last_seq":2}`)

	if err := CompactMembership(ctx, first, "H", "7", value, true); err != nil {
		t.Fatalf("first compactor: %v", err)
	}
	if err := CompactMembership(ctx, second, "H", "7", value, true); err != nil {
		t.Fatalf("second compactor after losing both delete races: %v", err)
	}

	wantDeletes := []string{keys[0], keys[1], keys[0], keys[1]}
	if !reflect.DeepEqual(first.state.deleteKeys, wantDeletes) {
		t.Fatalf("Delete keys = %v, want %v", first.state.deleteKeys, wantDeletes)
	}
	if !reflect.DeepEqual(first.state.getKeys, keys) {
		t.Fatalf("conflict confirmation reads = %v, want one per lost delete %v", first.state.getKeys, keys)
	}
	first.snapshot = nil
	remaining, err := first.List(ctx, "member.H.7.")
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("member entries after two compactors = %+v, want none", remaining)
	}
	summary, exists := first.state.entries["memberc.H.7"]
	if !exists {
		t.Fatal("compacted summary is absent")
	}
	if string(summary.Value) != string(value) {
		t.Fatalf("compacted summary = %s, want %s", summary.Value, value)
	}
}

func TestSTR9MembershipCompactionPresentReplacement(t *testing.T) {
	ctx := context.Background()
	compactor := newMembershipCompactor()
	key := "member.H.9.R.0"
	if _, err := compactor.Create(ctx, key, []byte("original")); err != nil {
		t.Fatal(err)
	}
	snapshot, err := compactor.List(ctx, "member.H.9.")
	if err != nil {
		t.Fatal(err)
	}
	compactor.snapshot = snapshot
	if err := compactor.Delete(ctx, key, snapshot[0].Revision); err != nil {
		t.Fatalf("external delete: %v", err)
	}
	replacementRevision, err := compactor.Create(ctx, key, []byte("replacement"))
	if err != nil {
		t.Fatalf("external replacement: %v", err)
	}
	compactor.state.deleteKeys = nil
	compactor.state.getKeys = nil

	err = CompactMembership(ctx, compactor, "H", "9", []byte(`{"link":"H","episode":"9"}`), true)
	wantError := "store: delete compacted member member.H.9.R.0: membership test conflict: store: revision conflict"
	if err == nil || err.Error() != wantError || !errors.Is(err, ErrRevision) || !errors.Is(err, membershipCompactionConflict) {
		t.Fatalf("compaction with present replacement = %v, want exact original conflict %q", err, wantError)
	}
	if !reflect.DeepEqual(compactor.state.deleteKeys, []string{key}) || !reflect.DeepEqual(compactor.state.getKeys, []string{key}) {
		t.Fatalf("Delete keys = %v, Get keys = %v; want exactly one delete and one confirmation read", compactor.state.deleteKeys, compactor.state.getKeys)
	}
	replacement, exists := compactor.state.entries[key]
	if !exists || replacement.Revision != replacementRevision || string(replacement.Value) != "replacement" {
		t.Fatalf("replacement after conflict = %+v, exists = %v; want revision %d and replacement value", replacement, exists, replacementRevision)
	}
}
