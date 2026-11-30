package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

type deleteAtRevisionTestStore struct {
	Store
	deleteErr error
	getEntry  Entry
	getErr    error
	deletes   int
	gets      int
	key       string
	revision  uint64
}

func (s *deleteAtRevisionTestStore) Delete(_ context.Context, key string, revision uint64) error {
	s.deletes++
	s.key = key
	s.revision = revision
	return s.deleteErr
}

func (s *deleteAtRevisionTestStore) Get(context.Context, string) (Entry, error) {
	s.gets++
	return s.getEntry, s.getErr
}

func TestDeleteAtRevision(t *testing.T) {
	conflict := fmt.Errorf("delete conditioned on revision 4: %w", ErrRevision)
	readFailure := errors.New("injected read failure")
	for _, tc := range []struct {
		name      string
		deleteErr error
		getEntry  Entry
		getErr    error
		want      error
		wantGets  int
	}{
		{name: "delete_succeeds"},
		{name: "direct_not_found_is_success", deleteErr: fmt.Errorf("delete: %w", ErrNotFound)},
		{name: "conflict_and_absent_is_success", deleteErr: conflict, getErr: fmt.Errorf("get: %w", ErrNotFound), wantGets: 1},
		{name: "present_replacement_returns_original_conflict", deleteErr: conflict,
			getEntry: Entry{Key: "member.H.1.R.0", Value: []byte("replacement"), Revision: 9}, want: conflict, wantGets: 1},
		{name: "read_failure_returns_original_conflict", deleteErr: conflict, getErr: readFailure, want: conflict, wantGets: 1},
		{name: "unrelated_delete_failure_unchanged", deleteErr: readFailure, want: readFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bucket := &deleteAtRevisionTestStore{deleteErr: tc.deleteErr, getEntry: tc.getEntry, getErr: tc.getErr}
			err := DeleteAtRevision(context.Background(), bucket, "member.H.1.R.0", 4)
			if err != tc.want {
				t.Fatalf("DeleteAtRevision error = %v, want exact error %v", err, tc.want)
			}
			if bucket.deletes != 1 || bucket.key != "member.H.1.R.0" || bucket.revision != 4 {
				t.Fatalf("Delete calls = %d, key = %q, revision = %d; want one call for member.H.1.R.0 at revision 4",
					bucket.deletes, bucket.key, bucket.revision)
			}
			if bucket.gets != tc.wantGets {
				t.Fatalf("Get calls = %d, want %d", bucket.gets, tc.wantGets)
			}
		})
	}
}
