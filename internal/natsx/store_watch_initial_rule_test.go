package natsx

import (
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

// TestKVWatchInitialCompleteRule pins the decision that ends the initial view.
// The snapshot's count and last sequence are the targets; they are unreachable
// when the server removed messages between the snapshot and the replay, and a
// fresh status read then must tell a removed key from an undelivered one.
func TestKVWatchInitialCompleteRule(t *testing.T) {
	cases := []struct {
		name                              string
		snapshotSubjects, snapshotLastSeq uint64
		seen                              int
		maxRevision                       uint64
		fresh                             *jetstream.StreamState
		want                              bool
	}{
		{name: "quiescent stream reaches both snapshot targets", snapshotSubjects: 20, snapshotLastSeq: 20, seen: 20, maxRevision: 20, want: true},
		{name: "busy stream passes the snapshot end", snapshotSubjects: 4, snapshotLastSeq: 100, seen: 4, maxRevision: 150, want: true},
		{name: "no fresh status keeps waiting", snapshotSubjects: 200, snapshotLastSeq: 300, seen: 199, maxRevision: 300, want: false},
		{name: "key removed in the middle of a quiet stream", snapshotSubjects: 200, snapshotLastSeq: 300, seen: 199, maxRevision: 300, fresh: &jetstream.StreamState{FirstSeq: 1, LastSeq: 300, NumSubjects: 199}, want: true},
		{name: "stream end removed on a quiet stream", snapshotSubjects: 200, snapshotLastSeq: 300, seen: 199, maxRevision: 290, fresh: &jetstream.StreamState{FirstSeq: 1, LastSeq: 300, NumSubjects: 199}, want: true},
		{name: "undelivered key still exists on a quiet stream", snapshotSubjects: 200, snapshotLastSeq: 300, seen: 199, maxRevision: 290, fresh: &jetstream.StreamState{FirstSeq: 1, LastSeq: 300, NumSubjects: 200}, want: false},
		{name: "stream moved on past the snapshot", snapshotSubjects: 200, snapshotLastSeq: 300, seen: 199, maxRevision: 290, fresh: &jetstream.StreamState{FirstSeq: 1, LastSeq: 350, NumSubjects: 201}, want: false},
		{name: "busy stream guard alone refuses a moved-on stream", snapshotSubjects: 200, snapshotLastSeq: 300, seen: 200, maxRevision: 290, fresh: &jetstream.StreamState{FirstSeq: 1, LastSeq: 350, NumSubjects: 190}, want: false},
		{name: "bucket emptied after the snapshot", snapshotSubjects: 20, snapshotLastSeq: 20, seen: 0, maxRevision: 0, fresh: &jetstream.StreamState{FirstSeq: 21, LastSeq: 20, NumSubjects: 0}, want: true},
		{name: "early native marker while keys exist", snapshotSubjects: 20, snapshotLastSeq: 20, seen: 0, maxRevision: 0, fresh: &jetstream.StreamState{FirstSeq: 1, LastSeq: 20, NumSubjects: 20}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			watch := &kvWatch{snapshotSubjects: tc.snapshotSubjects, snapshotLastSeq: tc.snapshotLastSeq}
			if got := watch.initialComplete(tc.seen, tc.maxRevision, tc.fresh); got != tc.want {
				t.Fatalf("initialComplete(seen=%d, maxRevision=%d, fresh=%+v) = %v, want %v", tc.seen, tc.maxRevision, tc.fresh, got, tc.want)
			}
		})
	}
}
