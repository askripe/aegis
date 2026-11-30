package linker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

// Fixed link values for fake-driven checks.
const (
	linkOpen7    = `{"state":"open","episode":"7"}`
	linkClosed7  = `{"state":"closed","episode":"7"}`
	linkPending7 = `{"state":"pending","episode":"7"}`
)

// inProgress, getRecords, getLink, createLink, putLink, createMember and
// publish are the calls of the want lists below.
var (
	inProgress   = call{kind: "in_progress"}
	getRecords   = call{kind: "get", store: "records", key: keyA}
	getLink      = call{kind: "get", store: "data", key: linkKey(N1)}
	createLink   = call{kind: "create", store: "data", key: linkKey(N1)}
	putLink      = call{kind: "put", store: "data", key: linkKey(N1)}
	createMember = call{kind: "create", store: "data", key: memberKey(N1, "42", keyA, 0)}
	publish      = call{kind: "publish", subject: Subject, msgID: "linking:42"}
)

// memberCall is the membership write of one run.
func memberCall(name, episode, record string, alert int, seq uint64) call {
	return call{kind: "create", store: "data", key: memberKey(name, episode, record, alert)}
}

// publishCall is the link event of one run.
func publishCall(seq uint64) call {
	return call{kind: "publish", subject: Subject, msgID: fmt.Sprintf("linking:%d", seq)}
}

// seedRecord stores one record under record.<A> whose first alert has the
// status and the alertname N1.
func seedRecord(e *env, alerts string) {
	e.records.seed(keyA, []byte(recordValue(recA, alerts)))
}

// TestFiringAbsent verifies the complete absent-to-open linking transition.
// See openspec/specs/linking/spec.md, LNK-2, LNK-3, LNK-4, LNK-5, LNK-7, LNK-8, LNK-9, LNK-10, LNK-11 and LNK-14.
// See openspec/specs/storage/spec.md, LNK-16.
func TestLinkerFirstFiring(t *testing.T) {
	e := newEnv(t)
	seedRecord(e, alertPlain("firing", N1))
	m := e.message(eventPayload(keyA, 0), 42)
	if err := e.run(t, m); err != nil {
		t.Fatalf("handler: %v", err)
	}
	wantCalls(t, e.calls, []call{
		inProgress,
		getRecords,
		inProgress,
		getLink,
		inProgress,
		createLink,
		inProgress,
		createMember,
		inProgress,
		publish,
	})
	// The stored link, membership, and published event values.
	jsonEqual(t, "link value", callValue(t, e.calls, "create", linkKey(N1)), []byte(`{"state":"open","episode":"42"}`))
	jsonEqual(t, "member value", callValue(t, e.calls, "create", memberKey(N1, "42", keyA, 0)),
		[]byte(fmt.Sprintf(`{"link":%q,"episode":"42","record":%q,"alert":0}`, linkKey(N1), keyA)))
	jsonEqual(t, "link event", callValue(t, e.calls, "publish", Subject),
		[]byte(fmt.Sprintf(`{"link":%q,"record":%q,"alert":0}`, linkKey(N1), keyA)))
	// No Put on either store and no records call other than Get.
	for _, c := range e.calls.list() {
		if c.kind == "put" {
			t.Fatalf("new-link branch wrote with Put: %s", c)
		}
		if c.store == "records" && c.kind != "get" {
			t.Fatalf("records call %s is not a read", c)
		}
	}
	// The successful linking outcome line.
	lines := logcheck.Find(e.log.String(), "alert linked")
	if len(lines) != 1 {
		t.Fatalf("%d alert linked lines, want 1:\n%s", len(lines), e.log)
	}
	l := lines[0]
	if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("seq") != "42" ||
		l.String("link") != linkKey(N1) || l.String("episode") != "42" || l.String("opened") != "true" {
		t.Fatalf("alert linked line %v", l.Fields)
	}

	// Separately: a record whose body holds the key alerts twice; of duplicate
	// alerts keys the last counts, so the same calls happen on
	// link.H(N1) and none on link.H(N0).
	e2 := newEnv(t)
	dup := fmt.Sprintf(`{"id":%q,"received_at":"2026-11-05T10:00:00Z","path":"/v1/alertmanager","body":{"alerts":[%s],"alerts":[%s]}}`,
		recA, alertPlain("firing", N0), alertPlain("firing", N1))
	e2.records.seed(keyA, []byte(dup))
	if err := e2.run(t, e2.message(eventPayload(keyA, 0), 42)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	for _, c := range e2.calls.list() {
		if strings.Contains(c.key, h(N0)) {
			t.Fatalf("a call on the %s key of the first alerts array: %s", h(N0), c)
		}
	}
	wantCalls(t, e2.calls, []call{
		inProgress,
		getRecords,
		inProgress,
		getLink,
		inProgress,
		createLink,
		inProgress,
		createMember,
		inProgress,
		publish,
	})
	jsonEqual(t, "link value", callValue(t, e2.calls, "create", linkKey(N1)), []byte(`{"state":"open","episode":"42"}`))
}

// TestFiringOpen verifies membership updates without overwriting an open link.
// See openspec/specs/linking/spec.md, LNK-3, LNK-6, LNK-8 and LNK-11.
func TestLinkerOpenLinkReused(t *testing.T) {
	runs := []struct {
		status string
		record string
		alert  int
		seq    uint64
	}{
		{"firing", keyA, 0, 10},
		{"resolved", keyA, 0, 11},
		{"other", keyA, 0, 12},
		{"firing", keyB, 2, 13},
	}
	for _, r := range runs {
		t.Run(r.status+"_"+fmt.Sprint(r.alert), func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain(r.status, N1)+","+alertPlain("firing", N1)+","+alertPlain("firing", N1))
			e.records.seed(keyB, []byte(recordValue(recB, alertPlain("firing", N2)+","+alertPlain("firing", N2)+","+alertPlain(r.status, N1))))
			e.data.seed(linkKey(N1), []byte(linkOpen7))
			if err := e.run(t, e.message(eventPayload(r.record, r.alert), r.seq)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			for _, c := range e.calls.list() {
				if c.key == linkKey(N1) && (c.kind == "create" || c.kind == "put") {
					t.Fatalf("the open link was written: %s", c)
				}
			}
			wantCalls(t, e.calls, []call{
				inProgress,
				{kind: "get", store: "records", key: r.record},
				inProgress,
				getLink,
				inProgress,
				memberCall(N1, "7", r.record, r.alert, r.seq),
				inProgress,
				publishCall(r.seq),
			})
			jsonEqual(t, "member value", callValue(t, e.calls, "create", memberKey(N1, "7", r.record, r.alert)),
				[]byte(fmt.Sprintf(`{"link":%q,"episode":"7","record":%q,"alert":%d}`, linkKey(N1), r.record, r.alert)))
			// An open link is never overwritten.
			// See openspec/specs/linking/spec.md, LNK-6.
			if string(e.data.value(linkKey(N1))) != linkOpen7 {
				t.Fatalf("the open link value changed to %s", e.data.value(linkKey(N1)))
			}
		})
	}
}

// TestFiringClosed verifies reopening a closed link with a new episode.
// See openspec/specs/linking/spec.md, LNK-6, LNK-7 and LNK-11.
// See openspec/specs/storage/spec.md, LNK-16.
func TestLinkerClosedLinkReopened(t *testing.T) {
	e := newEnv(t)
	seedRecord(e, alertPlain("firing", N1))
	e.data.seed(linkKey(N1), []byte(linkClosed7))
	if err := e.run(t, e.message(eventPayload(keyA, 0), 50)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	wantCalls(t, e.calls, []call{
		inProgress,
		getRecords,
		inProgress,
		getLink,
		inProgress,
		putLink,
		inProgress,
		memberCall(N1, "50", keyA, 0, 50),
		inProgress,
		publishCall(50),
	})
	for _, c := range e.calls.list() {
		if c.kind == "create" && c.key == linkKey(N1) {
			t.Fatalf("the closed link was written with Create: %s", c)
		}
	}
	jsonEqual(t, "link value", callValue(t, e.calls, "put", linkKey(N1)), []byte(`{"state":"open","episode":"50"}`))
	jsonEqual(t, "member value", callValue(t, e.calls, "create", memberKey(N1, "50", keyA, 0)),
		[]byte(fmt.Sprintf(`{"link":%q,"episode":"50","record":%q,"alert":0}`, linkKey(N1), keyA)))
	jsonEqual(t, "link event", callValue(t, e.calls, "publish", Subject),
		[]byte(fmt.Sprintf(`{"link":%q,"record":%q,"alert":0}`, linkKey(N1), keyA)))
}

// TestResolvedWithoutOpenLink verifies the resolved-event no-op states.
// See openspec/specs/linking/spec.md, LNK-11.
func TestLinkerNotLinked(t *testing.T) {
	cases := []struct {
		name   string
		status string
		link   string // "" = absent
	}{
		{"resolved_absent", "resolved", ""},
		{"resolved_closed", "resolved", linkClosed7},
		{"other_absent", "other", ""},
		{"firing_other_state", "firing", linkPending7},
		// A stored value whose state is the literal string "absent" is distinct
		// from a key that is not present in the store.
		{"firing_stored_absent_state", "firing", `{"state":"absent","episode":"7"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain(tc.status, N1))
			if tc.link != "" {
				e.data.seed(linkKey(N1), []byte(tc.link))
			}
			if err := e.run(t, e.message(eventPayload(keyA, 0), 60)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			// After the two Get calls nothing is written and nothing published.
			wantCalls(t, e.calls, []call{inProgress, getRecords, inProgress, getLink})
		})
	}
}

// TestLinkingFailures verifies membership, state, and persistence failure boundaries.
// See openspec/specs/linking/spec.md, LNK-8, LNK-11 and LNK-12.
func TestLinkerErrors(t *testing.T) {
	errStore := errors.New("lt6 store error")
	deadline := fmt.Errorf("lt6 deadline: %w", context.DeadlineExceeded)
	cases := []struct {
		name    string
		setup   func(e *env)
		payload string
		want    []call
	}{
		{name: "payload_not_json", payload: "not json"},
		{name: "payload_array", payload: `[1,2]`},
		{name: "payload_number", payload: `42`},
		{name: "payload_extra_field", payload: `{"record":"` + keyA + `","alert":0,"extra":1}`},
		{name: "payload_no_record", payload: `{"alert":0}`},
		{name: "payload_record_not_string", payload: `{"record":5,"alert":0}`},
		{name: "payload_no_alert", payload: `{"record":"` + keyA + `"}`},
		{name: "payload_alert_string", payload: `{"record":"` + keyA + `","alert":"0"}`},
		{name: "payload_alert_negative", payload: `{"record":"` + keyA + `","alert":-1}`},
		{name: "payload_alert_not_integer", payload: `{"record":"` + keyA + `","alert":1.5}`},
		{
			name:    "record_not_found",
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "record_get_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.records.fail = func(op, key string) error {
					if op == "get" {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "record_get_deadline",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.records.fail = func(op, key string) error {
					if op == "get" {
						return deadline
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "record_not_json",
			setup: func(e *env) {
				e.records.seed(keyA, []byte("not json"))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "record_not_object",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`[1]`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "record_no_body",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x"}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "body_no_alerts",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{}}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "body_alerts_not_array",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":{}}}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "body_alerts_short",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
			},
			payload: eventPayload(keyA, 1),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "alert_no_status",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"labels":{"alertname":"`+N1+`"}}`)))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "alert_status_null",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":null,"labels":{"alertname":"`+N1+`"}}`)))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "alert_no_alertname",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing"}`)))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "link_get_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.fail = func(op, key string) error {
					if op == "get" {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "alert_alertname_null",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","labels":{"alertname":null}}`)))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords},
		},
		{
			name: "link_not_json",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte("not json"))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_no_state",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(`{"episode":"7"}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_state_not_string",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(`{"state":5,"episode":"7"}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_state_null",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(`{"state":null,"episode":"7"}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_open_no_episode",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(`{"state":"open"}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_open_episode_not_string",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(`{"state":"open","episode":7}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_open_episode_null",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(`{"state":"open","episode":null}`))
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink},
		},
		{
			name: "link_create_exists",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.fail = func(op, key string) error {
					if op == "create" && key == linkKey(N1) {
						return store.ErrExists
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink, inProgress, createLink},
		},
		{
			name: "link_create_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.fail = func(op, key string) error {
					if op == "create" && key == linkKey(N1) {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink, inProgress, createLink},
		},
		{
			name: "link_put_fails",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.seed(linkKey(N1), []byte(linkClosed7))
				e.data.fail = func(op, key string) error {
					if op == "put" {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink, inProgress, putLink},
		},
		{
			name: "member_create_fails",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.data.fail = func(op, key string) error {
					if op == "create" && key == memberKey(N1, "42", keyA, 0) {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink, inProgress, createLink, inProgress, createMember},
		},
		{
			name: "publish_fails",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				e.bus.fail = func(subject, msgID string) error { return errStore }
			},
			payload: eventPayload(keyA, 0),
			want:    []call{inProgress, getRecords, inProgress, getLink, inProgress, createLink, inProgress, createMember, inProgress, publish},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			if tc.setup != nil {
				tc.setup(e)
			}
			err := e.run(t, e.message(tc.payload, 42))
			if err == nil {
				t.Fatal("the handler returned nil, want an error")
			}
			// Nothing was called after the failing step.
			wantCalls(t, e.calls, tc.want)
			// An error gives no outcome line from the handler.
			if n := len(logcheck.Find(e.log.String(), "alert linked")) + len(logcheck.Find(e.log.String(), "alert not linked")); n != 0 {
				t.Fatalf("%d handler lines after an error:\n%s", n, e.log)
			}
		})
	}

	// Separately: a membership Create returning ErrExists is not an error; the
	// publish follows and the handler returns nil.
	t.Run("member_create_exists", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		e.data.seed(memberKey(N1, "42", keyA, 0), []byte(`{}`))
		if err := e.run(t, e.message(eventPayload(keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, []call{inProgress, getRecords, inProgress, getLink, inProgress, createLink, inProgress, createMember, inProgress, publish})
	})
}

// TestLinkingProgressFailures verifies every required progress point and failure boundary.
// See openspec/specs/linking/spec.md, LNK-12 and LNK-14.
func TestLinkerInProgress(t *testing.T) {
	rows := []struct {
		name   string
		link   string // "" = absent
		status string
		want   []call
	}{
		{"firing_absent", "", "firing",
			[]call{inProgress, getRecords, inProgress, getLink, inProgress, createLink, inProgress, createMember, inProgress, publish}},
		{"firing_closed", linkClosed7, "firing",
			[]call{inProgress, getRecords, inProgress, getLink, inProgress, putLink, inProgress, createMember, inProgress, publish}},
		{"firing_open", linkOpen7, "firing",
			[]call{inProgress, getRecords, inProgress, getLink, inProgress, memberCall(N1, "7", keyA, 0, 42), inProgress, publish}},
		{"resolved_open", linkOpen7, "resolved",
			[]call{inProgress, getRecords, inProgress, getLink, inProgress, memberCall(N1, "7", keyA, 0, 42), inProgress, publish}},
		{"resolved_absent", "", "resolved",
			[]call{inProgress, getRecords, inProgress, getLink}},
		{"unrecognized_state", linkPending7, "firing",
			[]call{inProgress, getRecords, inProgress, getLink}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain(row.status, N1))
			if row.link != "" {
				e.data.seed(linkKey(N1), []byte(row.link))
			}
			if err := e.run(t, e.message(eventPayload(keyA, 0), 42)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			got := e.calls.list()
			// Every store and bus call is directly preceded by one InProgress.
			for i, c := range got {
				if c.kind == "in_progress" {
					continue
				}
				if i == 0 || got[i-1].kind != "in_progress" {
					t.Fatalf("call %s is not preceded by InProgress:\n%s", c, e.calls)
				}
			}
			var n int
			for _, c := range got {
				if c.kind == "in_progress" {
					n++
				}
			}
			// An InProgress set to fail at its k-th call makes the handler
			// return that error, and the store or bus call that would follow
			// is absent: the list ends with the k-th InProgress.
			for k := 1; k <= n; k++ {
				fail := fmt.Errorf("lt7 in progress %d failed", k)
				e := newEnv(t)
				seedRecord(e, alertPlain(row.status, N1))
				if row.link != "" {
					e.data.seed(linkKey(N1), []byte(row.link))
				}
				m := e.message(eventPayload(keyA, 0), 42)
				m.failAt, m.failErr = k, fail
				err := e.run(t, m)
				if !errors.Is(err, fail) {
					t.Fatalf("k = %d: handler error %v, want the InProgress error", k, err)
				}
				end := -1
				seen := 0
				for i, c := range row.want {
					if c.kind == "in_progress" {
						seen++
					}
					if seen == k {
						end = i
						break
					}
				}
				wantCalls(t, e.calls, row.want[:end+1])
			}
		})
	}
}

// TestLinkingStop verifies interruption and consumer lifecycle handling.
// See openspec/specs/linking/spec.md, LNK-12.
// See openspec/specs/process-lifecycle/spec.md, LNK-15.
func TestLinkerStop(t *testing.T) {
	t.Run("blocked_get", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		e.data.block = func(op, key string) bool { return op == "get" && key == linkKey(N1) }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventPayload(keyA, 0), 42)) }()
		waitCalls(t, e, 4) // InProgress, record Get, InProgress, the blocked link Get
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("handler error %v, want one wrapping context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the handler did not return after the cancel")
		}
		wantCalls(t, e.calls, []call{inProgress, getRecords, inProgress, getLink})
	})
	t.Run("blocked_publish", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		e.bus.block = func(subject, msgID string) bool { return subject == Subject }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventPayload(keyA, 0), 42)) }()
		waitCalls(t, e, 10)
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("handler error %v, want one wrapping context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the handler did not return after the cancel")
		}
		wantCalls(t, e.calls, []call{inProgress, getRecords, inProgress, getLink, inProgress, createLink, inProgress, createMember, inProgress, publish})
	})
}

// waitCalls waits until the call list holds n calls.
func waitCalls(t *testing.T, e *env, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(e.calls.list()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("only %d calls within 10s, want %d:\n%s", len(e.calls.list()), n, e.calls)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestLinkingLogLines covers historical ordered linking outcomes. PRC-20 governs ordered
// procedure logs; LNM-11 specifies the native link process logs.
func TestLinkerLogLines(t *testing.T) {
	e := newEnv(t)
	// One run per observed linking state: label values and annotations
	// of the input alert hold the marker, which no line may hold.
	runs := []struct {
		link    string // "" = absent
		status  string
		opened  string // the wanted value of opened; "" when the run writes "alert not linked"
		episode string
		state   string // the wanted state of "alert not linked"
	}{
		{link: "", status: "firing", opened: "true", episode: "101"},
		{link: linkClosed7, status: "firing", opened: "true", episode: "102"},
		{link: linkOpen7, status: "firing", opened: "false", episode: "7"},
		{link: linkOpen7, status: "resolved", opened: "false", episode: "7"},
		{link: "", status: "resolved", state: "absent"},
		{link: linkClosed7, status: "resolved", state: "closed"},
		{link: linkPending7, status: "firing", state: "pending"},
	}
	for i, r := range runs {
		e.records.seed(keyA, []byte(recordValue(recA, alertJSON(r.status, N1))))
		if r.link == "" {
			e.data.remove(linkKey(N1))
		} else {
			e.data.seed(linkKey(N1), []byte(r.link))
		}
		if err := e.run(t, e.message(eventPayload(keyA, 0), uint64(100+i+1))); err != nil {
			t.Fatalf("run %d (%s, link %q): %v", i+1, r.status, r.link, err)
		}
	}
	linked := logcheck.Find(e.log.String(), "alert linked")
	if len(linked) != 4 {
		t.Fatalf("%d alert linked lines, want 4:\n%s", len(linked), e.log)
	}
	for i, want := range []string{"true", "true", "false", "false"} {
		l := linked[i]
		if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("link") != linkKey(N1) ||
			l.String("opened") != want || l.String("episode") == "" {
			t.Fatalf("alert linked line %d %v, want consumer %s on %s opened %s", i+1, l.Fields, ConsumerName, linkKey(N1), want)
		}
	}
	notLinked := logcheck.Find(e.log.String(), "alert not linked")
	if len(notLinked) != 3 {
		t.Fatalf("%d alert not linked lines, want 3:\n%s", len(notLinked), e.log)
	}
	for i, want := range []string{"absent", "closed", "pending"} {
		l := notLinked[i]
		if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("link") != linkKey(N1) || l.String("state") != want {
			t.Fatalf("alert not linked line %d %v, want state %s", i+1, l.Fields, want)
		}
	}
	// An error case gives no line from the handler.
	e3 := newEnv(t)
	if err := e3.run(t, e3.message("not json", 200)); err == nil {
		t.Fatal("the error case returned nil")
	}
	if n := len(logcheck.Lines(e3.log.String())); n != 0 {
		t.Fatalf("%d lines after an error case:\n%s", n, e3.log)
	}
	// Every line passes logcheck.Check against the table with both linking
	// rows, and no line holds the marker (checked again at cleanup).
	for _, line := range logcheck.Lines(e.log.String()) {
		if err := logcheck.Check([]byte(line)); err != nil {
			t.Fatalf("line not in the table: %v", err)
		}
		if strings.Contains(line, logMarker) {
			t.Fatalf("the line holds the marker: %s", line)
		}
	}
}
