package ticket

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

// Fixed link values for fake-driven checks: the two-field form linking writes,
// its equivalent spelling with ticket "",
// and the ticketed open-link form.
const (
	linkTwoField = `{"state":"open","episode":"7"}`
	linkEmptyID  = `{"state":"open","ticket":"","episode":"7"}`
	linkTicketed = `{"state":"open","ticket":"` + T1 + `","episode":"7"}`
	linkClosed   = `{"state":"closed","episode":"7","ticket":"` + T1 + `"}`
	linkPending  = `{"state":"pending","episode":"7"}`
)

// inProgress, getLink, getRecords, resolve, createIssue, createIndex, putLink
// and addComment are the calls of the want lists below. The TEV outbox stage
// is an ordered step; its ready/flush calls follow the successful ordered run.
var (
	inProgress       = call{kind: "in_progress"}
	getLink          = call{kind: "get", store: "data", key: linkKey(N1)}
	getRecords       = call{kind: "get", store: "records", key: keyA}
	resolveCall      = call{kind: "resolve", shortName: project}
	createCall       = call{kind: "create", project: PID, summary: summary("7", N1), description: description("firing", N1)}
	commentCall      = call{kind: "comment", issue: T1, text: comment("firing", N1)}
	pollCall         = call{kind: "poll", issue: T1}
	createIndex      = call{kind: "create", store: "data", key: indexPrefix + T1}
	createdOutboxKey = "ticket_created." + T1
	stageCreated     = call{kind: "create", store: "data", key: createdOutboxKey}
	putLink          = call{kind: "put", store: "data", key: linkKey(N1)}
)

// outboxFlush is the OBX-4 sequence after a successful ordered run.
func outboxFlush(key, subject, msgID string) []call {
	return []call{
		{kind: "get", store: "data", key: key},
		{kind: "update", store: "data", key: key},
		{kind: "get", store: "data", key: key},
		{kind: "publish", subject: subject, msgID: msgID},
		{kind: "delete", store: "data", key: key},
	}
}

// wantCreateThroughLink is the creation branch through its final ordered step.
func wantCreateThroughLink() []call {
	return []call{
		inProgress,
		getLink,
		inProgress,
		getRecords,
		inProgress,
		resolveCall,
		inProgress,
		createCall,
		inProgress,
		createIndex,
		inProgress,
		stageCreated,
		inProgress,
		putLink,
	}
}

// wantCreate is the call list of the successful creation branch.
func wantCreate() []call {
	calls := wantCreateThroughLink()
	return append(calls, outboxFlush(createdOutboxKey, "aegis.ticket", "ticket-created:"+T1)...)
}

// wantCommentThroughComment stops after the external comment, before TEV-5.
func wantCommentThroughComment() []call {
	return []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall, inProgress, commentCall}
}

func repeatOutboxKey(seq uint64) string {
	return fmt.Sprintf("ticket_repeat.%s.%d", T1, seq)
}

// wantCommentWith is the successful comment branch for a specific text and seq.
func wantCommentWith(commentStep call, inputSeq uint64) []call {
	key := repeatOutboxKey(inputSeq)
	calls := []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall, inProgress, commentStep,
		inProgress, {kind: "create", store: "data", key: key}}
	return append(calls, outboxFlush(key, "aegis.ticket.repeat", fmt.Sprintf("ticket-repeat:%s:%d", T1, inputSeq))...)
}

// wantComment is the call list of the successful comment branch, with the
// required poll before the comment and the TEV-5 staged entry and flush after it.
func wantComment(seq ...uint64) []call {
	inputSeq := uint64(42)
	if len(seq) != 0 {
		inputSeq = seq[0]
	}
	return wantCommentWith(commentCall, inputSeq)
}

// seedRecord stores one record under record.<A> whose first alert has status
// and the alertname N1.
func seedRecord(e *env, alerts string) {
	e.records.seed(keyA, []byte(recordValue(recA, alerts)))
}

// seedLink stores the link of N1 with value.
func seedLink(e *env, value string) {
	e.data.seed(linkKey(N1), []byte(value))
}

// TestTicketCreate verifies the complete new-ticket transition and outcome record.
// See openspec/specs/ticketing/spec.md, YT-2, YT-4, YT-5, YT-6, YT-7, YT-8, YT-11, YT-16 and YT-19.
func TestTicketFirstEvent(t *testing.T) {
	e := newEnv(t)
	seedRecord(e, alertPlain("firing", N1))
	seedLink(e, linkTwoField)
	if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	wantCalls(t, e.calls, wantCreate())
	// Values include the ticket index and three-field link with unchanged
	// episode; create carries the resolved project and exact issue texts.
	jsonEqual(t, "index value", callValue(t, e.calls, "create", indexPrefix+T1),
		[]byte(fmt.Sprintf(`{"link":%q}`, linkKey(N1))))
	jsonEqual(t, "link value", callValue(t, e.calls, "put", linkKey(N1)),
		[]byte(fmt.Sprintf(`{"state":"open","ticket":%q,"episode":"7"}`, T1)))
	// No Put on the records store, no records call other than Get, and no
	// comment call.
	for _, c := range e.calls.list() {
		if c.kind == "put" && c.store == "records" {
			t.Fatalf("ticket-creation branch wrote the records store with Put: %s", c)
		}
		if c.store == "records" && c.kind != "get" {
			t.Fatalf("records call %s is not a read", c)
		}
		if c.kind == "comment" {
			t.Fatalf("ticket-creation branch made a comment call: %s", c)
		}
	}
	// The success line follows the create answer; the handler returns nil only
	// after the link Put.
	lines := logcheck.Find(e.log.String(), "ticket created")
	if len(lines) != 1 {
		t.Fatalf("%d ticket created lines, want 1:\n%s", len(lines), e.log)
	}
	l := lines[0]
	if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("seq") != "42" ||
		l.String("link") != linkKey(N1) || l.String("episode") != "7" || l.String("ticket") != T1 {
		t.Fatalf("ticket created line %v", l.Fields)
	}
	published := logcheck.Find(e.log.String(), "outbox published")
	if len(published) != 1 || published[0].String("key") != createdOutboxKey ||
		published[0].String("subject") != "aegis.ticket" || published[0].String("msg_id") != "ticket-created:"+T1 {
		t.Fatalf("outbox published lines %v, want the TEV-1 fixed-id publication", published)
	}
}

// TestTicketComment verifies the existing-ticket comment branch and outcome record.
// See openspec/specs/ticketing/spec.md, YT-2, YT-9, YT-11 and YT-19.
func TestTicketComment(t *testing.T) {
	for _, status := range []string{"firing", "resolved"} {
		t.Run(status, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain(status, N1))
			seedLink(e, linkTicketed)
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 43)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			// The two reads happen first regardless of link state, then one
			// comment with the required text and exactly the required TEV-5
			// outbox stage and post-commit publication.
			wantCalls(t, e.calls, wantCommentWith(call{kind: "comment", issue: T1, text: comment(status, N1)}, 43))
			for _, c := range e.calls.list() {
				if (c.kind == "create" && c.store == "data" && c.key != repeatOutboxKey(43)) || c.kind == "put" || c.kind == "resolve" {
					t.Fatalf("the comment branch made an unrelated write or resolve: %s", c)
				}
				if c.store == "records" && c.kind != "get" {
					t.Fatalf("records call %s is not a read", c)
				}
			}
			lines := logcheck.Find(e.log.String(), "comment added")
			if len(lines) != 1 {
				t.Fatalf("%d comment added lines, want 1:\n%s", len(lines), e.log)
			}
			l := lines[0]
			if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("seq") != "43" ||
				l.String("link") != linkKey(N1) || l.String("episode") != "7" || l.String("ticket") != T1 {
				t.Fatalf("comment added line %v", l.Fields)
			}
		})
	}
}

// TestTicketSkip verifies non-actionable ticket states and their outcome records.
// See openspec/specs/ticketing/spec.md, YT-2, YT-11 and YT-19.
func TestTicketSkipped(t *testing.T) {
	cases := []struct {
		name  string
		link  string
		state string
	}{
		{"closed", linkClosed, "closed"},
		{"other_state", linkPending, "pending"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, tc.link)
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 44)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			// The two reads happen first, then no YouTrack request and no
			// store write.
			wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords})
			for _, c := range e.calls.list() {
				if c.kind == "create" || c.kind == "put" || c.kind == "resolve" || c.kind == "comment" {
					t.Fatalf("the skip row wrote or requested: %s", c)
				}
			}
			lines := logcheck.Find(e.log.String(), "ticket skipped")
			if len(lines) != 1 {
				t.Fatalf("%d ticket skipped lines, want 1:\n%s", len(lines), e.log)
			}
			l := lines[0]
			if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("seq") != "44" ||
				l.String("link") != linkKey(N1) || l.String("state") != tc.state {
				t.Fatalf("ticket skipped line %v, want state %s", l.Fields, tc.state)
			}
		})
	}
}

// TestTicketInputFailures verifies branch-specific payload and link validation.
// See openspec/specs/ticketing/spec.md, YT-2, YT-3, YT-5, YT-10, YT-11 and YT-12.
func TestTicketErrors(t *testing.T) {
	errStore := errors.New("bt4 store error")
	errTransport := errors.New("bt4 transport error")
	deadline := fmt.Errorf("bt4 deadline: %w", context.DeadlineExceeded)
	// afterInputReads is the expected error path after the two input reads, with no
	// call follows the failing step).
	afterInputReads := []call{inProgress, getLink, inProgress, getRecords}
	// afterPoll is the want list of an error after the poll of the comment
	// The comment text is built only after an unresolved poll result.
	// See openspec/specs/ticketing/spec.md, RV-18.
	afterPoll := []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall}
	type tc struct {
		name       string
		setup      func(e *env)
		payload    string
		want       []call
		createdLog bool  // a failure after creation has already logged the readable issue id
		wantErr    error // when set, the error must wrap it
	}
	cases := []tc{
		{name: "payload_not_json", payload: "not json"},
		{name: "payload_array", payload: `[1,2]`},
		{name: "payload_number", payload: `42`},
		{name: "payload_extra_field", payload: `{"link":"` + linkKey(N1) + `","record":"` + keyA + `","alert":0,"extra":1}`},
		{name: "payload_no_link", payload: `{"record":"` + keyA + `","alert":0}`},
		{name: "payload_link_not_string", payload: `{"link":5,"record":"` + keyA + `","alert":0}`},
		{name: "payload_no_record", payload: `{"link":"` + linkKey(N1) + `","alert":0}`},
		{name: "payload_record_not_string", payload: `{"link":"` + linkKey(N1) + `","record":5,"alert":0}`},
		{name: "payload_no_alert", payload: `{"link":"` + linkKey(N1) + `","record":"` + keyA + `"}`},
		{name: "payload_alert_string", payload: `{"link":"` + linkKey(N1) + `","record":"` + keyA + `","alert":"0"}`},
		{name: "payload_alert_negative", payload: `{"link":"` + linkKey(N1) + `","record":"` + keyA + `","alert":-1}`},
		{name: "payload_alert_not_integer", payload: `{"link":"` + linkKey(N1) + `","record":"` + keyA + `","alert":1.5}`},
		{
			name: "link_get_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.data.fail = func(op, key string) error {
					if op == "get" {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink},
		},
		{
			name:    "link_absent",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "record_not_found",
			setup:   func(e *env) { seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "record_get_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.records.fail = func(op, key string) error {
					if op == "get" {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "record_get_deadline",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.records.fail = func(op, key string) error {
					if op == "get" {
						return deadline
					}
					return nil
				}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "record_not_json",
			setup:   func(e *env) { e.records.seed(keyA, []byte("not json")); seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "record_not_object",
			setup:   func(e *env) { e.records.seed(keyA, []byte(`[1]`)); seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "record_no_body",
			setup:   func(e *env) { e.records.seed(keyA, []byte(`{"id":"x"}`)); seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "body_not_object",
			setup:   func(e *env) { e.records.seed(keyA, []byte(`{"id":"x","body":1}`)); seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "body_no_alerts",
			setup:   func(e *env) { e.records.seed(keyA, []byte(`{"id":"x","body":{}}`)); seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "body_alerts_not_array",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":{}}}`))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "body_alerts_short",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, linkTwoField) },
			payload: eventPayload(linkKey(N1), keyA, 1),
			want:    afterInputReads,
		},
		{
			name: "alert_not_object",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":[1]}}`))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			// The null is the second spelling of an element that is not an
			// object; null counts as the
			// "not a" form): encoding/json unmarshals it into a map as a nil
			// no-op, so the check must refuse the nil map itself.
			name: "alert_null_element",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":[null]}}`))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			// The same null element on a closed link: input reads fail before
			// every state branch, including skipped states.
			name: "alert_null_element_closed_link",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":[null]}}`))
				seedLink(e, linkClosed)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_not_json",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, "not json") },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_no_state",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, `{"episode":"7"}`) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_state_not_string",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, `{"state":5,"episode":"7"}`) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_state_null",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, `{"state":null,"episode":"7"}`) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_open_no_episode",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, `{"state":"open"}`) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_open_episode_not_string",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, `{"state":"open","episode":7}`) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name:    "link_open_episode_null",
			setup:   func(e *env) { seedRecord(e, alertPlain("firing", N1)); seedLink(e, `{"state":"open","episode":null}`) },
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "link_ticket_not_string",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, `{"state":"open","ticket":5,"episode":"7"}`)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "link_ticket_null",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, `{"state":"open","ticket":null,"episode":"7"}`)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		// The creation branch: a field the branch needs that is absent, null
		// or not a string is an error before any request.
		{
			name: "create_body_no_externalURL",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":[`+alertPlain("firing", N1)+`]}}`))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_no_status",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"startsAt":"`+startsAt+`","labels":{"alertname":"`+N1+`"}}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_status_null",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":null,"startsAt":"`+startsAt+`","labels":{"alertname":"`+N1+`"}}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_no_labels",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":"`+startsAt+`"}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_labels_not_object",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":"`+startsAt+`","labels":1}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_no_alertname",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":"`+startsAt+`","labels":{}}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_alertname_null",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":"`+startsAt+`","labels":{"alertname":null}}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_no_startsAt",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","labels":{"alertname":"`+N1+`"}}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		{
			name: "create_alert_startsAt_null",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":null,"labels":{"alertname":"`+N1+`"}}`)))
				seedLink(e, linkTwoField)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterInputReads,
		},
		// The comment branch uses the same cases except externalURL.
		{
			name: "comment_alert_no_status",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"startsAt":"`+startsAt+`","labels":{"alertname":"`+N1+`"}}`)))
				seedLink(e, linkTicketed)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterPoll,
		},
		{
			name: "comment_alert_no_labels",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":"`+startsAt+`"}`)))
				seedLink(e, linkTicketed)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterPoll,
		},
		{
			name: "comment_alert_no_alertname",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","startsAt":"`+startsAt+`","labels":{}}`)))
				seedLink(e, linkTicketed)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterPoll,
		},
		{
			name: "comment_alert_no_startsAt",
			setup: func(e *env) {
				e.records.seed(keyA, []byte(recordValue(recA, `{"status":"firing","labels":{"alertname":"`+N1+`"}}`)))
				seedLink(e, linkTicketed)
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    afterPoll,
		},
		// Error answers, transport errors, and the request deadline
		// observed through the fake's delay).
		{
			name: "resolve_error_answer",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["resolve"] = []ytResult{{status: 500}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall},
		},
		{
			name: "resolve_transport_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["resolve"] = []ytResult{{err: errTransport}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall},
		},
		{
			name: "create_error_answer",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{status: 403}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall},
		},
		{
			name: "create_transport_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{err: errTransport}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall},
		},
		{
			name: "create_deadline",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{delay: 11 * time.Second}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "resolve_deadline",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["resolve"] = []ytResult{{delay: 11 * time.Second}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "ticket_repeat_outbox_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTicketed)
				e.data.fail = func(op, key string) error {
					if op == "create" && key == repeatOutboxKey(42) {
						return errStore
					}
					return nil
				}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    append(wantCommentThroughComment(), inProgress, call{kind: "create", store: "data", key: repeatOutboxKey(42)}),
		},
		{
			name: "comment_deadline",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTicketed)
				e.client.set["comment"] = []ytResult{{delay: 11 * time.Second}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    wantCommentThroughComment(),
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "comment_error_answer",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTicketed)
				e.client.set["comment"] = []ytResult{{status: 500}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    wantCommentThroughComment(),
		},
		{
			name: "comment_transport_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTicketed)
				e.client.set["comment"] = []ytResult{{err: errTransport}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    wantCommentThroughComment(),
		},
		// A 2xx create answer that carries no readable issue id is a failure
		// and empty readable ids are failures.
		{
			name: "create_2xx_id_absent",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{status: 200, body: `{}`}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall},
		},
		{
			name: "create_2xx_id_not_string",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{status: 200, body: `{"idReadable":5}`}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall},
		},
		{
			name: "create_2xx_id_empty",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{status: 200, body: `{"idReadable":""}`}}
			},
			payload: eventPayload(linkKey(N1), keyA, 0),
			want:    []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall},
		},
		// Store failures on the creation branch: the index Create and the link
		// Put. A failure after the create answer has already logged its issue id.
		{
			name: "index_invalid_key",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.client.set["create"] = []ytResult{{id: "bad key!"}} // outside the KV key grammar
				e.data.fail = func(op, key string) error {
					if op == "create" && key == indexPrefix+"bad key!" {
						return store.ErrInvalidKey
					}
					return nil
				}
			},
			payload:    eventPayload(linkKey(N1), keyA, 0),
			want:       []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall, inProgress, {kind: "create", store: "data", key: indexPrefix + "bad key!"}},
			createdLog: true,
		},
		{
			name: "index_too_large",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.data.fail = func(op, key string) error {
					if op == "create" && key == indexPrefix+T1 {
						return store.ErrTooLarge
					}
					return nil
				}
			},
			payload:    eventPayload(linkKey(N1), keyA, 0),
			want:       []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall, inProgress, createIndex},
			createdLog: true,
		},
		{
			name: "index_create_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.data.fail = func(op, key string) error {
					if op == "create" && key == indexPrefix+T1 {
						return errStore
					}
					return nil
				}
			},
			payload:    eventPayload(linkKey(N1), keyA, 0),
			want:       []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall, inProgress, createIndex},
			createdLog: true,
		},
		{
			name: "ticket_created_outbox_error",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.data.fail = func(op, key string) error {
					if op == "create" && key == createdOutboxKey {
						return errStore
					}
					return nil
				}
			},
			payload:    eventPayload(linkKey(N1), keyA, 0),
			want:       wantCreateThroughLink()[:12],
			createdLog: true,
		},
		{
			name: "link_put_fails",
			setup: func(e *env) {
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTwoField)
				e.data.fail = func(op, key string) error {
					if op == "put" {
						return errStore
					}
					return nil
				}
			},
			payload:    eventPayload(linkKey(N1), keyA, 0),
			want:       wantCreateThroughLink(),
			createdLog: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			if c.setup != nil {
				c.setup(e)
			}
			err := e.run(t, e.message(c.payload, 42))
			if err == nil {
				t.Fatal("the handler returned nil, want an error")
			}
			if c.wantErr != nil && !errors.Is(err, c.wantErr) {
				t.Fatalf("handler error %v, want one wrapping %v", err, c.wantErr)
			}
			// Nothing was called after the failing step.
			wantCalls(t, e.calls, c.want)
			// An error before the create answer gives no line from the
			// handler; a failure after it has already logged ticket created
			// outcome record.
			n := len(logcheck.Find(e.log.String(), "ticket created")) +
				len(logcheck.Find(e.log.String(), "comment added")) +
				len(logcheck.Find(e.log.String(), "ticket skipped"))
			if c.createdLog && n != 1 {
				t.Fatalf("%d handler lines after a failure past the create answer, want 1:\n%s", n, e.log)
			}
			if !c.createdLog && n != 0 {
				t.Fatalf("%d handler lines after an error:\n%s", n, e.log)
			}
		})
	}

	// Separately: a Create of the index with ErrExists is not an error — the
	// run continues to the link Put and returns nil.
	t.Run("index_create_exists", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTwoField)
		e.data.seed(indexPrefix+T1, []byte(`{}`))
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, wantCreate())
	})

	// Separately, a link with ticket "" runs the creation branch with the
	// no-ticket spelling.
	t.Run("link_empty_ticket", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkEmptyID)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, wantCreate())
	})

	// Separately: a record whose body holds the key alerts twice — first array
	// with an alert of N2, last with an alert of N1 — runs the creation branch
	// on the alert of the LAST array: the summary names N1 and no call reads
	// N2, as required for the selected alert.
	// See openspec/specs/ticketing/spec.md, YT-2.
	t.Run("duplicate_alerts_keys", func(t *testing.T) {
		e := newEnv(t)
		dup := fmt.Sprintf(`{"id":%q,"received_at":"2026-11-08T10:00:00Z","path":"/v1/alertmanager","body":{"externalURL":%q,"alerts":[%s],"alerts":[%s]}}`,
			recA, externalURL, alertPlain("firing", N2), alertPlain("firing", N1))
		e.records.seed(keyA, []byte(dup))
		seedLink(e, linkTwoField)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, wantCreate())
		for _, c := range e.calls.list() {
			if strings.Contains(c.summary, N2) || strings.Contains(c.description, N2) {
				t.Fatalf("a call of the first alerts array: %s", c)
			}
		}
	})

	// Separately: a body without externalURL on the comment branch is not an
	// error because the comment text does not use it.
	t.Run("comment_body_without_externalURL", func(t *testing.T) {
		e := newEnv(t)
		e.records.seed(keyA, []byte(`{"id":"x","body":{"alerts":[`+alertPlain("firing", N1)+`]}}`))
		seedLink(e, linkTicketed)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, wantComment())
	})

	// Separately: a present but empty string field concatenates as itself,
	// with no substitution — an empty externalURL and an empty
	// alertname.
	t.Run("empty_string_fields", func(t *testing.T) {
		e := newEnv(t)
		e.records.seed(keyA, []byte(fmt.Sprintf(`{"id":%q,"body":{"externalURL":"","alerts":[{"status":"","startsAt":"","labels":{"alertname":""}}]}}`, recA)))
		seedLink(e, linkTwoField)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		want := summary("7", "")
		desc := "\n\n" + "  " + "  since "
		for _, c := range e.calls.list() {
			if c.kind == "create" && c.store == "" {
				if c.summary != want {
					t.Fatalf("summary %q, want %q", c.summary, want)
				}
				if c.description != desc {
					t.Fatalf("description %q, want %q", c.description, desc)
				}
				return
			}
		}
		t.Fatalf("no create call:\n%s", e.calls)
	})
}

// TestTicketProgressFailures verifies progress points and ticketing failure semantics.
// See openspec/specs/ticketing/spec.md, YT-11, YT-12 and YT-14.
func TestTicketInProgress(t *testing.T) {
	rows := []struct {
		name string
		link string // "" = absent
		want []call
	}{
		{"absent_link", "", []call{inProgress, getLink, inProgress, getRecords}},
		{"open_without_ticket", linkTwoField, wantCreate()},
		{"open_with_ticket", linkTicketed, wantComment()},
		{"closed_link", linkClosed, []call{inProgress, getLink, inProgress, getRecords}},
		{"unrecognized_state", linkPending, []call{inProgress, getLink, inProgress, getRecords}},
		{"invalid_link_value", "not json", []call{inProgress, getLink, inProgress, getRecords}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			if row.link != "" {
				seedLink(e, row.link)
			}
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil && row.name != "absent_link" && row.name != "invalid_link_value" {
				t.Fatalf("handler: %v", err)
			}
			wantCalls(t, e.calls, row.want)
			got := e.calls.list()
			var n int
			for _, c := range got {
				if c.kind == "in_progress" {
					n++
				}
			}
			// Every ordered store/client call through emit is directly preceded
			// by InProgress. OBX-4 ready/flush operations are post-commit.
			for i, c := range got[:2*n] {
				if c.kind == "in_progress" {
					continue
				}
				if i == 0 || got[i-1].kind != "in_progress" {
					t.Fatalf("call %s is not preceded by InProgress:\n%s", c, e.calls)
				}
			}
			// An InProgress set to fail at its k-th call makes the handler
			// return that error, and the store or client call that would
			// follow is absent from the list: the list ends with the k-th
			// InProgress.
			for k := 1; k <= n; k++ {
				fail := fmt.Errorf("bt5 in progress %d failed", k)
				e := newEnv(t)
				seedRecord(e, alertPlain("firing", N1))
				if row.link != "" {
					seedLink(e, row.link)
				}
				m := e.message(eventPayload(linkKey(N1), keyA, 0), 42)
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

// TestTicketStop verifies interruption and ticket consumer lifecycle handling.
// See openspec/specs/ticketing/spec.md, YT-12.
// See openspec/specs/process-lifecycle/spec.md, YT-15.
func TestTicketStop(t *testing.T) {
	t.Run("blocked_records_get", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTwoField)
		e.records.block = func(op, key string) bool { return op == "get" && key == keyA }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventPayload(linkKey(N1), keyA, 0), 42)) }()
		waitCalls(t, e, 4) // InProgress, the link Get, InProgress, the blocked record Get
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("handler error %v, want one wrapping context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the handler did not return after the cancel")
		}
		wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords})
	})
	t.Run("blocked_create", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTwoField)
		e.client.set["create"] = []ytResult{{delay: time.Hour}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventPayload(linkKey(N1), keyA, 0), 42)) }()
		waitCalls(t, e, 8) // through the create call, which blocks in its delay
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("handler error %v, want one wrapping context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the handler did not return after the cancel")
		}
		wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords, inProgress, resolveCall, inProgress, createCall})
	})
}

// TestTicketTexts verifies exact summary, description, comment, and required-field rules.
// See openspec/specs/ticketing/spec.md, YT-7, YT-8, YT-9 and YT-10.
func TestTicketTexts(t *testing.T) {
	cases := []struct {
		episode string
		summary string
	}{
		{"7", "test AEGIS-00000007 " + N1},
		{"4868", "test AEGIS-00004868 " + N1},
		{"123456789", "test AEGIS-123456789 " + N1}, // longer than eight digits is written in full
	}
	for _, tc := range cases {
		t.Run("episode_"+tc.episode, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, fmt.Sprintf(`{"state":"open","episode":%q}`, tc.episode))
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			for _, c := range e.calls.list() {
				if c.kind == "create" && c.store == "" {
					if c.summary != tc.summary {
						t.Fatalf("summary %q, want %q", c.summary, tc.summary)
					}
					if want := description("firing", N1); c.description != want {
						t.Fatalf("description %q, want %q", c.description, want)
					}
					return
				}
			}
			t.Fatalf("no create call:\n%s", e.calls)
		})
	}
	// A resolved alert changes only the status word of the description and the
	// comment text.
	t.Run("resolved_word", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("resolved", N1))
		seedLink(e, linkTwoField)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		for _, c := range e.calls.list() {
			if c.kind == "create" && c.store == "" {
				if c.summary != summary("7", N1) {
					t.Fatalf("summary %q, want %q", c.summary, summary("7", N1))
				}
				if want := description("resolved", N1); c.description != want {
					t.Fatalf("description %q, want %q", c.description, want)
				}
				if strings.Contains(c.description, "firing  "+N1) {
					t.Fatalf("description %q names the firing word", c.description)
				}
				return
			}
		}
		t.Fatalf("no create call:\n%s", e.calls)
	})
	e2 := newEnv(t)
	seedRecord(e2, alertPlain("resolved", N1))
	seedLink(e2, linkTicketed)
	if err := e2.run(t, e2.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	for _, c := range e2.calls.list() {
		if c.kind == "comment" {
			if want := comment("resolved", N1); c.text != want {
				t.Fatalf("comment %q, want %q", c.text, want)
			}
			if strings.Contains(c.text, "firing") {
				t.Fatalf("comment %q names the firing word", c.text)
			}
			return
		}
	}
	t.Fatalf("no comment call:\n%s", e2.calls)
}

// TestTicketRedelivery verifies project-cache and commit-point retry semantics.
// See openspec/specs/ticketing/spec.md, YT-13 and YT-16.
func TestTicketProjectCache(t *testing.T) {
	// Two creation-branch runs of two links: exactly one resolve call, its PID
	// carried by both creates.
	e := newEnv(t)
	seedRecord(e, alertPlain("firing", N1))
	seedRecord(e, alertPlain("firing", N2))
	e.data.seed(linkKey(N1), []byte(linkTwoField))
	e.data.seed(linkKey(N2), []byte(`{"state":"open","episode":"8"}`))
	for i, key := range []string{linkKey(N1), linkKey(N2)} {
		if err := e.run(t, e.message(eventPayload(key, keyA, 0), uint64(50+i))); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	var resolves, creates int
	for _, c := range e.calls.list() {
		switch {
		case c.kind == "resolve":
			resolves++
			if c.shortName != project {
				t.Fatalf("resolve of %q, want %q", c.shortName, project)
			}
		case c.kind == "create" && c.store == "":
			creates++
			if c.project != PID {
				t.Fatalf("create carries the project %q, want %q", c.project, PID)
			}
		}
	}
	if resolves != 1 || creates != 2 {
		t.Fatalf("%d resolves and %d creates, want 1 and 2:\n%s", resolves, creates, e.calls)
	}

	// A run whose resolve fails does not cache: the next run resolves again
	// because only a successful resolution is cached.
	e2 := newEnv(t)
	seedRecord(e2, alertPlain("firing", N1))
	seedRecord(e2, alertPlain("firing", N2))
	e2.data.seed(linkKey(N1), []byte(linkTwoField))
	e2.data.seed(linkKey(N2), []byte(`{"state":"open","episode":"8"}`))
	e2.client.set["resolve"] = []ytResult{{err: errors.New("bt8 resolve down")}, {id: PID}}
	if err := e2.run(t, e2.message(eventPayload(linkKey(N1), keyA, 0), 51)); err == nil {
		t.Fatal("the failed resolve returned nil")
	}
	if err := e2.run(t, e2.message(eventPayload(linkKey(N2), keyA, 0), 52)); err != nil {
		t.Fatalf("second run: %v", err)
	}
	resolves = 0
	for _, c := range e2.calls.list() {
		if c.kind == "resolve" {
			resolves++
		}
	}
	if resolves != 2 {
		t.Fatalf("%d resolves, want 2 (the failure was not cached):\n%s", resolves, e2.calls)
	}

	// A comment-branch run makes no resolve call.
	e3 := newEnv(t)
	seedRecord(e3, alertPlain("firing", N1))
	seedLink(e3, linkTicketed)
	if err := e3.run(t, e3.message(eventPayload(linkKey(N1), keyA, 0), 53)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	for _, c := range e3.calls.list() {
		if c.kind == "resolve" {
			t.Fatalf("the comment branch resolved: %s", c)
		}
	}
}

// TestTicketLogLines verifies every ticketing state outcome record.
// See openspec/specs/ticketing/spec.md, YT-11 and YT-19.
func TestTicketLogLines(t *testing.T) {
	e := newEnv(t)
	// The label values and the annotations of the input hold the marker, and
	// so does the record's externalURL.
	markerURL := "http://" + logMarker + ".invalid:9093"
	e.records.seed(keyA, []byte(fmt.Sprintf(`{"id":%q,"body":{"externalURL":%q,"alerts":[%s]}}`, recA, markerURL, alertJSON("firing", N1))))
	seedLink(e, linkTwoField)
	// An open link without a ticket creates one.
	if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 101)); err != nil {
		t.Fatalf("ticket creation: %v", err)
	}
	// An open link with a ticket adds a comment.
	seedLink(e, linkTicketed)
	if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 102)); err != nil {
		t.Fatalf("ticket comment: %v", err)
	}
	// Closed and unrecognized link states skip ticketing.
	seedLink(e, linkClosed)
	if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 103)); err != nil {
		t.Fatalf("closed link: %v", err)
	}
	seedLink(e, linkPending)
	if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 104)); err != nil {
		t.Fatalf("unrecognized link state: %v", err)
	}
	created := logcheck.Find(e.log.String(), "ticket created")
	if len(created) != 1 {
		t.Fatalf("%d ticket created lines, want 1:\n%s", len(created), e.log)
	}
	added := logcheck.Find(e.log.String(), "comment added")
	if len(added) != 1 {
		t.Fatalf("%d comment added lines, want 1:\n%s", len(added), e.log)
	}
	for _, l := range append(created, added...) {
		if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("link") != linkKey(N1) ||
			l.String("episode") != "7" || l.String("ticket") != T1 {
			t.Fatalf("line %v, want consumer %s on %s episode 7 ticket %s", l.Fields, ConsumerName, linkKey(N1), T1)
		}
	}
	if created[0].String("seq") != "101" || added[0].String("seq") != "102" {
		t.Fatalf("seq values %q and %q, want 101 and 102", created[0].String("seq"), added[0].String("seq"))
	}
	skipped := logcheck.Find(e.log.String(), "ticket skipped")
	if len(skipped) != 2 {
		t.Fatalf("%d ticket skipped lines, want 2:\n%s", len(skipped), e.log)
	}
	for i, want := range []string{"closed", "pending"} {
		l := skipped[i]
		if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("link") != linkKey(N1) || l.String("state") != want {
			t.Fatalf("ticket skipped line %d %v, want state %s", i+1, l.Fields, want)
		}
	}
	// An error case that fails before the create answer gives no line from the
	// handler (a delivery failing later has already logged ticket created;
	// that lost-result case is covered by the wiring tests).
	e2 := newEnv(t)
	seedRecord(e2, alertPlain("firing", N1))
	if err := e2.run(t, e2.message(eventPayload(linkKey(N1), keyA, 0), 105)); err == nil {
		t.Fatal("the error case returned nil")
	}
	if n := len(logcheck.Lines(e2.log.String())); n != 0 {
		t.Fatalf("%d lines after an error case:\n%s", n, e2.log)
	}
	// Every line passes logcheck.Check against the three ticketing outcome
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
