package closure

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
)

// TestClosureDecision verifies payload gating, index selection, failure handling, and outcomes.
// See openspec/specs/reverse-channel/spec.md, RV-8, RV-9, RV-11 and RV-28.
func TestClosureTable(t *testing.T) {
	type row struct {
		name    string
		payload string
		index   string // "" = absent
		link    string // "" = absent
		want    []call
		wantErr bool
		state   string // the closure skipped state; "" = no skip line
		written bool   // the link closed row
	}
	invalid := func(issue string) []call { return []call{ipCall, {kind: "get", key: "ticket." + issue}} }
	rows := []row{
		{name: "payload_not_json", payload: `not json`, wantErr: true},
		{name: "payload_null", payload: `null`, wantErr: true},
		{name: "payload_array", payload: `[1]`, wantErr: true},
		{name: "payload_string", payload: `"x"`, wantErr: true},
		{name: "payload_number", payload: `5`, wantErr: true},
		{name: "resolved_absent", payload: `{"issue":"T1"}`, state: "not resolved"},
		{name: "resolved_false", payload: `{"issue":"T1","resolved":false}`, state: "not resolved"},
		{name: "resolved_null", payload: `{"issue":"T1","resolved":null}`, state: "not resolved"},
		{name: "resolved_string", payload: `{"issue":"T1","resolved":"true"}`, state: "not resolved"},
		{name: "resolved_number", payload: `{"issue":"T1","resolved":1}`, state: "not resolved"},
		{name: "issue_absent", payload: `{"resolved":true}`, wantErr: true},
		{name: "issue_null", payload: `{"issue":null,"resolved":true}`, wantErr: true},
		{name: "issue_number", payload: `{"issue":5,"resolved":true}`, wantErr: true},
		{name: "issue_empty", payload: `{"issue":"","resolved":true}`, want: invalid(""), wantErr: true},
		{name: "issue_space", payload: `{"issue":"a b","resolved":true}`, want: invalid("a b"), wantErr: true},
		{name: "index_absent", payload: eventT1, want: []call{ipCall, getIndex}, state: "no index"},
		{name: "index_string", payload: eventT1, index: `"x"`, want: []call{ipCall, getIndex}, wantErr: true},
		{name: "index_empty_object", payload: eventT1, index: `{}`, want: []call{ipCall, getIndex}, wantErr: true},
		{name: "index_link_number", payload: eventT1, index: `{"link":5}`, want: []call{ipCall, getIndex}, wantErr: true},
		{name: "index_extra_field", payload: eventT1, index: `{"link":"` + linkKey + `","x":1}`, link: openLink, want: writeRow, written: true},
		{name: "link_absent", payload: eventT1, index: indexT1, want: readsOnly, state: "no link"},
		{name: "link_not_json", payload: eventT1, index: indexT1, link: `not json`, want: readsOnly, wantErr: true},
		{name: "link_empty_object", payload: eventT1, index: indexT1, link: `{}`, want: readsOnly, wantErr: true},
		{name: "link_open_no_episode", payload: eventT1, index: indexT1, link: `{"state":"open"}`, want: readsOnly, wantErr: true},
		{name: "link_closed", payload: eventT1, index: indexT1, link: `{"state":"closed","ticket":"T1","episode":"7"}`, want: readsOnly, state: "closed"},
		{name: "link_pending", payload: eventT1, index: indexT1, link: `{"state":"pending","episode":"7"}`, want: readsOnly, state: "pending"},
		{name: "link_open_ticket_absent", payload: eventT1, index: indexT1, link: `{"state":"open","episode":"7"}`, want: readsOnly, state: "no ticket"},
		{name: "link_open_ticket_empty", payload: eventT1, index: indexT1, link: `{"state":"open","ticket":"","episode":"7"}`, want: readsOnly, state: "no ticket"},
		{name: "link_open_ticket_null", payload: eventT1, index: indexT1, link: `{"state":"open","ticket":null,"episode":"7"}`, want: readsOnly, wantErr: true},
		{name: "link_open_ticket_number", payload: eventT1, index: indexT1, link: `{"state":"open","ticket":5,"episode":"7"}`, want: readsOnly, wantErr: true},
		{name: "link_open_other_ticket", payload: eventT1, index: indexT1, link: `{"state":"open","ticket":"T2","episode":"7"}`, want: readsOnly, state: "other ticket"},
		{name: "link_open_this_ticket", payload: eventT1, index: indexT1, link: openLink, want: writeRow, written: true},
		{name: "extra_payload_fields", payload: `{"issue":"T1","resolved":true,"x":{"y":1},"z":[1]}`, index: indexT1, link: openLink, want: writeRow, written: true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			e := newEnv(t)
			if r.index != "" {
				e.data.seed(indexKey, r.index)
			}
			if r.link != "" {
				e.data.seed(linkKey, r.link)
			}
			err := e.run(e.message(r.payload, 42))
			if r.wantErr != (err != nil) {
				t.Fatalf("handler error %v, want error %v", err, r.wantErr)
			}
			wantCalls(t, e.calls, r.want)
			msgs := lines(e.log)
			switch {
			case r.wantErr:
				if len(msgs) != 0 {
					t.Fatalf("lines %v, want none on an error", msgs)
				}
			case r.state != "":
				ls := logcheck.Find(e.log.String(), "closure skipped")
				if len(msgs) != 1 || len(ls) != 1 || ls[0].Level != "INFO" || ls[0].String("state") != r.state ||
					ls[0].String("consumer") != "closure" || ls[0].String("seq") != "42" {
					t.Fatalf("lines %s, want one closure skipped with state %q", e.log, r.state)
				}
				if v, _ := e.data.value(linkKey); r.link != "" && string(v) != r.link {
					t.Fatalf("link changed to %s on a skip", v)
				}
			case r.written:
				ls := logcheck.Find(e.log.String(), "link closed")
				published := logcheck.Find(e.log.String(), "outbox published")
				if len(msgs) != 2 || len(ls) != 1 || len(published) != 1 {
					t.Fatalf("lines %s, want one link closed and one outbox published", e.log)
				}
				l := ls[0]
				if l.Level != "INFO" || l.String("consumer") != "closure" || l.String("seq") != "42" || l.String("issue") != T1 ||
					l.String("link") != linkKey || l.String("episode") != "7" || l.String("ticket") != T1 {
					t.Fatalf("link closed line %v", l.Fields)
				}
				p := published[0]
				if p.Level != "INFO" || p.String("key") != closedOutboxKey || p.String("subject") != "aegis.ticket.closed" || p.String("msg_id") != "ticket-closed:T1:7" {
					t.Fatalf("outbox published line %v", p.Fields)
				}
				v, _ := e.data.value(linkKey)
				jsonEqual(t, "closed link", v, `{"state":"closed","ticket":"T1","episode":"7"}`)
			}
			for _, c := range e.calls.list() {
				if (c.kind == "create" && (!r.written || c.key != closedOutboxKey)) ||
					(c.kind == "put" && !r.written) ||
					((c.kind == "update" || c.kind == "delete" || c.kind == "publish") && !r.written) {
					t.Fatalf("unexpected write %s", c)
				}
			}
		})
	}
}

// TestClosureWrite verifies close-link writes and exclusive ownership.
// See openspec/specs/reverse-channel/spec.md, RV-10 and RV-15.
func TestClosureWrite(t *testing.T) {
	for _, ep := range []string{"7", "4868"} {
		t.Run("episode_"+ep, func(t *testing.T) {
			e := newEnv(t)
			e.data.seed(indexKey, indexT1)
			e.data.seed(linkKey, fmt.Sprintf(`{"state":"open","ticket":"T1","episode":%q}`, ep))
			if err := e.run(e.message(eventT1, 1)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			var puts, staged, published int
			for _, c := range e.calls.list() {
				switch c.kind {
				case "put":
					puts++
					jsonEqual(t, "put value", c.value, fmt.Sprintf(`{"state":"closed","ticket":"T1","episode":%q}`, ep))
				case "create":
					staged++
					if c.key != "ticket_closed.T1."+ep {
						t.Fatalf("unexpected Create call: %s", c)
					}
				case "publish":
					published++
					if c.key != "aegis.ticket.closed" || c.msgID != "ticket-closed:T1:"+ep {
						t.Fatalf("unexpected publication: %s", c)
					}
				}
			}
			if puts != 1 || staged != 1 || published != 1 {
				t.Fatalf("%d Put, %d outbox Create, %d publish calls; want exactly 1 of each", puts, staged, published)
			}
		})
	}
	t.Run("nil_only_after_put", func(t *testing.T) {
		e := newEnv(t)
		e.data.seed(indexKey, indexT1)
		e.data.seed(linkKey, openLink)
		e.data.block = func(op, key string) bool { return op == "put" }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventT1, 1)) }()
		select {
		case err := <-done:
			t.Fatalf("the handler returned %v while the Put blocks", err)
		case <-time.After(300 * time.Millisecond):
		}
		cancel()
		if err := <-done; err == nil {
			t.Fatal("the handler returned nil although the Put never returned")
		}
	})
}

// TestClosureFailures verifies closure failure semantics and store-call deadlines.
// See openspec/specs/reverse-channel/spec.md, RV-11.
// See openspec/specs/storage/spec.md, IF-5.
func TestClosureErrors(t *testing.T) {
	other := errors.New("test: store failed")
	cases := []struct {
		name string
		op   string
		key  string
		err  error
		want []call
	}{
		{"index_get_other", "get", indexKey, other, []call{ipCall, getIndex}},
		{"index_get_deadline", "get", indexKey, context.DeadlineExceeded, []call{ipCall, getIndex}},
		{"link_get_other", "get", linkKey, other, readsOnly},
		{"link_get_deadline", "get", linkKey, context.DeadlineExceeded, readsOnly},
		{"outbox_create_other", "create", closedOutboxKey, other, closeSteps[:6]},
		{"put_invalid_key", "put", linkKey, store.ErrInvalidKey, closeSteps},
		{"put_too_large", "put", linkKey, store.ErrTooLarge, closeSteps},
		{"put_other", "put", linkKey, other, closeSteps},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.data.seed(indexKey, indexT1)
			e.data.seed(linkKey, openLink)
			e.data.fail = func(op, key string) error {
				if op == c.op && key == c.key {
					return c.err
				}
				return nil
			}
			err := e.run(e.message(eventT1, 1))
			if !errors.Is(err, c.err) {
				t.Fatalf("handler error %v, want %v", err, c.err)
			}
			wantCalls(t, e.calls, c.want)
			if msgs := lines(e.log); len(msgs) != 0 {
				t.Fatalf("lines %v, want none from the handler", msgs)
			}
		})
	}
}

// TestClosureProgress verifies every required acknowledgement-progress point.
// See openspec/specs/reverse-channel/spec.md, RV-13.
func TestClosureInProgress(t *testing.T) {
	e := newEnv(t)
	e.data.seed(indexKey, indexT1)
	e.data.seed(linkKey, openLink)
	if err := e.run(e.message(eventT1, 1)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	wantCalls(t, e.calls, writeRow)
	got := e.calls.list()
	// OBX-4 ready/flush work is post-commit and has no procedure progress point;
	// every ordered step through the close-link write keeps the old assertion.
	for i, c := range got[:len(closeSteps)] {
		if c.kind != "in_progress" && (i == 0 || got[i-1].kind != "in_progress") {
			t.Fatalf("call %s is not directly preceded by InProgress:\n%s", c, e.calls)
		}
		if c.kind == "in_progress" && i > 0 && got[i-1].kind == "in_progress" {
			t.Fatalf("two InProgress calls in a row:\n%s", e.calls)
		}
	}
	for k := 1; k <= 4; k++ {
		t.Run(fmt.Sprintf("fail_at_%d", k), func(t *testing.T) {
			fail := fmt.Errorf("rb13 in progress %d failed", k)
			e := newEnv(t)
			e.data.seed(indexKey, indexT1)
			e.data.seed(linkKey, openLink)
			m := e.message(eventT1, 1)
			m.failAt, m.failErr = k, fail
			if err := e.run(m); !errors.Is(err, fail) {
				t.Fatalf("handler error %v, want the InProgress error", err)
			}
			wantCalls(t, e.calls, closeSteps[:2*k-1])
		})
	}
}
