package ticket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
)

// seedTicketed plants the open link of name with the ticket id issue.
func seedTicketed(t *testing.T, c *natsx.Conn, name, issue string) {
	t.Helper()
	v := fmt.Sprintf(`{"state":"open","ticket":%q,"episode":"7"}`, issue)
	if _, err := c.Data().Put(context.Background(), linkKey(name), []byte(v)); err != nil {
		t.Fatalf("seed %s: %v", linkKey(name), err)
	}
}

// youtrackMsgs is the number of aegis.youtrack messages of stream AEGIS.
func youtrackMsgs(t *testing.T, s *testnats.Server) uint64 {
	t.Helper()
	return subjects(t, s, "AEGIS", "aegis.youtrack")["aegis.youtrack"]
}

// youtrackMsgID is the Nats-Msg-Id of the last aegis.youtrack message of
// stream AEGIS, read through the server's JetStream API.
func youtrackMsgID(t *testing.T, s *testnats.Server) string {
	t.Helper()
	var resp struct {
		Message *struct {
			Header []byte `json:"hdrs"`
		} `json:"message"`
	}
	if err := s.JS("STREAM.MSG.GET.AEGIS", map[string]any{"last_by_subj": "aegis.youtrack"}, &resp); err != nil {
		t.Fatalf("msg get AEGIS aegis.youtrack: %v", err)
	}
	if resp.Message == nil {
		t.Fatalf("no aegis.youtrack message in AEGIS")
	}
	for _, line := range strings.Split(string(resp.Message.Header), "\r\n") {
		if v, ok := strings.CutPrefix(line, "Nats-Msg-Id:"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// lineOf returns the lines of msg whose seq is seq.
func lineOf(lb *logBuf, msg string, seq uint64) []logcheck.Line {
	var out []logcheck.Line
	for _, l := range logcheck.Find(lb.String(), msg) {
		if l.String("seq") == strconv.FormatUint(seq, 10) {
			out = append(out, l)
		}
	}
	return out
}

// TestPollWiring verifies the real poll request, result parsing, and failure boundary.
// See openspec/specs/ticketing/spec.md, RV-17 and RV-20.
func TestPollRequest(t *testing.T) {
	c, _, yt, lb := openTicket(t)
	// MaxDeliver 1: a failed run is terminated at once, so the next case is
	// not held behind it (MaxAckPending 1).
	consumeTicket(t, c, lb, yt.URL(), 0, 1)
	const resolvedForm = `{"resolved":1794311449708,"idReadable":"T1","$type":"Issue"}`
	const notResolvedForm = `{"resolved":null,"idReadable":"T1","$type":"Issue"}`
	cases := []struct {
		name    string
		answer  testyt.Answer
		outcome string // "publish", "comment", "fail"
	}{
		{"recorded_resolved", answerJSON(200, resolvedForm), "publish"},
		{"recorded_not_resolved", answerJSON(200, notResolvedForm), "comment"},
		{"short_resolved", answerJSON(200, `{"resolved":1794311449708}`), "publish"},
		{"lower_bound", answerJSON(200, `{"resolved":946684800000}`), "publish"},
		{"last_ms_under_upper", answerJSON(200, `{"resolved":4102444799999}`), "publish"},
		{"exponent_form", answerJSON(200, `{"resolved":1.5e12}`), "publish"},
		{"fractional", answerJSON(200, `{"resolved":1794311449708.5}`), "publish"},
		{"zero", answerJSON(200, `{"resolved":0}`), "fail"},
		{"negative", answerJSON(200, `{"resolved":-1}`), "fail"},
		{"under_lower", answerJSON(200, `{"resolved":946684799999}`), "fail"},
		{"upper_bound", answerJSON(200, `{"resolved":4102444800000}`), "fail"},
		{"seconds", answerJSON(200, `{"resolved":1794311449}`), "fail"},
		{"microseconds", answerJSON(200, `{"resolved":1794311449708000}`), "fail"},
		{"status_201_resolved", answerJSON(201, `{"resolved":1794311449708}`), "publish"},
		{"null_200", answerJSON(200, `{"resolved":null}`), "comment"},
		{"null_202", answerJSON(202, `{"resolved":null}`), "comment"},
		{"null_299", answerJSON(299, `{"resolved":null}`), "comment"},
		{"empty_object", answerJSON(200, `{}`), "fail"},
		{"date_string", answerJSON(200, `{"resolved":"2026-11-08T10:00:00Z"}`), "fail"},
		{"empty_string", answerJSON(200, `{"resolved":""}`), "fail"},
		{"true", answerJSON(200, `{"resolved":true}`), "fail"},
		{"false", answerJSON(200, `{"resolved":false}`), "fail"},
		{"object", answerJSON(200, `{"resolved":{}}`), "fail"},
		{"array", answerJSON(200, `{"resolved":[]}`), "fail"},
		{"not_json", answerJSON(200, `not json`), "fail"},
		{"null_trailing_data", answerJSON(200, `{"resolved":null} garbage`), "fail"},
		{"resolved_trailing_data", answerJSON(200, `{"resolved":1794311449708}xyz`), "fail"},
		{"status_204", answerJSON(204, ``), "fail"},
		{"status_301", answerJSON(301, `{}`), "fail"},
		{"status_404", answerJSON(404, `{}`), "fail"},
		{"status_500", answerJSON(500, `{}`), "fail"},
		{"delayed_12s", testyt.Answer{Status: 200, Body: `{"resolved":null}`, Delay: 12 * time.Second}, "fail"},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("rb16-%d", i)
			issue := fmt.Sprintf("SRE-%d", 300+i)
			yt.Set(pollPath(issue), tc.answer)
			yt.Set(commentPath(issue), answerJSON(200, `{}`))
			key := putRecord(t, c, fmt.Sprintf("01ARZ3NDEKTSV4RRFFQ69G5%03d", i), alertPlain("firing", N1))
			seedTicketed(t, c, name, issue)
			start := time.Now()
			seq := publishLink(t, c, "rb16:"+name, linkKey(name), key, 0)
			eventually(t, 30*time.Second, "the run's outcome", func() bool {
				return len(lineOf(lb, "closure published", seq))+len(lineOf(lb, "comment added", seq))+len(lineOf(lb, "message abandoned", seq)) > 0
			})
			polls := yt.RequestsOf(pollPath(issue))
			if len(polls) != 1 {
				t.Fatalf("%d poll requests, want 1", len(polls))
			}
			if polls[0].Method != "GET" || polls[0].Path != "/api/issues/"+issue+"?fields=resolved" {
				t.Fatalf("poll request %s %s, want GET /api/issues/%s?fields=resolved", polls[0].Method, polls[0].Path, issue)
			}
			if polls[0].Header.Get("Authorization") != "Bearer "+ytToken {
				t.Fatalf("poll Authorization %q, want the Bearer token", polls[0].Header.Get("Authorization"))
			}
			comments := len(yt.RequestsOf(commentPath(issue)))
			published := len(lineOf(lb, "closure published", seq))
			switch tc.outcome {
			case "publish":
				if published != 1 || comments != 0 {
					t.Fatalf("published %d, comments %d; want a publish and no comment:\n%s", published, comments, lb)
				}
			case "comment":
				if published != 0 || comments != 1 || len(lineOf(lb, "comment added", seq)) != 1 {
					t.Fatalf("published %d, comments %d; want a comment and no publish:\n%s", published, comments, lb)
				}
			case "fail":
				if published != 0 || comments != 0 || len(lineOf(lb, "message abandoned", seq)) != 1 {
					t.Fatalf("published %d, comments %d; want a failed run with neither:\n%s", published, comments, lb)
				}
				if tc.name == "delayed_12s" {
					ab := lineOf(lb, "message abandoned", seq)[0]
					if !strings.Contains(ab.String("error"), "context deadline exceeded") || time.Since(start) > 11*time.Second {
						t.Fatalf("the delayed poll failed with %q after %s, want the 10 s deadline", ab.String("error"), time.Since(start))
					}
				}
			}
		})
	}
	t.Run("transport_error", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		// The listener stays bound for the sub-test's life, so no other test
		// binary can take the port, and every connection is closed at once, so
		// the poll fails with a transport error.
		accepted := make(chan struct{})
		go func() {
			defer close(accepted)
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				c.Close()
			}
		}()
		defer func() {
			ln.Close()
			<-accepted
		}()
		addr := ln.Addr().String()
		_, err = NewClient("http://"+addr, ytToken).poll(context.Background(), T1)
		if err == nil {
			t.Fatal("poll to a closed port succeeded")
		}
		if strings.Contains(err.Error(), ytToken) {
			t.Fatalf("the error text holds the token: %v", err)
		}
	})
	t.Run("redirect_302", func(t *testing.T) {
		var resolvedHits int
		var mu sync.Mutex
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/resolved" {
				mu.Lock()
				resolvedHits++
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"resolved":1794311449708}`))
				return
			}
			http.Redirect(w, r, "/resolved", http.StatusFound)
		}))
		defer srv.Close()
		_, err := NewClient(srv.URL, ytToken).poll(context.Background(), T1)
		if err == nil {
			t.Fatal("a poll answered 302 with a Location to a resolved answer succeeded")
		}
		mu.Lock()
		defer mu.Unlock()
		if resolvedHits != 0 {
			t.Fatalf("the client followed the redirect %d times", resolvedHits)
		}
	})
	for _, line := range logcheck.Lines(lb.String()) {
		if strings.Contains(line, ytToken) {
			t.Fatalf("the log holds the token: %s", line)
		}
	}
}

// lostBus wraps a bus: the first Publish on aegis.youtrack is forwarded and
// then reported failed (forward true) or refused without forwarding; before
// returning, hook runs (the test's own write, (b3)).
type lostBus struct {
	bus.Bus
	forward bool
	hook    func()
	once    sync.Once
}

func (b *lostBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	var first bool
	if subject == "aegis.youtrack" {
		b.once.Do(func() { first = true })
	}
	if !first {
		return b.Bus.Publish(ctx, subject, msgID, data)
	}
	if b.forward {
		if _, err := b.Bus.Publish(ctx, subject, msgID, data); err != nil {
			return 0, err
		}
	}
	if b.hook != nil {
		b.hook()
	}
	return 0, errors.New("test: publish reported failed")
}

func writeClosed(t *testing.T, c *natsx.Conn) {
	t.Helper()
	v := fmt.Sprintf(`{"state":"closed","ticket":%q,"episode":"7"}`, T1)
	if _, err := c.Data().Put(context.Background(), linkKey(N1), []byte(v)); err != nil {
		t.Errorf("write the closed link: %v", err)
	}
}

// TestPollRedelivery verifies deduplicated synthetic closure after redelivery.
// See openspec/specs/ticketing/spec.md, RV-19 and RV-21.
// See openspec/specs/event-bus/spec.md, IF-7.
func TestPollRedelivery(t *testing.T) {
	setup := func(t *testing.T, b func(*natsx.Conn) bus.Bus) (*natsx.Conn, *testnats.Server, *testyt.Server, *logBuf) {
		c, s, yt, lb := openTicket(t)
		putRecord(t, c, recA, alertPlain("firing", N1))
		seedTicketed(t, c, N1, T1)
		var pb bus.Bus = c.Bus()
		if b != nil {
			pb = b(c)
		}
		consumeTicketWith(t, c, c.Data(), pb, lb, yt.URL(), shortAck, 0)
		return c, s, yt, lb
	}
	run := func(t *testing.T, c *natsx.Conn, id string) uint64 {
		return publishLink(t, c, id, linkKey(N1), "record."+recA, 0)
	}
	t.Run("a_poll_500_then_null", func(t *testing.T) {
		c, _, yt, lb := setup(t, nil)
		yt.Set(pollPath(T1), answerJSON(500, `{}`), answerJSON(200, `{"resolved":null}`))
		yt.Set(commentPath(T1), answerJSON(200, `{}`))
		run(t, c, "rb21a")
		eventually(t, 20*time.Second, "the comment", func() bool { return len(logcheck.Find(lb.String(), "comment added")) == 1 })
		if n := len(yt.RequestsOf(commentPath(T1))); n != 1 {
			t.Fatalf("%d comments, want 1", n)
		}
		if n := len(yt.RequestsOf(pollPath(T1))); n != 2 {
			t.Fatalf("%d poll requests, want 2", n)
		}
	})
	t.Run("b_publish_stored_then_failed", func(t *testing.T) {
		c, s, yt, lb := setup(t, func(c *natsx.Conn) bus.Bus { return &lostBus{Bus: c.Bus(), forward: true} })
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":1794311449708}`))
		seq := run(t, c, "rb21b")
		eventually(t, 20*time.Second, "closure published", func() bool { return len(logcheck.Find(lb.String(), "closure published")) == 1 })
		if n := len(yt.RequestsOf(pollPath(T1))); n != 2 {
			t.Fatalf("%d poll requests, want 2 (the redelivery re-polls)", n)
		}
		if n := youtrackMsgs(t, s); n != 1 {
			t.Fatalf("%d aegis.youtrack messages, want 1 (the re-publish with id ticket:%d dropped as a duplicate)", n, seq)
		}
		if id, want := youtrackMsgID(t, s), "ticket:"+strconv.FormatUint(seq, 10); id != want {
			t.Fatalf("aegis.youtrack message id %q, want %q", id, want)
		}
	})
	t.Run("b2_publish_refused", func(t *testing.T) {
		c, s, yt, lb := setup(t, func(c *natsx.Conn) bus.Bus { return &lostBus{Bus: c.Bus()} })
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":1794311449708}`))
		seq := run(t, c, "rb21b2")
		eventually(t, 20*time.Second, "closure published", func() bool { return len(logcheck.Find(lb.String(), "closure published")) == 1 })
		if n := len(yt.RequestsOf(pollPath(T1))); n != 2 {
			t.Fatalf("%d poll requests, want 2", n)
		}
		if n := youtrackMsgs(t, s); n != 1 {
			t.Fatalf("%d aegis.youtrack messages, want 1", n)
		}
		if id, want := youtrackMsgID(t, s), "ticket:"+strconv.FormatUint(seq, 10); id != want {
			t.Fatalf("aegis.youtrack message id %q, want %q", id, want)
		}
	})
	t.Run("b3_closed_before_redelivery", func(t *testing.T) {
		var conn *natsx.Conn
		c, s, yt, lb := setup(t, func(c *natsx.Conn) bus.Bus {
			conn = c
			return &lostBus{Bus: c.Bus(), forward: true, hook: func() { writeClosed(t, conn) }}
		})
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":1794311449708}`))
		run(t, c, "rb21b3")
		eventually(t, 20*time.Second, "ticket skipped closed", func() bool {
			for _, l := range logcheck.Find(lb.String(), "ticket skipped") {
				if l.String("state") == "closed" {
					return true
				}
			}
			return false
		})
		if n := len(yt.RequestsOf(pollPath(T1))); n != 1 {
			t.Fatalf("%d poll requests, want 1", n)
		}
		if n := youtrackMsgs(t, s); n != 1 {
			t.Fatalf("%d aegis.youtrack messages, want 1", n)
		}
		if n := len(logcheck.Find(lb.String(), "closure published")); n != 0 {
			t.Fatalf("%d closure published lines, want 0", n)
		}
	})
	t.Run("c_poll_500_then_closed", func(t *testing.T) {
		c, _, yt, lb := setup(t, nil)
		yt.Set(pollPath(T1), answerJSON(500, `{}`))
		seq := run(t, c, "rb21c")
		eventually(t, 20*time.Second, "the first failure", func() bool {
			return len(lineOf(lb, "handler failed, message will be redelivered", seq)) == 1
		})
		writeClosed(t, c)
		eventually(t, 20*time.Second, "ticket skipped closed", func() bool {
			for _, l := range logcheck.Find(lb.String(), "ticket skipped") {
				if l.String("state") == "closed" {
					return true
				}
			}
			return false
		})
		if n := len(yt.RequestsOf(pollPath(T1))); n != 1 {
			t.Fatalf("%d poll requests, want 1", n)
		}
	})
	t.Run("d_comment_500_then_200", func(t *testing.T) {
		c, _, yt, lb := setup(t, nil)
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":null}`))
		yt.Set(commentPath(T1), answerJSON(500, `{}`), answerJSON(200, `{}`))
		run(t, c, "rb21d")
		eventually(t, 20*time.Second, "the comment", func() bool { return len(logcheck.Find(lb.String(), "comment added")) == 1 })
		reqs := yt.RequestsOf(commentPath(T1))
		if len(reqs) != 2 || string(reqs[0].Body) != string(reqs[1].Body) {
			t.Fatalf("%d comment requests, want two identical ones", len(reqs))
		}
		if n := len(yt.RequestsOf(pollPath(T1))); n != 2 {
			t.Fatalf("%d poll requests, want 2", n)
		}
	})
	t.Run("e_comment_500_then_resolved", func(t *testing.T) {
		c, s, yt, lb := setup(t, nil)
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":null}`), answerJSON(200, `{"resolved":1794311449708}`))
		yt.Set(commentPath(T1), answerJSON(500, `{}`))
		run(t, c, "rb21e")
		eventually(t, 20*time.Second, "closure published", func() bool { return len(logcheck.Find(lb.String(), "closure published")) == 1 })
		if n := len(yt.RequestsOf(commentPath(T1))); n != 1 {
			t.Fatalf("%d comment requests, want 1", n)
		}
		if n := youtrackMsgs(t, s); n != 1 {
			t.Fatalf("%d aegis.youtrack messages, want 1", n)
		}
	})
}
