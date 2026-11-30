package runner

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/testyt"
	"github.com/askripe/aegis/internal/ticket"
)

// ytToken is a made-up token, not a secret.
const ytToken = "yt-token-not-secret"

const ytProc = `name: yt
listen:
  subject: aegis.yt
error_prefix: pre
steps:
  - name: t
    do: create_ticket
    project: SRE
    summary: '"sum " + input.data.s'
    description: '"desc " + input.data.s'
    in_progress_resolve: '"ipr: " + cause'
    in_progress: '"ipc: " + cause'
  - do: comment
    issue: 't'
    text: '"hello " + input.data.s'
    in_progress: '"ipm: " + cause'
  - name: p
    do: get_ticket
    issue: 't'
    in_progress: '"ipp: " + cause'
  - do: log
    message: polled
    fields: '{"t": t, "resolved": p.resolved}'
`

// Paths of the YouTrack REST requests made by the ticket adapter.
const (
	pathResolve = "/api/admin/projects/SRE?fields=id"
	pathCreate  = "/api/issues?fields=idReadable"
	pathComment = "/api/issues/SRE-9/comments"
	pathPoll    = "/api/issues/SRE-9?fields=resolved"
)

// TestStepYouTrack verifies create_ticket, comment, and get_ticket through the
// real adapter against internal/testyt.
// See openspec/specs/procedure-runtime/spec.md, PRC-15 and PRC-16.
func TestStepYouTrack(t *testing.T) {
	set := loadFiles(t, map[string]string{"yt.yaml": ytProc})
	newYT := func(t *testing.T) (*testyt.Server, *env) {
		yt := testyt.Start(t)
		yt.Set(pathResolve, testyt.Answer{Body: `{"id":"0-7"}`})
		yt.Set(pathCreate, testyt.Answer{Body: `{"idReadable":"SRE-9"}`})
		yt.Set(pathPoll, testyt.Answer{Body: `{"resolved":null}`})
		e := newEnv(t, set)
		e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus,
			YouTrack: ticket.Export(ticket.NewClient(yt.URL(), ytToken)), Logger: newLogger(e.logs), Outbox: e.outbox})
		return yt, e
	}
	noToken := func(t *testing.T, e *env, err error) {
		t.Helper()
		if strings.Contains(e.logs.String(), ytToken) || (err != nil && strings.Contains(err.Error(), ytToken)) {
			t.Errorf("the token is in a line or an error")
		}
	}

	t.Run("calls, cache, outputs", func(t *testing.T) {
		yt, e := newYT(t)
		m1, err := e.run("yt", `{"s":"one"}`, 1)
		if err != nil {
			t.Fatal(err)
		}
		yt.Set(pathPoll, testyt.Answer{Body: `{"resolved":1700000000000}`})
		m2, err := e.run("yt", `{"s":"two"}`, 2)
		if err != nil {
			t.Fatal(err)
		}
		noToken(t, e, nil)
		// InProgress: resolve, create, comment, poll; then without the resolve.
		if m1.n != 4 || m2.n != 3 {
			t.Errorf("InProgress calls %d, %d, want 4, 3", m1.n, m2.n)
		}
		reqs := yt.Requests()
		paths := []string{}
		for _, r := range reqs {
			paths = append(paths, r.Method+" "+r.Path)
			if r.Header.Get("Authorization") != "Bearer "+ytToken {
				t.Errorf("%s %s: Authorization %q", r.Method, r.Path, r.Header.Get("Authorization"))
			}
		}
		want := []string{"GET " + pathResolve, "POST " + pathCreate, "POST " + pathComment, "GET " + pathPoll,
			"POST " + pathCreate, "POST " + pathComment, "GET " + pathPoll}
		if strings.Join(paths, "|") != strings.Join(want, "|") {
			t.Fatalf("requests %v", paths)
		}
		var body struct {
			Project struct {
				ID string `json:"id"`
			} `json:"project"`
			Summary     string `json:"summary"`
			Description string `json:"description"`
		}
		if err := json.Unmarshal(reqs[1].Body, &body); err != nil || body.Project.ID != "0-7" || body.Summary != "sum one" || body.Description != "desc one" {
			t.Errorf("create body %s %v", reqs[1].Body, err)
		}
		var comment struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(reqs[2].Body, &comment); err != nil || comment.Text != "hello one" {
			t.Errorf("comment body %s", reqs[2].Body)
		}
		lines := e.logs.lines()
		if len(lines) != 2 || !strings.HasSuffix(lines[0], `"seq":1,"t":"SRE-9","resolved":false}`) || !strings.HasSuffix(lines[1], `"seq":2,"t":"SRE-9","resolved":true}`) {
			t.Errorf("lines %v", lines)
		}
	})

	t.Run("in progress texts", func(t *testing.T) {
		for k, text := range []string{"pre: ipr: boom", "pre: ipc: boom", "pre: ipm: boom", "pre: ipp: boom"} {
			yt, e := newYT(t)
			m := &fakeMsg{r: e.r, data: []byte(`{"s":"x"}`), seq: 3, failAt: k + 1, failErr: errBoom}
			err := e.rn.RunBus(context.Background(), e.proc("yt"), m)
			wantErr(t, text, err, text)
			if n := len(yt.Requests()); n != k {
				t.Errorf("%s: %d requests, want %d (the call after the failed InProgress was made)", text, n, k)
			}
		}
		// With the project cached, the first InProgress is the create's.
		yt, e := newYT(t)
		if _, err := e.run("yt", `{"s":"x"}`, 4); err != nil {
			t.Fatal(err)
		}
		m := &fakeMsg{r: e.r, data: []byte(`{"s":"x"}`), seq: 5, failAt: 1, failErr: errBoom}
		wantErr(t, "cached", e.rn.RunBus(context.Background(), e.proc("yt"), m), "pre: ipc: boom")
		if n := len(yt.RequestsOf(pathResolve)); n != 1 {
			t.Errorf("%d resolves", n)
		}
	})

	t.Run("failed calls keep the client's text", func(t *testing.T) {
		for _, c := range []struct{ path, text string }{
			{pathResolve, "ticket: GET /api/admin/projects/SRE?fields=id: HTTP 500"},
			{pathCreate, "ticket: POST /api/issues?fields=idReadable: HTTP 500"},
			{pathComment, "ticket: POST /api/issues/SRE-9/comments: HTTP 500"},
			{pathPoll, "ticket: GET /api/issues/SRE-9?fields=resolved: HTTP 500"},
		} {
			yt, e := newYT(t)
			yt.Set(c.path, testyt.Answer{Status: 500})
			_, err := e.run("yt", `{"s":"x"}`, 6)
			wantErr(t, c.path, err, c.text)
			var re *Error
			if errors.As(err, &re) {
				t.Errorf("%s: the client's error was reworded", c.path)
			}
			noToken(t, e, err)
		}
		// A failed resolve is not cached: the next run resolves again.
		yt, e := newYT(t)
		yt.Set(pathResolve, testyt.Answer{Status: 500}, testyt.Answer{Body: `{"id":"0-7"}`})
		if _, err := e.run("yt", `{"s":"x"}`, 7); err == nil {
			t.Fatal("no error")
		}
		if _, err := e.run("yt", `{"s":"x"}`, 8); err != nil {
			t.Fatal(err)
		}
		if n := len(yt.RequestsOf(pathResolve)); n != 2 {
			t.Errorf("%d resolves", n)
		}
		// Poll answers outside the readable forms.
		for _, c := range []struct{ body, text string }{
			{`{}`, "ticket: GET /api/issues/SRE-9?fields=resolved: poll answer has no resolved field"},
			{`{"resolved":"x"}`, "ticket: GET /api/issues/SRE-9?fields=resolved: poll answer resolved is neither a number nor null"},
			{`{"resolved":5}`, "ticket: GET /api/issues/SRE-9?fields=resolved: poll answer resolved is outside the epoch-ms range"},
		} {
			yt, e := newYT(t)
			yt.Set(pathPoll, testyt.Answer{Body: c.body})
			_, err := e.run("yt", `{"s":"x"}`, 9)
			wantErr(t, c.body, err, c.text)
		}
	})

	// Each of the four calls through the core's client on internal/testyt.
	t.Run("each call bounded by 10 s", func(t *testing.T) {
		for _, c := range []struct{ name, method, path string }{
			{"resolve", "GET", pathResolve},
			{"create", "POST", pathCreate},
			{"comment", "POST", pathComment},
			{"poll", "GET", pathPoll},
		} {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				yt, e := newYT(t)
				yt.Set(c.path, testyt.Answer{Delay: 30 * time.Second})
				start := time.Now()
				_, err := e.run("yt", `{"s":"x"}`, 10)
				d := time.Since(start)
				if err == nil || !strings.HasPrefix(err.Error(), "ticket: "+c.method+" "+c.path+": ") {
					t.Fatalf("error %v", err)
				}
				if d < YouTrackTimeout || d > YouTrackTimeout+10*time.Second /* load-tolerant */ {
					t.Errorf("ended after %s, want %s", d, YouTrackTimeout)
				}
				noToken(t, e, err)
			})
		}
	})
	// The runner's own bound: a YouTrack value that waits until its context
	// ends on one call; the run ends after YouTrackTimeout with the deadline
	// as its cause.
	t.Run("the runner bounds each call", func(t *testing.T) {
		for _, call := range []string{"resolve", "create", "comment", "poll"} {
			t.Run(call, func(t *testing.T) {
				t.Parallel()
				e := newEnv(t, set)
				var budgets []time.Duration
				e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus,
					YouTrack: blockingYT{call: call, budgets: &budgets, mu: &sync.Mutex{}}, Logger: newLogger(e.logs)})
				start := time.Now()
				_, err := e.run("yt", `{"s":"x"}`, 11)
				d := time.Since(start)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("error %v, want the deadline as cause", err)
				}
				if d < YouTrackTimeout || d > YouTrackTimeout+10*time.Second /* load-tolerant */ {
					t.Errorf("ended after %s, want %s", d, YouTrackTimeout)
				}
				wantBudget(t, budgets, YouTrackTimeout) // the call's own bound
			})
		}
	})
	if YouTrackTimeout != 10*time.Second {
		t.Errorf("YouTrackTimeout %s", YouTrackTimeout)
	}
}

// blockingYT answers every YouTrack call at once except call, which waits
// until its context ends and returns the context's error; a context without
// a bound gives up after twice YouTrackTimeout with errUnbounded.
type blockingYT struct {
	call string
	// budgets records the time left on the blocked call's context; mu guards it
	// like the records of fakeStore and fakeBus.
	budgets *[]time.Duration
	mu      *sync.Mutex
}

var errUnbounded = errors.New("the call has no bound")

func (b blockingYT) wait(ctx context.Context, call string) error {
	if call != b.call {
		return nil
	}
	if b.budgets != nil {
		b.mu.Lock()
		*b.budgets = append(*b.budgets, budget(ctx))
		b.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * YouTrackTimeout):
		return errUnbounded
	}
}

func (b blockingYT) Resolve(ctx context.Context, _ string) (string, error) {
	return "0-7", b.wait(ctx, "resolve")
}

func (b blockingYT) Create(ctx context.Context, _, _, _ string) (string, error) {
	return "SRE-9", b.wait(ctx, "create")
}

func (b blockingYT) Comment(ctx context.Context, _, _ string) error {
	return b.wait(ctx, "comment")
}

func (b blockingYT) Poll(ctx context.Context, _ string) (bool, error) {
	return false, b.wait(ctx, "poll")
}
