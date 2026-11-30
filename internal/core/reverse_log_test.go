package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/amhandler"
	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
	"github.com/askripe/aegis/internal/ticket"
)

// memStore is an in-memory store.Store for the log-line test.
type memStore struct {
	mu   sync.Mutex
	keys map[string][]byte
	revs map[string]uint64
	rev  uint64
}

func newMemStore() *memStore {
	return &memStore{keys: map[string][]byte{}, revs: map[string]uint64{}}
}

func (s *memStore) Create(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[key]; ok {
		return 0, store.ErrExists
	}
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
	return s.rev, nil
}

func (s *memStore) Get(_ context.Context, key string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.keys[key]
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: key, Value: bytes.Clone(v), Revision: s.revs[key]}, nil
}

func (s *memStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
	return s.rev, nil
}

func (s *memStore) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.revs[key]
	if !ok {
		return 0, store.ErrNotFound
	}
	if current != revision {
		return 0, store.ErrRevision
	}
	s.rev++
	s.keys[key] = bytes.Clone(value)
	s.revs[key] = s.rev
	return s.rev, nil
}

func (s *memStore) Delete(_ context.Context, key string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.revs[key]
	if !ok {
		return store.ErrNotFound
	}
	if current != revision {
		return store.ErrRevision
	}
	delete(s.keys, key)
	delete(s.revs, key)
	return nil
}

// memBus is a test bus whose Publish succeeds unless err is set.
type memBus struct {
	mu  sync.Mutex
	seq uint64
	err error
}

func (b *memBus) Publish(context.Context, string, string, []byte) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return 0, b.err
	}
	b.seq++
	return b.seq, nil
}

func (b *memBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return errors.New("mem bus: consume")
}

// memMessage is one delivered test message.
type memMessage struct {
	data []byte
	seq  uint64
}

func (m memMessage) Subject() string                  { return "aegis.youtrack" }
func (m memMessage) Data() []byte                     { return m.data }
func (m memMessage) Seq() uint64                      { return m.seq }
func (m memMessage) NumDelivered() uint64             { return 1 }
func (m memMessage) InProgress(context.Context) error { return nil }

// TestReverseChannelLogLines verifies reverse-channel outcomes and secret-safe fields.
// See openspec/specs/reverse-channel/spec.md, RV-9 and RV-28.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func TestReverseChannelLogLines(t *testing.T) {
	const marker = "rb22-marker-31f7"
	const token = "test-youtrack-token-rb22-not-secret"
	lb := &logBuf{}
	lg := slog.New(slog.NewJSONHandler(lb, nil))

	// The listener behind the core's HTTP handler.
	b := &memBus{}
	set := loadNow(t)
	rn := runner.New(set, runner.Deps{Records: newMemStore(), Data: newMemStore(), Bus: b, Outbox: runner.NewStoreOutbox(newMemStore(), b, lg), Logger: lg})
	srv := httptest.NewServer(&dispatch{routes: routes(set, rn), other: amhandler.New(newMemStore(), b, lg)})
	defer srv.Close()
	send := func(method, path, body string) int {
		req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Marker", marker)
		req.SetBasicAuth("youtrack", marker)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if st := send("POST", youtrackPath, `{"issue":"T1","resolved":true,"note":"`+marker+`"}`); st != 200 {
		t.Fatalf("success: %d", st)
	}
	if n := len(logcheck.Lines(lb.String())); n != 1 {
		t.Fatalf("a /v1/youtrack success wrote %d lines, want exactly 1:\n%s", n, lb)
	}
	refusals := []struct {
		method, path, body string
		status             int
	}{
		{"POST", youtrackPath, "not json " + marker, 400},
		{"POST", youtrackPath + "/", `{}`, 404},
		{"GET", youtrackPath, "", 405},
		{"POST", youtrackPath, strings.Repeat("a", maxBody+1), 413},
	}
	for _, r := range refusals {
		if st := send(r.method, r.path, r.body); st != r.status {
			t.Fatalf("%s %s: %d, want %d", r.method, r.path, st, r.status)
		}
	}
	b.err = errors.New("test: publish failed")
	if st := send("POST", youtrackPath, `{"issue":"T1"}`); st != 500 {
		t.Fatalf("publish failure: %d, want 500", st)
	}
	var statuses []string
	for _, l := range logcheck.Find(lb.String(), "webhook refused") {
		if _, ok := l.Fields["record"]; ok {
			t.Fatalf("webhook refused line with a record key: %v", l.Fields)
		}
		statuses = append(statuses, l.String("status"))
	}
	sort.Strings(statuses)
	if fmt.Sprint(statuses) != "[400 404 405 413 500]" {
		t.Fatalf("webhook refused statuses %v, want 400 404 405 413 500", statuses)
	}

	// The closure handler: every skipped state and the successful write state.
	data := newMemStore()
	link := "link.rb22"
	ctx := context.Background()
	_, _ = data.Put(ctx, "ticket.T1", []byte(`{"link":"`+link+`"}`))
	_, _ = data.Put(ctx, "ticket.T3", []byte(`{"link":"link.absent"}`))
	h := runner.New(set, runner.Deps{Records: newMemStore(), Data: data, Bus: &memBus{}, Outbox: runner.NewStoreOutbox(data, &memBus{}, lg), Logger: lg}).
		BusHandler(set.Procedure(closureName))
	run := func(payload, linkValue string) {
		t.Helper()
		if linkValue != "" {
			_, _ = data.Put(ctx, link, []byte(linkValue))
		}
		if err := h(ctx, memMessage{data: []byte(payload), seq: 9}); err != nil {
			t.Fatalf("closure %s: %v", payload, err)
		}
	}
	ev := `{"issue":"T1","resolved":true,"note":"` + marker + `"}`
	run(`{"issue":"T1","resolved":false}`, "")
	run(`{"issue":"T2","resolved":true}`, "")
	run(`{"issue":"T3","resolved":true}`, "")
	run(ev, `{"state":"closed","ticket":"T1","episode":"7"}`)
	run(ev, `{"state":"pending","episode":"7"}`)
	run(ev, `{"state":"open","episode":"7"}`)
	run(ev, `{"state":"open","ticket":"T9","episode":"7"}`)
	run(ev, `{"state":"open","ticket":"T1","episode":"7"}`)
	var states []string
	for _, l := range logcheck.Find(lb.String(), "closure skipped") {
		states = append(states, l.String("state"))
	}
	if fmt.Sprint(states) != "[not resolved no index no link closed pending no ticket other ticket]" {
		t.Fatalf("closure skipped states %q", states)
	}

	// The ticket handler's resolved branch writes closure published.
	yt := testyt.Start(t)
	yt.Set("/api/issues/T1?fields=resolved", testyt.Answer{Status: 200, Body: `{"resolved":1794311449708}`})
	records := newMemStore()
	_, _ = records.Put(ctx, "record.r1", []byte(`{"id":"r1","body":{"alerts":[{"status":"firing","startsAt":"x","labels":{"alertname":"A","note":"`+marker+`"}}]}}`))
	_, _ = data.Put(ctx, "link.t", []byte(`{"state":"open","ticket":"T1","episode":"7"}`))
	th := runner.New(set, runner.Deps{Records: records, Data: data, Bus: &memBus{},
		YouTrack: ticket.Export(ticket.NewClient(yt.URL(), token)), Outbox: runner.NewStoreOutbox(data, &memBus{}, lg), Logger: lg}).BusHandler(set.Procedure(ticketName))
	if err := th(ctx, memMessage{data: []byte(`{"link":"link.t","record":"record.r1","alert":0}`), seq: 11}); err != nil {
		t.Fatalf("ticket handler: %v", err)
	}

	wantKeys := map[string]string{
		"youtrack webhook published": "[event status]",
		"link closed":                "[consumer episode issue link seq ticket]",
		"closure published":          "[consumer episode link seq ticket]",
	}
	for msg, keys := range wantKeys {
		ls := logcheck.Find(lb.String(), msg)
		if len(ls) != 1 || ls[0].Level != "INFO" || fmt.Sprint(ls[0].Keys()) != keys {
			t.Fatalf("%s lines %v, want one INFO line with keys %s", msg, ls, keys)
		}
	}
	for _, l := range logcheck.Find(lb.String(), "closure skipped") {
		if l.Level != "INFO" || fmt.Sprint(l.Keys()) != "[consumer seq state]" {
			t.Fatalf("closure skipped line %v", l.Fields)
		}
	}
	for _, err := range logcheck.CheckAll(lb.String()) {
		t.Errorf("line not in the IF-20 table: %v", err)
	}
	for _, secret := range []string{marker, token, testnats.Password} {
		if strings.Contains(lb.String(), secret) {
			t.Fatalf("a line holds %q:\n%s", secret, lb)
		}
	}
}
