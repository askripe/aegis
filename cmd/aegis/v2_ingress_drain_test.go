package main

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/logcheck"
)

// slowIngressBus holds every publication for hold before storing it, so a
// hook accepted just before the stop is still publishing when the ingress
// drain ends.
type slowIngressBus struct {
	hold    time.Duration
	started chan struct{}
	once    sync.Once

	mu     sync.Mutex
	stored []bus.Publication
}

func (b *slowIngressBus) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	b.once.Do(func() { close(b.started) })
	timer := time.NewTimer(b.hold)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return bus.PublishResult{}, ctx.Err()
	case <-timer.C:
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stored = append(b.stored, publication)
	return bus.PublishResult{Sequence: uint64(len(b.stored))}, nil
}

func (b *slowIngressBus) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	result, err := b.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: id, Data: data})
	return result.Sequence, err
}

func (b *slowIngressBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error { return nil }

func (b *slowIngressBus) Saturation(context.Context) (bus.Saturation, error) {
	return bus.Saturation{}, nil
}

func (b *slowIngressBus) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.stored)
}

// TestING8RoleProcessWaitsForInFlightPublication checks ING-8 through the
// real roleProcess and ingress.Server (F-976): after the stop the ingress
// keeps serving for ingress.drain and then waits for an in-flight publication
// within its deadline. The hook's publication outlives the 100 ms drain by
// 500 ms; it is answered 200 and stored before Run returns. Before the fix
// the HTTP shutdown got only the drain as its budget and Run returned with
// the publication still in flight.
func TestING8RoleProcessWaitsForInFlightPublication(t *testing.T) {
	const drain = 100 * time.Millisecond
	slow := &slowIngressBus{hold: 600 * time.Millisecond, started: make(chan struct{})}
	server, err := ingress.New(slow, ingress.Options{
		InstanceID: "ingress-a", SubjectPrefix: "aegis.", Drain: drain, PublishTimeout: 2 * time.Second,
		Sources: map[string]config.SourceConfig{"alertmanager": {AuthKind: "none", MaxBody: 1 << 20}},
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	role := newFakeRole("ingress", &eventLog{})
	process := newRoleProcess(roleProcessOptions{
		HookListen: "127.0.0.1:0", Ingress: server, Roles: []roleService{role},
		Drain: drain, HTTPGrace: server.PublishTimeout(), Logger: logger,
	})
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	type runResult struct {
		err    error
		stored int
	}
	result := make(chan runResult, 1)
	go func() {
		err := process.Run(ctx)
		result <- runResult{err: err, stored: slow.count()}
	}()
	address := waitAdminAddress(t, &output, "ingress")

	type hookResult struct {
		status int
		err    error
	}
	answered := make(chan hookResult, 1)
	go func() {
		client := &http.Client{Timeout: 10 * time.Second}
		response, err := client.Post("http://"+address+ingress.AlertmanagerPath, "application/json", strings.NewReader(`{"alerts":[]}`))
		if err != nil {
			answered <- hookResult{err: err}
			return
		}
		_ = response.Body.Close()
		answered <- hookResult{status: response.StatusCode}
	}()
	select {
	case <-slow.started:
	case <-time.After(10 * time.Second):
		t.Fatalf("the hook never reached its publication: %s", output.String())
	}
	cancel(core.Stop{Signal: "SIGTERM"})

	select {
	case hook := <-answered:
		if hook.err != nil || hook.status != http.StatusOK {
			t.Fatalf("hook answer = %d %v, want 200", hook.status, hook.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the hook was not answered")
	}
	select {
	case run := <-result:
		if run.err != nil {
			t.Fatalf("Run = %v, want a clean stop", run.err)
		}
		if run.stored != 1 {
			t.Fatalf("publications stored when Run returned = %d, want 1", run.stored)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the stop")
	}
	if got := logcheck.Find(output.String(), "stopping"); len(got) != 1 {
		t.Fatalf("stopping records = %d: %s", len(got), output.String())
	}
}
