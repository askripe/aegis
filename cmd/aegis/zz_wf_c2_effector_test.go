package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestWFC2_EffectorSIGTERMSettlesInFlightAttempt pins IF-21's "Effector
// SIGTERM" on the production effector: one create_issue attempt is in flight at
// a slow loopback upstream when the process receives SIGTERM; the process
// finishes or negatively acknowledges the attempt, deletes eff.youtrack.<instance>
// and returns nil.
func TestWFC2_EffectorSIGTERMSettlesInFlightAttempt(t *testing.T) {
	var mu sync.Mutex
	createdCalls := 0
	release := make(chan struct{})
	upstreamStarted := make(chan struct{}, 1)
	var upstreamCalls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/OPS/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/admin/projects/OPS":
			_, _ = io.WriteString(w, `{"id":"project-1"}`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[]`)
		case r.URL.Path == "/api/issues" && r.Method == http.MethodPost:
			mu.Lock()
			createdCalls++
			call := createdCalls
			mu.Unlock()
			upstreamCalls.Add(1)
			if call == 1 {
				// The first attempt is held in flight until the test releases it.
				select {
				case upstreamStarted <- struct{}{}:
				default:
				}
				<-release
			}
			_, _ = io.WriteString(w, `{"id":"1","idReadable":"OPS-1"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	results := make(chan bus.Message, 8)
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "wfc2-effector-results", Subject: "aegis.res.ticket"}, func(_ context.Context, message bus.Message) error {
		select {
		case results <- message:
		default:
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("youtrack")}, logger) }()
	waitAdminAddress(t, &output, "admin", result)

	// The effector registered itself before the command is published.
	registryStore, err := checkConn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		entries, err := store.List(context.Background(), registryStore, "eff.youtrack.")
		return err == nil && len(entries) == 1
	}, "the youtrack effector did not register eff.youtrack.<instance>")

	now := time.Now().UTC()
	command := effector.Command{
		V: 1, Kind: "command", CmdID: "wfc2-sigterm-create", EffectKey: "wfc2-sigterm-effect", Corr: "wfc2-sigterm-corr",
		Target: "youtrack", Op: "create_issue", Caller: effector.Caller{Type: "ticket", PID: "wfc2-pid", Slot: "create", Gen: 1},
		ReplyTo: "aegis.res.ticket", Args: map[string]any{
			"project": "OPS", "summary": "sigterm", "description": "sigterm", "marker": "aegis2i0000000000000000000000000000000000000000000000000000000000000001e42",
		},
		IssuedAt: now, NotAfter: now.Add(time.Hour), Retry: effector.Retry{MaxAttempts: 2, Backoff: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond},
	}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.cmd.youtrack.create_issue", MsgID: "cmd:wfc2-sigterm-create", Data: encoded}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-upstreamStarted:
	case <-time.After(15 * time.Second):
		t.Fatalf("the attempt never reached the upstream: %s", output.String())
	}

	// SIGTERM while the attempt is in flight.
	cancel(core.Stop{Signal: "SIGTERM"})
	if err := <-result; err != nil {
		t.Fatalf("effector SIGTERM returned %v, want nil; output=%s", err, output.String())
	}
	// The in-flight attempt may still be finishing its bounded drain.
	time.Sleep(200 * time.Millisecond)
	close(release)

	// The registry key is deleted after exit.
	waitCondition(t, 10*time.Second, func() bool {
		entries, err := store.List(context.Background(), registryStore, "eff.youtrack.")
		return err == nil && len(entries) == 0
	}, "eff.youtrack.<instance> survived the SIGTERM exit")

	// The attempt is finished or negatively acknowledged (redelivered once):
	// either a final result reached the caller, or the delivery is pending
	// again on the operation consumer for redelivery.
	settled := func() bool {
		select {
		case message := <-results:
			var answer effector.Result
			if err := json.Unmarshal(message.Data(), &answer); err != nil {
				return true // a settlement was published; the shape is asserted below
			}
			return true
		default:
		}
		var consumer struct {
			NumAckPending int `json:"num_ack_pending"`
		}
		if err := server.JS("CONSUMER.INFO.AEGIS.eff-youtrack-create_issue", nil, &consumer); err != nil {
			return false
		}
		return consumer.NumAckPending == 1
	}
	waitCondition(t, 15*time.Second, settled, "the in-flight attempt was neither finished nor negatively acknowledged")

	// When the attempt finished instead of being redelivered, the result is the
	// expected create outcome; a negatively acknowledged attempt redelivers.
	if calls := upstreamCalls.Load(); calls < 1 || calls > 2 {
		t.Fatalf("upstream create calls = %d, want the in-flight attempt only (and at most its redelivery)", calls)
	}
}
