package ingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/store"
)

func TestMOD_11_OversizedRecord(t *testing.T) {
	t.Run("Body over the effective limit", func(t *testing.T) {
		publisher := newStageBus()
		server, err := ingress.New(publisher, ingress.Options{
			InstanceID: "ingress-limit", MaxPayload: 1 << 20,
			Sources:        map[string]config.SourceConfig{"alertmanager": {AuthKind: "none"}},
			PublishTimeout: time.Second,
		}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		body := []byte(`"` + strings.Repeat("x", (2<<20)-2) + `"`)
		request := httptest.NewRequest(http.MethodPost, ingress.AlertmanagerPath, bytes.NewReader(body))
		response := httptest.NewRecorder()
		server.ServeHTTP(response, request)
		if response.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized ingress answer = %d", response.Code)
		}
		stored, _ := publisher.snapshot()
		if len(stored) != 0 {
			t.Fatal("oversized body produced a hook")
		}
		records := newMemoryStore()
		if records.count() != 0 || len(publisher.alerts()) != 0 {
			t.Fatal("oversized body produced record or event")
		}
	})

	t.Run("Record exceeds maximum payload", func(t *testing.T) {
		var logs bytes.Buffer
		records, publisher := newMemoryStore(), newStageBus()
		stage, err := New(records, newMemoryStore(), publisher, Options{}, slog.New(slog.NewJSONHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		records.create = func(context.Context, string, []byte, int) (uint64, error, bool) {
			return 0, store.ErrTooLarge, true
		}
		message := makeHook(t, 55, "am:too-large", testReceived, []byte(`{"alerts":[{}]}`))
		if err := stage.Handle(context.Background(), message); !errors.Is(err, ErrTerminated) {
			t.Fatalf("oversized terminal delivery = %v, want ErrTerminated (AckTerm)", err)
		}
		if len(publisher.alerts()) != 0 {
			t.Fatal("oversized record published an event")
		}
		dead := publisher.deadLetters()
		if len(dead) != 1 || dead[0].MsgID != "dlq:seq:55" || !bytes.Equal(dead[0].Data, message.data) {
			t.Fatalf("oversized dead letter = %+v", dead)
		}
		if !strings.Contains(logs.String(), `"msg":"record too large"`) {
			t.Fatalf("size log = %s", logs.String())
		}
	})
}

func TestMOD_22_WorkSurvivesClientCancellation(t *testing.T) {
	t.Run("Client disconnects after upload", func(t *testing.T) {
		publisher := newStageBus()
		requestContext, cancelRequest := context.WithCancel(context.Background())
		detached := make(chan error, 1)
		publisher.hook = func(ctx context.Context, _ bus.Publication, attempt int) (bus.PublishResult, error, bool) {
			if attempt == 1 {
				cancelRequest()
				if err := ctx.Err(); err != nil {
					detached <- errors.New("publication inherited client cancellation: " + err.Error())
				} else if _, bounded := ctx.Deadline(); !bounded {
					detached <- errors.New("publication has no independent deadline")
				} else {
					detached <- nil
				}
			}
			return bus.PublishResult{}, nil, false
		}
		server, err := ingress.New(publisher, ingress.Options{
			InstanceID: "ingress-detach", MaxPayload: 1 << 20,
			Sources:        map[string]config.SourceConfig{"alertmanager": {AuthKind: "none"}},
			PublishTimeout: time.Second,
			Now:            func() time.Time { return time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC) },
		}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, ingress.AlertmanagerPath, strings.NewReader(`{"alerts":[{}]}`)).WithContext(requestContext)
		response := httptest.NewRecorder()
		server.ServeHTTP(response, request)
		if response.Code != 200 {
			t.Fatalf("detached publication answer = %d: %s", response.Code, response.Body.String())
		}
		if err := <-detached; err != nil {
			t.Fatal(err)
		}
		stored, _ := publisher.snapshot()
		if len(stored) != 1 {
			t.Fatalf("publications after disconnect = %d", len(stored))
		}
		records := newMemoryStore()
		stage, err := newTestStage(records, publisher)
		if err != nil {
			t.Fatal(err)
		}
		hook := stored[0]
		message := &fakeMessage{subject: hook.Subject, data: hook.Data, sequence: 1, trace: hook.Trace}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("stage after client disconnect: %v", err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("stage records/events after disconnect = %d/%d", records.count(), len(publisher.alerts()))
		}
	})
}
