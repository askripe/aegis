package core

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type publicationRecorder struct {
	ch chan bus.Publication
}

func (p publicationRecorder) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	publication.Data = append([]byte(nil), publication.Data...)
	select {
	case p.ch <- publication:
		return bus.PublishResult{Sequence: 1}, nil
	case <-ctx.Done():
		return bus.PublishResult{}, context.Cause(ctx)
	}
}

// putResultLost commits the link overwrite and then reports its result lost.
type putResultLost struct {
	store.Store
	key string
}

func (s putResultLost) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	revision, err := s.Store.Put(ctx, key, value)
	if err == nil && key == s.key {
		return revision, errors.New("test: link overwrite result lost")
	}
	return revision, err
}

type tracedMemMessage struct {
	memMessage
	trace bus.TraceContext
}

func (m tracedMemMessage) TraceContext() bus.TraceContext { return m.trace }

func TestLegacyOutboxRelayRecoversLostLinkResult(t *testing.T) {
	server := testnats.Start(t)
	logs := &logBuf{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	conn, err := natsx.Open(context.Background(), natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	outboxStore, err := conn.Store(store.KindOutbox)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	const (
		link       = "link.H"
		outboxKey  = "ticket_closed.T1.7"
		messageID  = "ticket-closed:T1:7"
		traceparen = "00-abcdef0123456789abcdef0123456789-fedcba0987654321-01"
	)
	if _, err := conn.Data().Create(context.Background(), "ticket.T1", []byte(`{"link":"link.H"}`)); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	if _, err := conn.Data().Create(context.Background(), link, []byte(`{"state":"open","ticket":"T1","episode":"7"}`)); err != nil {
		conn.Close()
		t.Fatal(err)
	}

	publications := publicationRecorder{ch: make(chan bus.Publication, 2)}
	ctx, cancel := context.WithCancel(context.Background())
	relay, err := startLegacyOutboxRelay(ctx, legacyOutboxRelayConfig{
		Outbox: outboxStore, Data: conn.Data(), Publisher: publications,
		ServerNow: conn.ServerTime, Logger: logger, Interval: 20 * time.Millisecond,
	})
	if err != nil {
		cancel()
		conn.Close()
		t.Fatal(err)
	}
	defer func() {
		cancel()
		<-relay.done
		conn.Close()
		checkLog(t, logs)
	}()

	set := loadNow(t)
	handler := runner.New(set, runner.Deps{
		Records: conn.Records(), Data: putResultLost{Store: conn.Data(), key: link}, Bus: conn.Bus(),
		Outbox: runner.NewStoreOutbox(outboxStore, conn.Bus(), logger), Logger: logger,
	}).BusHandler(set.Procedure(closureName))
	message := tracedMemMessage{
		memMessage: memMessage{data: []byte(`{"issue":"T1","resolved":true}`), seq: 42},
		trace: bus.TraceContext{
			Traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
			Tracestate:  "message=parent",
		},
	}
	handlerCtx := bus.ContextWithTrace(context.Background(), bus.TraceContext{Traceparent: traceparen, Tracestate: "handling=span"})
	if err := handler(handlerCtx, message); err == nil {
		t.Fatal("closure returned success after the lost overwrite result")
	}

	var published bus.Publication
	select {
	case published = <-publications.ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("staged close entry was not recovered; logs=%s", logs.String())
	}
	if published.Subject != "aegis.ticket.closed" || published.MsgID != messageID {
		t.Fatalf("publication identity = %s %s", published.Subject, published.MsgID)
	}
	if published.Trace.Traceparent != traceparen || published.Trace.Tracestate != "handling=span" {
		t.Fatalf("publication trace = %+v", published.Trace)
	}
	var data map[string]any
	if err := json.Unmarshal(published.Data, &data); err != nil {
		t.Fatal(err)
	}
	createdAt, hasCreatedAt := data["created_at"].(string)
	if len(data) != 5 || data["schema_version"] != float64(1) || data["ticket"] != "T1" ||
		data["link"] != link || data["episode"] != "7" || !hasCreatedAt || createdAt == "" {
		t.Fatalf("closed event = %s", published.Data)
	}
	eventually(t, 5*time.Second, "published outbox entry deletion", func() bool {
		_, err := outboxStore.Get(context.Background(), outboxKey)
		return errors.Is(err, store.ErrNotFound)
	})
	if len(publications.ch) != 0 {
		t.Fatal("the recovered entry was published more than once")
	}
	closed, err := conn.Data().Get(context.Background(), link)
	if err != nil || string(closed.Value) != `{"state":"closed","ticket":"T1","episode":"7"}` {
		t.Fatalf("closed link = %s, %v", closed.Value, err)
	}

	// A ready update is not raced with the ordered post-commit flush. The
	// periodic relay still recovers it when that flush could not finish.
	readyOutbox := runner.NewStoreOutbox(outboxStore, conn.Bus(), logger)
	readyEntry := runner.OutboxEntry{
		Subject: "aegis.ticket.closed", MsgID: "ticket-closed:T1:8",
		Data:      json.RawMessage(`{"schema_version":1,"ticket":"T1","link":"link.H","episode":"8","created_at":"2026-11-22T10:00:00.000Z"}`),
		CreatedAt: "2026-11-22T10:00:00.000Z", State: runner.OutboxStaged,
		Traceparent: traceparen, Tracestate: "handling=span",
	}
	const readyKey = "ticket_closed.T1.8"
	if err := readyOutbox.Stage(context.Background(), readyKey, readyEntry); err != nil {
		t.Fatal(err)
	}
	if err := readyOutbox.MarkReady(context.Background(), readyKey); err != nil {
		t.Fatal(err)
	}
	select {
	case published = <-publications.ch:
	case <-time.After(5 * time.Second):
		t.Fatal("ready entry was not recovered by the periodic relay")
	}
	if published.MsgID != "ticket-closed:T1:8" || published.Trace.Traceparent != traceparen {
		t.Fatalf("ready publication = %+v", published)
	}
	eventually(t, 5*time.Second, "ready outbox entry deletion", func() bool {
		_, err := outboxStore.Get(context.Background(), readyKey)
		return errors.Is(err, store.ErrNotFound)
	})
}
