package host

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

type contendedStore struct {
	store.Store
	other store.Store
	once  sync.Once
	calls int
}

func (s *contendedStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.calls++
	var err error
	s.once.Do(func() {
		_, err = s.other.Update(ctx, key, []byte(`{"failures":4,"halted":true}`), revision)
	})
	if err != nil {
		return 0, err
	}
	return s.Store.Update(ctx, key, value, revision)
}

func TestEFR29ResumeReconciles(t *testing.T) {
	server := testnats.Start(t)
	conn := openIntegrationHost(t, server.URL(), 1)
	other := openIntegrationHost(t, server.URL(), 1)
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	otherCatalog, err := other.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Create(context.Background(), "halt.closure", []byte(`{"failures":3,"halted":true,"last_op":"grp:test"}`)); err != nil {
		t.Fatal(err)
	}
	contended := &contendedStore{Store: catalog, other: otherCatalog}
	result, err := ResumeModule(context.Background(), contended, conn.BusV2(), "closure", "01JTESTRESUME00000000000000", effectrt.ForceValues{})
	if err != nil {
		t.Fatal(err)
	}
	if contended.calls < 2 {
		t.Fatalf("resume CAS attempts = %d, want conflict plus retry", contended.calls)
	}
	if result.RequestID != "01JTESTRESUME00000000000000" || result.MessageID != "rcnreq:op:01JTESTRESUME00000000000000" {
		t.Fatalf("resume result = %+v", result)
	}
	entry, err := catalog.Get(context.Background(), "halt.closure")
	if err != nil {
		t.Fatal(err)
	}
	var halt map[string]any
	if err := json.Unmarshal(entry.Value, &halt); err != nil {
		t.Fatal(err)
	}
	if halt["failures"] != float64(0) || halt["halted"] != false || halt["last_op"] != "resume:01JTESTRESUME00000000000000" {
		t.Fatalf("halt record = %#v", halt)
	}
	var stream testnats.StreamInfo
	if err := server.JS("STREAM.INFO.AEGIS", nil, &stream); err != nil {
		t.Fatal(err)
	}
	var response struct {
		Message struct {
			Subject string `json:"subject"`
			Data    string `json:"data"`
			Headers string `json:"hdrs"`
		} `json:"message"`
	}
	if err := server.JS("STREAM.MSG.GET.AEGIS", map[string]any{"seq": stream.State.LastSeq}, &response); err != nil {
		t.Fatal(err)
	}
	if response.Message.Subject != "aegis.reconcile.request" {
		t.Fatalf("reconciliation subject = %q", response.Message.Subject)
	}
	headerBytes, err := base64.StdEncoding.DecodeString(response.Message.Headers)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(headerBytes), "Nats-Msg-Id: rcnreq:op:01JTESTRESUME00000000000000") {
		t.Fatalf("message headers = %q", headerBytes)
	}
	data, err := base64.StdEncoding.DecodeString(response.Message.Data)
	if err != nil {
		t.Fatal(err)
	}
	var request map[string]string
	if err := json.Unmarshal(data, &request); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"scope": "all", "mode": "force", "by": "resume:closure", "request_id": "01JTESTRESUME00000000000000"}
	for key, value := range want {
		if request[key] != value {
			t.Errorf("request[%s] = %q, want %q; request=%v", key, request[key], value, request)
		}
	}
	if len(request) != len(want) {
		t.Fatalf("request has extra fields: %v", request)
	}
}

func TestResumeModuleValidation(t *testing.T) {
	if _, err := ResumeModule(context.Background(), nil, nil, "../closure", "", effectrt.ForceValues{}); err == nil {
		t.Fatal("invalid process type accepted")
	}
}
