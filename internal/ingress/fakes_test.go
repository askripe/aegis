package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
)

type publishHook func(context.Context, bus.Publication, int) (bus.PublishResult, error, bool)

type fakeBus struct {
	mu             sync.Mutex
	stored         []bus.Publication
	attempts       []bus.Publication
	sequences      map[string]uint64
	hook           publishHook
	saturation     func(context.Context) (bus.Saturation, error)
	consumeSpec    bus.ConsumerSpec
	consumeHandler bus.Handler
}

func newFakeBus() *fakeBus { return &fakeBus{sequences: make(map[string]uint64)} }

func clonePublication(p bus.Publication) bus.Publication {
	p.Data = bytes.Clone(p.Data)
	if p.Headers != nil {
		headers := p.Headers
		p.Headers = make(map[string]string, len(headers))
		for key, value := range headers {
			p.Headers[key] = value
		}
	}
	return p
}

func (b *fakeBus) PublishMessage(ctx context.Context, p bus.Publication) (bus.PublishResult, error) {
	b.mu.Lock()
	p = clonePublication(p)
	b.attempts = append(b.attempts, p)
	attempt := len(b.attempts)
	hook := b.hook
	b.mu.Unlock()
	if hook != nil {
		if result, err, handled := hook(ctx, p, attempt); handled {
			return result, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if sequence, exists := b.sequences[p.MsgID]; exists {
		return bus.PublishResult{Sequence: sequence, Duplicate: true}, nil
	}
	b.stored = append(b.stored, p)
	sequence := uint64(len(b.stored))
	b.sequences[p.MsgID] = sequence
	return bus.PublishResult{Sequence: sequence}, nil
}

func (b *fakeBus) Publish(ctx context.Context, subject, id string, data []byte) (uint64, error) {
	result, err := b.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: id, Data: data})
	return result.Sequence, err
}

func (b *fakeBus) Consume(_ context.Context, spec bus.ConsumerSpec, handler bus.Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consumeSpec = spec
	b.consumeHandler = handler
	return nil
}

func (b *fakeBus) Saturation(ctx context.Context) (bus.Saturation, error) {
	b.mu.Lock()
	hook := b.saturation
	b.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return bus.Saturation{}, nil
}

func (b *fakeBus) persist(p bus.Publication) bus.PublishResult {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sequence, exists := b.sequences[p.MsgID]; exists {
		return bus.PublishResult{Sequence: sequence, Duplicate: true}
	}
	b.stored = append(b.stored, clonePublication(p))
	sequence := uint64(len(b.stored))
	b.sequences[p.MsgID] = sequence
	return bus.PublishResult{Sequence: sequence}
}

func (b *fakeBus) expireDeduplication() {
	b.mu.Lock()
	b.sequences = make(map[string]uint64)
	b.mu.Unlock()
}

func (b *fakeBus) snapshot() ([]bus.Publication, []bus.Publication) {
	b.mu.Lock()
	defer b.mu.Unlock()
	stored := make([]bus.Publication, len(b.stored))
	attempts := make([]bus.Publication, len(b.attempts))
	for i := range b.stored {
		stored[i] = clonePublication(b.stored[i])
	}
	for i := range b.attempts {
		attempts[i] = clonePublication(b.attempts[i])
	}
	return stored, attempts
}

func noneSources() map[string]config.SourceConfig {
	return map[string]config.SourceConfig{
		"alertmanager": {AuthKind: "none"},
		"youtrack":     {AuthKind: "none"},
	}
}

func testOptions(sources map[string]config.SourceConfig) Options {
	return Options{
		InstanceID: "aegis-ingress-7f9c-x2", Sources: sources, MaxPayload: 8 << 20,
		PublishTimeout: time.Second, ReadyTimeout: 20 * time.Millisecond, Drain: time.Millisecond,
		Now: func() time.Time { return time.Date(2026, 11, 24, 10, 0, 0, 123456789, time.FixedZone("offset", 3600)) },
	}
}

func newTestServer(t *testing.T, b *fakeBus, sources map[string]config.SourceConfig) *Server {
	t.Helper()
	s, err := New(b, testOptions(sources), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func performRequest(s http.Handler, method, path string, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, bytes.NewReader(body))
	for key, value := range headers {
		r.Header.Set(key, value)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func decodeStoredHook(t *testing.T, p bus.Publication) HookEnvelope {
	t.Helper()
	var envelope HookEnvelope
	if err := json.Unmarshal(p.Data, &envelope); err != nil {
		t.Fatalf("decode hook: %v", err)
	}
	return envelope
}

func exactKeys(t *testing.T, data []byte, want ...string) map[string]any {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal(data, &object); err != nil {
		t.Fatalf("decode object: %v", err)
	}
	if len(object) != len(want) {
		t.Fatalf("keys = %v, want exactly %v", object, want)
	}
	for _, key := range want {
		if _, ok := object[key]; !ok {
			t.Errorf("missing key %q in %v", key, object)
		}
	}
	return object
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

func requestWithReader(s http.Handler, path string, reader io.Reader) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, reader)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

var errReadFailed = errors.New("read failed")
