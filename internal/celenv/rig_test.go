package celenv_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
)

// memStore is a store.Store in memory.
type memStore struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (s *memStore) Create(_ context.Context, k string, v []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[k]; ok {
		return 0, store.ErrExists
	}
	s.m[k] = v
	return 1, nil
}

func (s *memStore) Get(_ context.Context, k string) (store.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[k]
	if !ok {
		return store.Entry{}, store.ErrNotFound
	}
	return store.Entry{Key: k, Value: v}, nil
}

func (s *memStore) Put(_ context.Context, k string, v []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = v
	return 1, nil
}

func (s *memStore) Update(ctx context.Context, k string, v []byte, revision uint64) (uint64, error) {
	return s.Put(ctx, k, v)
}

func (s *memStore) Delete(_ context.Context, k string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, k)
	return nil
}

func (s *memStore) value(k string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.m[k])
}

// memBus records the published events.
type memBus struct {
	mu   sync.Mutex
	data []string
}

func (b *memBus) Publish(_ context.Context, _, _ string, data []byte) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data = append(b.data, string(data))
	return uint64(len(b.data)), nil
}

func (b *memBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	return errors.New("memBus: no consume")
}

// msg is a bus.Message.
type msg struct {
	data []byte
	seq  uint64
}

func (m *msg) Subject() string                  { return "" }
func (m *msg) Data() []byte                     { return m.data }
func (m *msg) Seq() uint64                      { return m.seq }
func (m *msg) NumDelivered() uint64             { return 1 }
func (m *msg) InProgress(context.Context) error { return nil }

// rig is a runner over memory fakes; it implements celenv.TestRig.
type rig struct {
	set  *procedure.Set
	data *memStore
	bus  *memBus
	logs *bytes.Buffer
	rn   *runner.Runner
}

func init() {
	celenv.NewTestRig = newRig
	celenv.LoadProcedures = func(dir string) error {
		_, err := procedure.Load(dir)
		return err
	}
	celenv.NowLinkingValues = func(dir string) ([]*celenv.Program, error) {
		set, err := procedure.Load(dir)
		if err != nil {
			return nil, err
		}
		var out []*celenv.Program
		for _, s := range set.Procedure("linking").Steps {
			if s.Do == procedure.DoIf {
				out = append(out, s.Then[0].Value)
			}
		}
		return out, nil
	}
}

func newRig(t *testing.T, dir string) celenv.TestRig {
	t.Helper()
	set, err := procedure.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{set: set, data: &memStore{m: map[string][]byte{}}, bus: &memBus{}, logs: &bytes.Buffer{}}
	lg := slog.New(slog.NewJSONHandler(r.logs, &slog.HandlerOptions{ReplaceAttr: func(g []string, a slog.Attr) slog.Attr {
		if len(g) == 0 && a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}}))
	r.rn = runner.New(set, runner.Deps{Records: &memStore{m: map[string][]byte{}}, Data: r.data, Bus: r.bus, Outbox: runner.NewStoreOutbox(r.data, r.bus, lg), Logger: lg})
	return r
}

func (r *rig) Run(name, payload string, seq uint64) error {
	return r.rn.RunBus(context.Background(), r.set.Procedure(name), &msg{data: []byte(payload), seq: seq})
}

func (r *rig) Value(k string) string { return r.data.value(k) }

func (r *rig) Events() []string {
	r.bus.mu.Lock()
	defer r.bus.mu.Unlock()
	return append([]string(nil), r.bus.data...)
}

func (r *rig) Logs() string { return r.logs.String() }

func (r *rig) ResetLogs() { r.logs.Reset() }

func (r *rig) HTTPHandler(name string) http.Handler { return r.rn.HTTPHandler(r.set.Procedure(name)) }
