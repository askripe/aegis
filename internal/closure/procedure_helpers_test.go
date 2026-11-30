package closure

import (
	"log/slog"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
)

// The handler under test is procedures/now/closure.yaml with links.yaml, run
// by the runner; no copy of the file or handler code is used.
const (
	// nowDir is the directory of the active procedures.
	nowDir = "../../procedures/now"
	// procedureName is the name of the closure procedure in nowDir.
	procedureName = "closure"
	// ConsumerName is the durable consumer name the procedure gets.
	ConsumerName = "closure"
)

var (
	nowOnce sync.Once
	nowSet  *procedure.Set
	nowErr  error
)

// loadNow loads the active procedures once per test binary.
func loadNow(t testing.TB) *procedure.Set {
	t.Helper()
	nowOnce.Do(func() { nowSet, nowErr = procedure.Load(nowDir) })
	if nowErr != nil {
		t.Fatalf("load %s: %v", nowDir, nowErr)
	}
	return nowSet
}

// newHandler returns the closure procedure as a bus.Handler on the data
// store data, with the real store-backed outbox publishing through eventBus.
func newHandler(t testing.TB, data store.Store, eventBus bus.Bus, log *slog.Logger) bus.Handler {
	t.Helper()
	set := loadNow(t)
	p := set.Procedure(procedureName)
	if p == nil {
		t.Fatalf("no procedure %q in %s", procedureName, nowDir)
	}
	return runner.New(set, runner.Deps{Data: data, Bus: eventBus, Outbox: runner.NewStoreOutbox(data, eventBus, log), Logger: log}).BusHandler(p)
}
