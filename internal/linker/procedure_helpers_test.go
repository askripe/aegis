package linker

import (
	"log/slog"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
)

// Stable names used by the active linking procedure and its tests.
const (
	// ConsumerName is the durable consumer of the linking procedure.
	ConsumerName = "linking"
	// Subject is the subject of the link events the procedure publishes.
	Subject = "aegis.link"
)

// nowDir is the procedures directory of the module; the tests read the active
// files from there, never from a copy.
const nowDir = "../../procedures/now"

var (
	nowOnce sync.Once
	nowSet  *procedure.Set
	nowErr  error
)

// loadNow loads procedures/now with its modules through the loader.
func loadNow(t testing.TB) *procedure.Set {
	t.Helper()
	nowOnce.Do(func() { nowSet, nowErr = procedure.Load(nowDir) })
	if nowErr != nil {
		t.Fatalf("load %s: %v", nowDir, nowErr)
	}
	return nowSet
}

// newHandler builds the bus handler of the linking procedure on the given
// stores, bus and logger through the step runner.
func newHandler(t testing.TB, records, data store.Store, b bus.Bus, lg *slog.Logger) bus.Handler {
	t.Helper()
	set := loadNow(t)
	p := set.Procedure(ConsumerName)
	if p == nil {
		t.Fatalf("procedure %q not in %s", ConsumerName, nowDir)
	}
	return runner.New(set, runner.Deps{Records: records, Data: data, Bus: b, Outbox: runner.NewStoreOutbox(data, b, lg), Logger: lg}).BusHandler(p)
}
