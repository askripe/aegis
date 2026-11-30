package ticket

import (
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
)

// Stable values used by the active ticket procedure and its tests.
const (
	// nowDir is the procedures directory of the module (procedures/now).
	nowDir = "../../procedures/now"
	// ConsumerName is the durable consumer name of the ticket procedure.
	ConsumerName = "ticket"
	// indexPrefix is the key prefix of the ticket index.
	indexPrefix = "ticket."
	// project is the YouTrack project short name.
	project = "SRE"
)

var (
	nowOnce sync.Once
	nowSet  *procedure.Set
	nowErr  error
)

// loadNow loads procedures/now through the loader once per test binary.
func loadNow(t testing.TB) *procedure.Set {
	t.Helper()
	nowOnce.Do(func() { nowSet, nowErr = procedure.Load(nowDir) })
	if nowErr != nil {
		t.Fatalf("load %s: %v", nowDir, nowErr)
	}
	return nowSet
}

// newHandler builds the bus handler of procedures/now/ticket.yaml through the
// loader and the runner; c reaches the runner through the test-side adapter
// ticket.Export.
func newHandler(t testing.TB, records, data store.Store, b bus.Bus, c client, lg *slog.Logger) bus.Handler {
	t.Helper()
	set := loadNow(t)
	p := set.Procedure(ConsumerName)
	if p == nil {
		t.Fatalf("no procedure %q in %s", ConsumerName, nowDir)
	}
	return runner.New(set, runner.Deps{Records: records, Data: data, Bus: b, YouTrack: Export(c), Outbox: runner.NewStoreOutbox(data, b, lg), Logger: lg}).BusHandler(p)
}

// expSummary is "test AEGIS-" + the episode padded with
// zeros to eight digits (longer ones in full) + " " + alertname.
// See openspec/specs/ticketing/spec.md, YT-7.
func expSummary(episode, alertname string) string {
	if n := 8 - len(episode); n > 0 {
		episode = strings.Repeat("0", n) + episode
	}
	return "test AEGIS-" + episode + " " + alertname
}

// expDescription is the expected issue description.
func expDescription(externalURL, status, alertname, startsAt string) string {
	return externalURL + "\n\n" + status + "  " + alertname + "  since " + startsAt
}

// expComment is the expected existing-ticket comment.
func expComment(status, alertname, startsAt string) string {
	return "Alertmanager: " + status + "  " + alertname + "  since " + startsAt
}
