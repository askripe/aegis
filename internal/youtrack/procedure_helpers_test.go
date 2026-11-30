package youtrack

import (
	"log/slog"
	"net/http"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
)

// The listener under test is procedures/now/youtrack.yaml behind the core's
// HTTP trigger through runner.HTTPHandler.
const (
	// nowDir is the directory of the active procedures.
	nowDir = "../../procedures/now"
	// procedureName is the name of the listener procedure in nowDir.
	procedureName = "youtrack"
	// Path is the webhook path.
	// See openspec/specs/reverse-channel/spec.md, RV-1.
	Path = "/v1/youtrack"
	// Subject is the closure-event subject.
	Subject = "aegis.youtrack"
	// MaxBody is the four-MiB body read limit.
	// See openspec/specs/reverse-channel/spec.md, RV-2.
	MaxBody = 4 << 20
)

var (
	nowOnce sync.Once
	nowSet  *procedure.Set
	nowErr  error
)

func loadNow(t testing.TB) *procedure.Set {
	t.Helper()
	nowOnce.Do(func() { nowSet, nowErr = procedure.Load(nowDir) })
	if nowErr != nil {
		t.Fatalf("load %s: %v", nowDir, nowErr)
	}
	return nowSet
}

// newHandler returns the listener procedure as an http.Handler on the bus b.
func newHandler(t testing.TB, b bus.Bus, log *slog.Logger) http.Handler {
	t.Helper()
	set := loadNow(t)
	p := set.Procedure(procedureName)
	if p == nil {
		t.Fatalf("no procedure %q in %s", procedureName, nowDir)
	}
	if p.HTTPPath != Path {
		t.Fatalf("procedure %q listens on %q, want %q", procedureName, p.HTTPPath, Path)
	}
	return runner.New(set, runner.Deps{Bus: b, Logger: log}).HTTPHandler(p)
}
