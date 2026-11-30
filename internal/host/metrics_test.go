package host

import (
	"context"
	"sync"
	"testing"
	"time"
)

type rejectionLog struct {
	mu     sync.Mutex
	events []string
}

func (l *rejectionLog) TargetCheckRejected(processType, phase, target string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, processType+" "+phase+" "+target)
}

func (l *rejectionLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func TestOBS11_LoadTimeTargetRejectionsAreCountedOncePerBlock(t *testing.T) {
	fixture := newServiceFixture(t, []Type{testType("enrich"), testType("link")})
	rejections := &rejectionLog{}
	fixture.opts.Metrics = rejections
	fixture.registry.setAdmission("enrich", Admission{UnknownTargets: []string{"grafana.render_panel", "target_disabled:metrics.query", "load_not_ready"}})
	service, err := NewService(fixture.opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"enrich load grafana.render_panel", "enrich load metrics.query"}
	if got := rejections.snapshot(); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("load rejections = %v, want %v", got, want)
	}
	if err := service.Activate(); err != nil {
		t.Fatal(err)
	}
	fixture.registry.changed()
	time.Sleep(50 * time.Millisecond)
	if got := rejections.snapshot(); len(got) != 2 {
		t.Fatalf("an unchanged block was counted again: %v", got)
	}
	fixture.registry.setAdmission("enrich", Admission{UnknownTargets: []string{"grafana.render_panel"}})
	fixture.registry.changed()
	waitCondition(t, time.Second, func() bool { return len(rejections.snapshot()) == 3 }, "a changed block was not counted")
	if got := rejections.snapshot()[2]; got != "enrich load grafana.render_panel" {
		t.Fatalf("changed block rejection = %q", got)
	}
	stopService(t, service)
}

func TestOBS11_HostWithoutMetricsStillBlocks(t *testing.T) {
	fixture := newServiceFixture(t, []Type{testType("enrich")})
	fixture.registry.setAdmission("enrich", Admission{UnknownTargets: []string{"grafana.render_panel"}})
	service, err := NewService(fixture.opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := fixture.driver.consumer("proc-enrich"); ok {
		t.Fatal("blocked enrich is fetching")
	}
	stopService(t, service)
}
