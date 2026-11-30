package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

const settlingRecord = "roles settling after the drain"

// requireSettlingRecord asserts that the process log holds exactly want INFO
// records «roles settling after the drain» with no attributes, each written
// after the «stopping» record (F-1134, P-157, owner answer E-73 to blocker
// F-1133, D-229).
func requireSettlingRecord(t *testing.T, sink *lockedBuffer, want int) {
	t.Helper()
	count, stopping := 0, false
	for _, line := range strings.Split(strings.TrimSpace(sink.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not one JSON object: %q (%v)", line, err)
		}
		switch record["msg"] {
		case "stopping":
			stopping = true
		case settlingRecord:
			count++
			if !stopping {
				t.Fatalf("%q was written before «stopping»:\n%s", settlingRecord, sink.String())
			}
			if record["level"] != "INFO" || len(record) != 3 {
				t.Fatalf("%q record = %v, want level INFO and no attributes besides time, level and msg", settlingRecord, record)
			}
		}
	}
	if count != want {
		t.Fatalf("%q records = %d, want %d; log:\n%s", settlingRecord, count, want, sink.String())
	}
}

// TestF1134NoSettlingRecordWhenRolesReturnWithinTheDrain is the negative side
// of F-1134 (P-157, owner answer E-73 to blocker F-1133, D-229): the record is written
// only when the stop context ended before every role Stop returned; a role
// that returns within the drain leaves no such record.
func TestF1134NoSettlingRecordWhenRolesReturnWithinTheDrain(t *testing.T) {
	sink := &lockedBuffer{}
	role := &quickStopRole{}
	process := newRoleProcess(roleProcessOptions{
		Roles: []roleService{role}, Drain: 2 * time.Second, Logger: slog.New(slog.NewJSONHandler(sink, nil)),
	})
	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- process.Run(runCtx) }()
	waitCondition(t, 5*time.Second, process.Ready, "the process did not become ready")
	stop()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run = %v, want nil after a stop", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	requireSettlingRecord(t, sink, 0)
}

// TestF1134SettlingRecordAfterTheDrainOnPostDrainWork checks the positive
// side on a role whose Stop keeps working after the stop context ended (the
// host's post-drain grace): exactly one record, after «stopping».
func TestF1134SettlingRecordAfterTheDrainOnPostDrainWork(t *testing.T) {
	sink := &lockedBuffer{}
	role := &postDrainRole{work: 300 * time.Millisecond}
	process := newRoleProcess(roleProcessOptions{
		Roles: []roleService{role}, Drain: 200 * time.Millisecond, Logger: slog.New(slog.NewJSONHandler(sink, nil)),
	})
	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- process.Run(runCtx) }()
	waitCondition(t, 5*time.Second, process.Ready, "the process did not become ready")
	stop()
	select {
	case <-runDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	requireSettlingRecord(t, sink, 1)
}

// quickStopRole returns from Stop at once.
type quickStopRole struct{}

func (quickStopRole) Start(context.Context) error { return nil }
func (quickStopRole) Activate() error             { return nil }
func (quickStopRole) Ready() bool                 { return true }
func (quickStopRole) Live() bool                  { return true }
func (quickStopRole) Errors() <-chan error        { return nil }
func (quickStopRole) Stop(context.Context) error  { return nil }
