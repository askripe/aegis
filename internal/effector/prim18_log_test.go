package effector

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// upstreamFailureRecords returns the decoded "effect upstream failure" records
// of a JSON log.
func upstreamFailureRecords(t *testing.T, logs string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not JSON: %v: %s", err, line)
		}
		if record["msg"] == "effect upstream failure" {
			records = append(records, record)
		}
	}
	return records
}

func newLoggedHarness(t *testing.T, class OperationClass, handler Operation) (*testHarness, *syncBuffer) {
	t.Helper()
	h := newHarness(t, class, handler)
	logs := &syncBuffer{}
	proc, err := NewProcessor("youtrack", "comment", h.proc.manifest, handler, h.store, h.pub, slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	proc.SetNow(func() time.Time { return *h.now })
	h.proc = proc
	return h, logs
}

func TestPRIM_18_UpstreamFailureRecord(t *testing.T) {
	t.Run("Final upstream failure names route issue and code", func(t *testing.T) {
		h, logs := newLoggedHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassUnauthorized, Code: CodeHTTP403, Message: "POST /api/issues/{issue}/comments: http_403 (status 403)",
				Definite: true, Method: "POST", Route: "/api/issues/{issue}/comments", Status: 403, Issue: "ITI-7"}}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		result := requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassUnauthorized, CodeHTTP403)
		records := upstreamFailureRecords(t, logs.String())
		if len(records) != 1 {
			t.Fatalf("upstream failure records = %v, want exactly one\n%s", records, logs.String())
		}
		record := records[0]
		want := map[string]any{"level": "WARN", "target": "youtrack", "op": "comment", "cmd_id": h.cmd.CmdID, "method": "POST",
			"route": "/api/issues/{issue}/comments", "issue": "ITI-7", "status": float64(403), "class": "unauthorized", "code": "http_403"}
		for key, value := range want {
			if record[key] != value {
				t.Fatalf("record[%s] = %#v, want %#v; record=%v", key, record[key], value, record)
			}
		}
		// The transport metadata never enters the result envelope or done.
		encoded, _ := EncodeResult(result)
		for _, forbidden := range []string{"/api/issues/{issue}/comments", "ITI-7", "POST"} {
			if strings.Contains(string(encoded), forbidden) {
				t.Fatalf("result carries upstream log metadata %q: %s", forbidden, encoded)
			}
		}
	})

	t.Run("Failure without an upstream route writes no record", func(t *testing.T) {
		h, logs := newLoggedHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: Failure(ClassInvalid, CodeArgsSchema)}
		}})
		if err := h.proc.Handle(context.Background(), h.delivery(t, 1)); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassInvalid, CodeArgsSchema)
		if records := upstreamFailureRecords(t, logs.String()); len(records) != 0 {
			t.Fatalf("records = %v, want none for a failure without an upstream call", records)
		}
	})

	t.Run("Only the final upstream failure is recorded", func(t *testing.T) {
		h, logs := newLoggedHarness(t, Read, OperationFuncs{ExecuteFunc: func(context.Context, Request) AttemptResult {
			return AttemptResult{Failure: &Error{Class: ClassTransient, Code: CodeHTTP5xx, Message: CodeHTTP5xx, Method: "GET", Route: "/api/issues/{issue}", Status: 502}}
		}})
		delivery := h.delivery(t, 1)
		if err := h.proc.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if _, _, naks, _ := delivery.state(); len(naks) != 1 {
			t.Fatalf("naks=%v, want one retry", naks)
		}
		if records := upstreamFailureRecords(t, logs.String()); len(records) != 0 {
			t.Fatalf("records = %v, want none before the final result", records)
		}
		last := h.delivery(t, 5)
		if err := h.proc.Handle(context.Background(), last); err != nil {
			t.Fatal(err)
		}
		requireResult(t, h.pub, h.cmd.ReplyTo, StatusFailed, ClassTransient, CodeHTTP5xx)
		records := upstreamFailureRecords(t, logs.String())
		if len(records) != 1 || records[0]["route"] != "/api/issues/{issue}" || records[0]["status"] != float64(502) || records[0]["code"] != "http_5xx" {
			t.Fatalf("records = %v, want one final http_5xx record", records)
		}
		if _, present := records[0]["issue"]; present {
			t.Fatalf("record names an issue the operation did not supply: %v", records[0])
		}
	})
}
