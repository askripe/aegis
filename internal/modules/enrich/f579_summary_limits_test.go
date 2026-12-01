package enrich

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

// TestF579PlanLimitsReachSummaries covers GRL-11 and GRL-12 for F-579: the
// configured limits.max_series, limits.max_log_lines and limits.max_alerts of
// the shipped settings, set to non-default values, travel from the enrich plan
// through context_alert / snapshot_active_alerts into query_run_summarize and
// alerts_query, and those modules summarize at most that many series, log
// lines and alerts.
func TestF579PlanLimitsReachSummaries(t *testing.T) {
	const maxSeries, maxLogLines, maxAlerts = 3, 4, 2
	at := mustTime(t, "2026-11-22T10:00:00Z")
	start := func(t *testing.T, logsItem string) (*enrichRig, []effectrt.Command) {
		t.Helper()
		settings, _ := loadShippedEngineSettings(t)
		defaults, _ := settings["defaults"].(map[string]any)
		limits, _ := defaults["limits"].(map[string]any)
		limits["max_series"], limits["max_log_lines"], limits["max_alerts"] = maxSeries, maxLogLines, maxAlerts
		if logsItem != "" {
			setQueryKind(t, settings, "example-rt-order-exec-latency", logsItem, "logs_range")
		}
		r := newEnrichRig(t, settings)
		r.mustApplyStart("aegis.ticket", "T-limits", "T-limits", shippedEvent("T-limits", majorAlert, nil), at)
		return r, r.takeCommands()
	}

	t.Run("max_series caps the metrics summary", func(t *testing.T) {
		r, commands := start(t, "")
		query := queryItemCommand(t, commands, "q-latency")
		qp := queryParamsOf(t, query)
		if number64(qp["max_series"]) != maxSeries {
			t.Fatalf("plan query params max_series = %#v, want %d", qp["max_series"], maxSeries)
		}
		if _, exists := qp["limit"]; exists {
			t.Fatalf("a metrics query carries a log limit: %#v", qp)
		}
		effector, output := runSummaryChain(t, r, *query, "context_alert", "query_run_summarize", "metrics.query_range", at,
			map[string]any{"outcome": "ok", "series": testSeries(7)})
		if _, exists := effector.Args["max_series"]; exists {
			t.Fatalf("max_series reached the primitive: %#v", effector.Args)
		}
		text, note := summaryItem(t, output)
		if lines := strings.Split(text, "\n"); len(lines) != maxSeries || note != "truncated" {
			t.Fatalf("series summary = %q (note %q), want %d series and truncated", text, note, maxSeries)
		}
		if !strings.Contains(text, "s-2") || strings.Contains(text, "s-3") {
			t.Fatalf("series summary kept the wrong series: %q", text)
		}
	})

	t.Run("max_log_lines is the logs query limit and caps the lines", func(t *testing.T) {
		r, commands := start(t, "q-up")
		query := queryItemCommand(t, commands, "q-up")
		qp := queryParamsOf(t, query)
		if number64(qp["limit"]) != maxLogLines {
			t.Fatalf("plan query params limit = %#v, want %d", qp["limit"], maxLogLines)
		}
		if _, exists := qp["max_series"]; exists {
			t.Fatalf("a logs query carries max_series: %#v", qp)
		}
		values := []any{}
		for index := 0; index < 9; index++ {
			values = append(values, []any{strconv.Itoa(index), "line-" + strconv.Itoa(index)})
		}
		effector, output := runSummaryChain(t, r, *query, "context_alert", "query_run_summarize", "logs.query_range", at,
			map[string]any{"outcome": "ok", "streams": []any{map[string]any{"stream": map[string]any{"pod": "pod-1"}, "values": values}}})
		if number64(effector.Args["limit"]) != maxLogLines {
			t.Fatalf("logs.query_range limit = %#v, want %d", effector.Args["limit"], maxLogLines)
		}
		text, note := summaryItem(t, output)
		if lines := strings.Split(text, "\n"); len(lines) != maxLogLines || note != "truncated" || strings.Contains(text, "line-4") {
			t.Fatalf("log summary = %q (note %q), want %d lines and truncated", text, note, maxLogLines)
		}
	})

	t.Run("compare items carry the caps into query_run_summarize", func(t *testing.T) {
		for _, tc := range []struct {
			name, kind, primitive, capKey, otherKey string
			cap                                     int
		}{
			{"metrics", "", "metrics.query_range", "max_series", "limit", maxSeries},
			{"logs", "logs_range", "logs.query_range", "limit", "max_series", maxLogLines},
		} {
			t.Run(tc.name, func(t *testing.T) {
				logsItem := ""
				if tc.kind != "" {
					logsItem = "q-latency"
				}
				r, commands := start(t, logsItem)
				comparison := compareCommand(t, commands)
				params, _ := comparison.Args["params"].(map[string]any)
				refs, _ := params["items"].([]any)
				if len(refs) != 1 {
					t.Fatalf("compare items = %#v, want only the q-latency query (render disabled)", refs)
				}
				ref, _ := refs[0].(map[string]any)
				query, _ := ref["query"].(map[string]any)
				if ref["id"] != "q-latency" || query == nil || number64(query[tc.capKey]) != int64(tc.cap) {
					t.Fatalf("compare query params = %#v, want %s %d", ref, tc.capKey, tc.cap)
				}
				if _, exists := query[tc.otherKey]; exists {
					t.Fatalf("compare %s query carries %s: %#v", tc.name, tc.otherKey, query)
				}
				var output map[string]any
				var effector *effectrt.Command
				if tc.kind == "" {
					effector, output = runSummaryChain(t, r, *comparison, "compare_past_period", "query_run_summarize", tc.primitive, at,
						map[string]any{"outcome": "ok", "series": testSeries(7)})
					if _, exists := effector.Args["max_series"]; exists {
						t.Fatalf("max_series reached the primitive: %#v", effector.Args)
					}
				} else {
					values := []any{}
					for index := 0; index < 9; index++ {
						values = append(values, []any{strconv.Itoa(index), "line-" + strconv.Itoa(index)})
					}
					effector, output = runSummaryChain(t, r, *comparison, "compare_past_period", "query_run_summarize", tc.primitive, at,
						map[string]any{"outcome": "ok", "streams": []any{map[string]any{"stream": map[string]any{"pod": "pod-1"}, "values": values}}})
					if number64(effector.Args["limit"]) != int64(maxLogLines) {
						t.Fatalf("logs.query_range limit = %#v, want %d", effector.Args["limit"], maxLogLines)
					}
				}
				text, note := summaryItem(t, output)
				if lines := strings.Split(text, "\n"); len(lines) != tc.cap || note != "truncated" {
					t.Fatalf("compare %s summary = %q (note %q), want %d entries and truncated", tc.name, text, note, tc.cap)
				}
			})
		}
	})

	t.Run("max_alerts caps the active alerts snapshot", func(t *testing.T) {
		r, commands := start(t, "")
		var snapshot *effectrt.Command
		for index := range commands {
			if commandModule(commands[index]) == "snapshot_active_alerts" {
				snapshot = &commands[index]
			}
		}
		if snapshot == nil {
			t.Fatal("no snapshot_active_alerts command")
		}
		params, _ := snapshot.Args["params"].(map[string]any)
		if number64(params["max_alerts"]) != maxAlerts {
			t.Fatalf("snapshot params max_alerts = %#v, want %d", params["max_alerts"], maxAlerts)
		}
		alerts := []any{
			map[string]any{"alertname": "W1", "labels": map[string]any{"severity": "warning"}},
			map[string]any{"alertname": "C1", "labels": map[string]any{"severity": "critical"}},
			map[string]any{"alertname": "O1", "labels": map[string]any{"severity": "info"}},
			map[string]any{"alertname": "C2", "labels": map[string]any{"severity": "critical"}},
		}
		effector, output := runSummaryChain(t, r, *snapshot, "snapshot_active_alerts", "alerts_query", "alerts.snapshot", at,
			map[string]any{"outcome": "ok", "alerts": alerts})
		if _, exists := effector.Args["max_alerts"]; exists {
			t.Fatalf("max_alerts reached the primitive: %#v", effector.Args)
		}
		text, note := summaryItem(t, output)
		if lines := strings.Split(text, "\n"); len(lines) != maxAlerts || note != "truncated" ||
			!strings.HasPrefix(lines[0], "C1 [critical]") || !strings.HasPrefix(lines[1], "C2 [critical]") {
			t.Fatalf("alerts summary = %q (note %q), want the %d critical alerts and truncated", text, note, maxAlerts)
		}
	})
}

func setQueryKind(t *testing.T, settings map[string]any, profileName, itemID, kind string) {
	t.Helper()
	profiles, _ := settings["profiles"].([]any)
	for _, raw := range profiles {
		profile, _ := raw.(map[string]any)
		if profile["name"] != profileName {
			continue
		}
		items, _ := profile["items"].([]any)
		for _, rawItem := range items {
			item, _ := rawItem.(map[string]any)
			if item["id"] == itemID {
				item["query"].(map[string]any)["kind"] = kind
				return
			}
		}
	}
	t.Fatalf("query item %s of %s not found", itemID, profileName)
}

func compareCommand(t *testing.T, commands []effectrt.Command) *effectrt.Command {
	t.Helper()
	for index := range commands {
		if commandModule(commands[index]) == "compare_past_period" {
			return &commands[index]
		}
	}
	t.Fatalf("no compare_past_period command among %d commands", len(commands))
	return nil
}

func queryItemCommand(t *testing.T, commands []effectrt.Command, itemID string) *effectrt.Command {
	t.Helper()
	for index := range commands {
		if commandModule(commands[index]) != "context_alert" {
			continue
		}
		params, _ := commands[index].Args["params"].(map[string]any)
		item, _ := params["item"].(map[string]any)
		query, _ := item["query"].(map[string]any)
		if query != nil && strings.HasSuffix(query["template_id"].(string), "."+itemID) {
			return &commands[index]
		}
	}
	t.Fatalf("no context_alert command for query item %s among %d commands", itemID, len(commands))
	return nil
}

func queryParamsOf(t *testing.T, command *effectrt.Command) map[string]any {
	t.Helper()
	params, _ := command.Args["params"].(map[string]any)
	item, _ := params["item"].(map[string]any)
	query, _ := item["query"].(map[string]any)
	return query
}

func testSeries(count int) []any {
	series := []any{}
	for index := 0; index < count; index++ {
		series = append(series, map[string]any{
			"metric": map[string]any{"pod": "s-" + strconv.Itoa(index)},
			"values": []any{[]any{1, "1"}, []any{2, "2"}},
		})
	}
	return series
}

// runSummaryChain delivers the enrich command to the high-level module, its
// call to the low-level module, answers the primitive command with output, and
// returns the primitive command and the low-level module's result output.
func runSummaryChain(t *testing.T, r *enrichRig, command effectrt.Command, high, low, primitive string, at time.Time, output map[string]any) (*effectrt.Command, map[string]any) {
	t.Helper()
	highEngine, highPublisher := newModuleEngine(t, high, r.clock)
	if err := deliverModuleCommand(t, highEngine, command, at); err != nil {
		t.Fatalf("%s start: %v", high, err)
	}
	lowCall := firstCommand(t, highPublisher, low)
	lowEngine, lowPublisher := newModuleEngine(t, low, r.clock)
	if err := deliverModuleCommand(t, lowEngine, *lowCall, at); err != nil {
		t.Fatalf("%s start: %v", low, err)
	}
	parts := strings.SplitN(primitive, ".", 2)
	effector := firstCommand(t, lowPublisher, "aegis.cmd."+primitive)
	if effector.Target != parts[0] || effector.Op != parts[1] {
		t.Fatalf("primitive command = %s.%s, want %s", effector.Target, effector.Op, primitive)
	}
	result := effectrt.Result{V: 1, Kind: "result", CmdID: effector.CmdID, EffectKey: effector.EffectKey,
		Corr: effector.Corr, Target: effector.Target, Op: effector.Op, Caller: effector.Caller,
		Status: "ok", Output: output, Attempts: 1, FinishedAt: at.Format(time.RFC3339Nano)}
	if err := lowEngine.Handle(context.Background(), effectrt.Delivery{Type: low, Subject: effector.ReplyTo,
		Data: jsonBytes(t, result), MsgID: "res:" + effector.CmdID, StreamTime: at}); err != nil {
		t.Fatalf("%s result: %v", low, err)
	}
	for _, publication := range lowPublisher.snapshot() {
		if publication.Subject != lowCall.ReplyTo {
			continue
		}
		var answer effectrt.Result
		if err := json.Unmarshal(publication.Data, &answer); err != nil {
			t.Fatal(err)
		}
		if answer.CmdID != lowCall.CmdID || answer.Status != "ok" {
			t.Fatalf("%s answered %#v", low, answer)
		}
		return effector, answer.Output
	}
	t.Fatalf("%s published no result on %s", low, lowCall.ReplyTo)
	return nil, nil
}

func summaryItem(t *testing.T, output map[string]any) (string, string) {
	t.Helper()
	items, _ := output["items"].([]any)
	if output["outcome"] != "complete" || len(items) != 1 {
		t.Fatalf("summary output = %#v", output)
	}
	item, _ := items[0].(map[string]any)
	text, _ := item["text"].(string)
	note, _ := item["note"].(string)
	return text, note
}
