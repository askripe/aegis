package grafanalib

import (
	"encoding/json"
	"testing"
)

// GRL-12 assertions on the shipped alerts_query and snapshot_active_alerts
// procedures run by the real effectrt engine. They replace assertions that
// exercised Go copies of the snapshot matcher rules and of the alert
// summarizer.

func a3u2SnapshotArgs(matchers map[string]any, extra map[string]any) map[string]any {
	params := map[string]any{"matchers": matchers, "datasource": "vm"}
	for k, v := range extra {
		params[k] = v
	}
	return libraryArgs(params)
}

func a3u2JSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// a3u2SnapshotMatcherRules: team and kubernetes_cluster_name are mandatory
// non-empty string matchers, any further (custom) filter label reaches the
// snapshot primitive raw and unchanged, and the high-level
// snapshot_active_alerts hands its params to alerts_query verbatim.
func a3u2SnapshotMatcherRules(t *testing.T) {
	for _, tc := range []struct {
		name     string
		matchers map[string]any
	}{
		{"filter without team", map[string]any{"kubernetes_cluster_name": "example-primary", "category": "router"}},
		{"filter without cluster", map[string]any{"team": "example", "category": "router"}},
		{"empty team value", map[string]any{"team": "", "kubernetes_cluster_name": "example-primary"}},
		{"empty cluster value", map[string]any{"team": "example", "kubernetes_cluster_name": ""}},
		{"non-string custom matcher", map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary", "client_id": int64(7)}},
	} {
		t.Run(tc.name+" is invalid args with no call", func(t *testing.T) {
			r := newModuleRig(t, "alerts_query")
			r.start(t, a3u2SnapshotArgs(tc.matchers, nil))
			requireNoCommands(t, r)
			if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Class != "invalid" || result.Error.Code != "args_schema" {
				t.Fatalf("alerts_query %s: result = %#v", tc.name, result)
			}
		})
	}
	t.Run("missing datasource is invalid args", func(t *testing.T) {
		args := a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, nil)
		delete(args["params"].(map[string]any), "datasource")
		r := newModuleRig(t, "alerts_query")
		r.start(t, args)
		requireNoCommands(t, r)
		if result := r.terminalResult(t); result.Status != "failed" || result.Error == nil || result.Error.Code != "args_schema" {
			t.Fatalf("result = %#v", result)
		}
	})
	t.Run("default filter set reaches the primitive exactly", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, a3u2SnapshotArgs(map[string]any{"kubernetes_cluster_name": "example-primary", "team": "example", "category": "router"}, nil))
		call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
		want := `{"datasource":"vm","matchers":{"category":"router","kubernetes_cluster_name":"example-primary","team":"example"},"window":{"time_ms":1700000060000}}`
		if got := a3u2JSON(t, call.Command.Args); got != want {
			t.Fatalf("snapshot args:\n got %s\nwant %s", got, want)
		}
	})
	t.Run("custom filter label reaches the primitive raw", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary", "client_id": `a"b`}, map[string]any{"max_alerts": int64(5)}))
		call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
		want := `{"datasource":"vm","matchers":{"client_id":"a\"b","kubernetes_cluster_name":"example-primary","team":"example"},"window":{"time_ms":1700000060000}}`
		if got := a3u2JSON(t, call.Command.Args); got != want {
			t.Fatalf("snapshot args:\n got %s\nwant %s", got, want)
		}
	})
	t.Run("snapshot_active_alerts passes params to alerts_query verbatim", func(t *testing.T) {
		args := a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary", "client_id": "c1"}, map[string]any{"max_alerts": int64(5)})
		r := newModuleRig(t, "snapshot_active_alerts")
		r.start(t, args)
		call := requireOneCommand(t, r, "alerts_query", "snapshot")
		if got, want := a3u2JSON(t, call.Command.Args), a3u2JSON(t, args); got != want {
			t.Fatalf("alerts_query args:\n got %s\nwant %s", got, want)
		}
	})
}

// a3u2SnapshotCapKeepsGroupOrder: one pass per severity group
// (critical, warning, other), primitive order kept inside each group, the cap
// applied after grouping, and severity compared case-insensitively.
func a3u2SnapshotCapKeepsGroupOrder(t *testing.T) {
	alert := func(name, severity string) map[string]any {
		labels := map[string]any{"team": "example"}
		if severity != "" {
			labels["severity"] = severity
		}
		return map[string]any{"alertname": name, "labels": labels}
	}
	alerts := []any{alert("w1", "warning"), alert("c1", "critical"), alert("o1", "info"), alert("c2", "Critical"), alert("w2", "WARNING"), alert("o2", "")}
	for _, tc := range []struct {
		name      string
		maxAlerts int64
		text      string
		note      string
	}{
		{"cap three", 3, "c1 [critical] team=example\nc2 [critical] team=example\nw1 [warning] team=example", "truncated"},
		{"cap one", 1, "c1 [critical] team=example", "truncated"},
		{"cap five", 5, "c1 [critical] team=example\nc2 [critical] team=example\nw1 [warning] team=example\nw2 [warning] team=example\no1 [other] team=example", "truncated"},
		{"cap equal to the alert count", 6, "c1 [critical] team=example\nc2 [critical] team=example\nw1 [warning] team=example\nw2 [warning] team=example\no1 [other] team=example\no2 [other] team=example", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, "alerts_query")
			r.start(t, a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, map[string]any{"max_alerts": tc.maxAlerts}))
			call := requireOneCommand(t, r, "alerts.snapshot", "snapshot")
			r.reply(t, call, "ok", map[string]any{"outcome": "ok", "alerts": alerts}, nil)
			item := terminalItem(t, r, 0)
			if item["outcome"] != "complete" || item["text"] != tc.text || item["note"] != tc.note {
				t.Fatalf("capped snapshot (max_alerts %d):\n text %q\n want %q\n note %#v want %q", tc.maxAlerts, item["text"], tc.text, item["note"], tc.note)
			}
		})
	}
}

// a3u2SnapshotLineFormat: an empty or absent alert list is successful content
// "no data"; an alert line is the escaped name, the lower-cased severity group
// and the key labels in their fixed order, escaped, other labels left out.
func a3u2SnapshotLineFormat(t *testing.T) {
	for _, tc := range []struct {
		name   string
		output map[string]any
	}{
		{"empty list", map[string]any{"outcome": "ok", "alerts": []any{}}},
		{"absent list", map[string]any{"outcome": "ok"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newModuleRig(t, "alerts_query")
			r.start(t, a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, nil))
			r.reply(t, requireOneCommand(t, r, "alerts.snapshot", "snapshot"), "ok", tc.output, nil)
			want := `{"cost":{"calls":1,"renders":0},"items":[{"key":"alerts","kind":"active_alerts","note":"no data","outcome":"complete","text":"no data"}],"outcome":"complete"}`
			if got := a3u2JSON(t, r.terminalResult(t).Output); got != want {
				t.Fatalf("empty snapshot output:\n got %s\nwant %s", got, want)
			}
		})
	}
	t.Run("exact line", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, nil))
		labels := map[string]any{"severity": "CRITICAL", "alertstate": "firing", "zzz": "x", "pod": "p-1", "team": "example",
			"kubernetes_cluster_name": "gk", "category": "router", "client_id": "c1"}
		r.reply(t, requireOneCommand(t, r, "alerts.snapshot", "snapshot"), "ok", map[string]any{"outcome": "ok", "alerts": []any{map[string]any{"alertname": "*Crit*", "labels": labels}}}, nil)
		item := terminalItem(t, r, 0)
		want := `\*Crit\* [critical] kubernetes\_cluster\_name=gk team=example category=router pod=p-1 client\_id=c1`
		if item["text"] != want || item["note"] != "" {
			t.Fatalf("alert line:\n got %q\nwant %q (note %#v)", item["text"], want, item["note"])
		}
	})
	t.Run("severity without key labels has no trailing space", func(t *testing.T) {
		r := newModuleRig(t, "alerts_query")
		r.start(t, a3u2SnapshotArgs(map[string]any{"team": "example", "kubernetes_cluster_name": "example-primary"}, nil))
		labels := map[string]any{"severity": "critical", "alertstate": "firing", "zzz": "excluded"}
		r.reply(t, requireOneCommand(t, r, "alerts.snapshot", "snapshot"), "ok", map[string]any{"outcome": "ok", "alerts": []any{map[string]any{"alertname": "C1", "labels": labels}}}, nil)
		item := terminalItem(t, r, 0)
		if got, want := item["text"], "C1 [critical]"; got != want {
			t.Fatalf("alert line without key labels:\n got %q\nwant %q", got, want)
		}
	})
}
