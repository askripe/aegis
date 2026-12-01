package enrich

func testSettings() map[string]any {
	return map[string]any{
		"enabled": true,
		"links":   map[string]any{"grafana_base": "http://127.0.0.1:3000", "runbook_prefixes": []any{"https://yt.example/articles/"}},
		"render":  map[string]any{"mode": "enabled", "size": "l"},
		"defaults": map[string]any{
			"window": map[string]any{"before": "1h", "after": "15m", "after_cap": "15m", "max": "24h"},
			"repeat": map[string]any{"min_interval": "30m", "max_slices": 3, "on_closed": "finish", "first_firing_max_age": "1h"},
			"limits": map[string]any{"run_timeout": "4m", "comment_timeout": "3m", "max_renders": 6, "max_renders_total": 30, "max_items": 12, "max_comment_bytes": 16384, "max_series": 10, "max_log_lines": 50, "max_alerts": 30},
		},
		"families": map[string]any{"f": map[string]any{
			"vars": map[string]any{"namespace": "prod", "client_id": "label:client_id"}, "required_vars": []any{"client_id"},
			"items": []any{
				map[string]any{"id": "p-flow", "panel": map[string]any{"dashboard": "orders", "title": "Flow"}},
				map[string]any{"id": "q-rate", "query": map[string]any{"datasource": "vm", "kind": "metrics_range", "title": "Rate", "template": "rate(x{ {{selector}} }[5m])", "matchers": []any{"client_id"}}},
				map[string]any{"id": "q-up", "query": map[string]any{"datasource": "vm", "kind": "metrics_range", "title": "Up", "template": "up{ {{selector}} }", "matchers": []any{"client_id"}}},
				map[string]any{"id": "alerts", "active_alerts": map[string]any{}},
				map[string]any{"id": "x-rate", "explore": map[string]any{"from": "q-rate"}},
				map[string]any{"id": "l-svc", "link": map[string]any{"dashboard": "orders"}},
				map[string]any{"id": "cmp", "compare": map[string]any{"offset": "24h", "items": []any{"p-flow", "q-rate"}}},
			},
			"repeat": map[string]any{"items": []any{
				map[string]any{"id": "p-flow", "panel": map[string]any{"dashboard": "orders", "title": "Flow"}},
				map[string]any{"id": "alerts", "active_alerts": map[string]any{}},
			}},
		}},
		"profiles": []any{map[string]any{
			"name": "pilot", "extends": "f", "match": []any{map[string]any{"alertnames": []any{"Latency"}}},
			"scope": map[string]any{"clusters": []any{"prod-cluster"}, "namespaces": []any{"prod"}, "nonprod": "queries_only"},
		}},
		"runbooks": []any{}, "pilot": map[string]any{"profiles": []any{}},
	}
}

func testCreated(ticket string) map[string]any {
	return map[string]any{
		"schema_version": 1, "ticket": ticket, "link": "link.abc", "episode": "42",
		"alertname": "Latency", "labels": map[string]any{
			"kubernetes_cluster_name": "prod-cluster", "namespace": "prod", "client_id": "a", "team": "example", "category": "latency", "pod": "p-1",
		},
		"starts_at": "2026-11-22T10:00:00Z", "created_at": "2026-11-22T10:00:00Z", "runbook_url": "https://yt.example/articles/example-latency",
	}
}
