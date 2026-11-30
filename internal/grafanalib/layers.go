package grafanalib

const (
	LayerHigh = "high"
	LayerLow  = "low"
)

// AllowedCalls is the authoritative v2 module graph. aggregate is transparent
// for depth accounting; its family-specific sink is validated separately.
var AllowedCalls = map[string]map[string]bool{
	"enrich":                 set("context_alert", "compare_past_period", "snapshot_active_alerts", "ticket_note"),
	"context_alert":          set("panel_resolve", "panel_render_attach", "query_run_summarize"),
	"compare_past_period":    set("panel_resolve", "panel_render_attach", "query_run_summarize"),
	"snapshot_active_alerts": set("alerts_query"),
	"ticket_note":            set("ticket_comment_once"),
	"panel_resolve":          set("grafana.dashboard"),
	"panel_render_attach":    set("aggregate", "youtrack.attach"),
	"query_run_summarize":    set("metrics.query", "metrics.query_range", "logs.query_range"),
	"alerts_query":           set("alerts.snapshot"),
	"ticket_comment_once":    set("aggregate"),
}

var ModuleLayers = map[string]string{
	"context_alert": LayerHigh, "compare_past_period": LayerHigh,
	"snapshot_active_alerts": LayerHigh, "ticket_note": LayerHigh,
	"panel_resolve": LayerLow, "panel_render_attach": LayerLow,
	"query_run_summarize": LayerLow, "alerts_query": LayerLow,
	"ticket_comment_once": LayerLow,
}

func set(values ...string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, v := range values {
		out[v] = true
	}
	return out
}
