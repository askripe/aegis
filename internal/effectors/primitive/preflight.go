package primitive

import (
	"bytes"
	"context"
	"encoding/json"
	"image/png"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"
)

const (
	CheckPassed        = "passed"
	CheckFailed        = "failed"
	CheckNotConfigured = "not configured"
)

// CheckReport is a secret-safe preflight outcome.
type CheckReport struct {
	State  string `json:"state"`
	Reason string `json:"reason,omitempty"`
}

// Preflight performs only its own target's probes. No returned failure is a
// startup error; callers may publish the report and continue serving.
type Preflight struct {
	Target           string
	Grafana          *GrafanaService
	Templates        *TemplateRegistry
	AlertDatasources map[string]bool
	DashboardUID     string
	PanelID          int
	Gates            *GateSet
	Interval         time.Duration
	Now              func() time.Time
}

func (p *Preflight) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func checkFailure(failure *Error) CheckReport {
	if failure == nil {
		return CheckReport{State: CheckPassed}
	}
	reason := failure.Code
	if failure.Class == ClassTransient && failure.Code == CodeConnect {
		reason = "unreachable"
	}
	return CheckReport{State: CheckFailed, Reason: reason}
}

// tokenEvidence keeps the answer of the first authenticated call of one
// preflight run. PRIM-20 judges the Grafana token by any authenticated call of
// the preflight; /api/health is anonymous and cannot show it (F-946).
type tokenEvidence struct {
	seen    bool
	failure *Error
}

func (t *tokenEvidence) observe(failure *Error) {
	if !t.seen {
		t.seen, t.failure = true, failure
	}
}

// report is not configured when the run made no authenticated call, failed
// with the code of an unauthorized answer (http_401, http_403, redirect), and
// passed for any other answer of that call.
func (t *tokenEvidence) report() CheckReport {
	if !t.seen {
		return CheckReport{State: CheckNotConfigured}
	}
	if t.failure != nil && t.failure.Class == ClassUnauthorized {
		return CheckReport{State: CheckFailed, Reason: t.failure.Code}
	}
	return CheckReport{State: CheckPassed}
}

func (p *Preflight) probeRenderer(ctx context.Context, token *tokenEvidence) CheckReport {
	if p.DashboardUID == "" || p.PanelID <= 0 {
		return CheckReport{State: CheckNotConfigured}
	}
	scale := p.Grafana.RenderScale
	if scale == 0 {
		scale = 1
	}
	query := url.Values{"orgId": {strconv.Itoa(p.Grafana.OrgID)}, "panelId": {strconv.Itoa(p.PanelID)},
		"from": {strconv.FormatInt(p.now().Add(-time.Minute).UnixMilli(), 10)}, "to": {strconv.FormatInt(p.now().UnixMilli(), 10)},
		"width": {strconv.Itoa(800 * scale)}, "height": {strconv.Itoa(400 * scale)}, "tz": {"UTC"},
		"theme": {"light"}, "timeout": {"20"}}
	response, failure := p.Grafana.get(ctx, "/render/d-solo/"+p.DashboardUID+"/_", "/render/d-solo/{uid}/_", query, PNGCap, CallBudget("grafana", "render_panel", false))
	token.observe(failure)
	if RendererUnavailable(response) {
		p.Gates.Set("render_panel", "closed", CodeRendererUnavailable)
		return CheckReport{State: CheckFailed, Reason: CodeRendererUnavailable}
	}
	if failure != nil {
		return checkFailure(failure)
	}
	config, err := png.DecodeConfig(bytes.NewReader(response.Body))
	if err != nil || config.Width != 800*scale || config.Height != 400*scale {
		return CheckReport{State: CheckFailed, Reason: CodeBadAnswer}
	}
	p.Gates.Clear("render_panel")
	return CheckReport{State: CheckPassed}
}

// probeDatasource returns (configurationClosed, passed, report).
func (p *Preflight) probeDatasource(ctx context.Context, alias, kind string, token *tokenEvidence) (bool, bool, CheckReport) {
	uid := p.Grafana.Datasources[alias]
	if uid == "" && p.Grafana.ExtraDatasource != nil {
		// The PRIM-20 preflight probes additional registered datasource aliases as well as configured
		// aliases.
		uid, _ = p.Grafana.ExtraDatasource(alias)
	}
	params := url.Values{}
	route := "api/v1/query"
	if kind == "metrics" {
		params.Set("query", "vector(1)")
		params.Set("time", PrometheusTime(p.now().UnixMilli()))
	} else {
		route = "loki/api/v1/query_range"
		end := p.now().UnixMilli()
		startNS, _ := LokiTime(end - 60_000)
		endNS, _ := LokiTime(end)
		params.Set("query", `{aegis_probe="none"}`)
		params.Set("start", startNS)
		params.Set("end", endNS)
		params.Set("limit", "1")
	}
	budget := CallBudget("logs", "query_range", false)
	if kind == "metrics" {
		budget = CallBudget("metrics", "query", false)
	}
	response, failure := p.Grafana.get(ctx, proxyPath(uid, route), "/api/datasources/proxy/uid/{ds}/"+route, params, QueryAnswerCap, budget)
	token.observe(failure)
	if response != nil && response.Status == http.StatusNotFound {
		return true, false, CheckReport{State: CheckFailed, Reason: CodeUnsupportedDS}
	}
	if failure != nil {
		return false, false, checkFailure(failure)
	}
	var answer struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(response.Body, &answer); err != nil || answer.Status != "success" {
		return false, false, CheckReport{State: CheckFailed, Reason: CodeBadAnswer}
	}
	// Empty data/result is a successful probe for both metrics and logs.
	return false, true, CheckReport{State: CheckPassed}
}

func (p *Preflight) runGrafana(ctx context.Context, reports map[string]CheckReport) {
	if p.Grafana == nil || p.Gates == nil {
		return
	}
	var token tokenEvidence
	health := p.Grafana.Health(ctx)
	reports["health"] = checkFailure(health)
	if p.DashboardUID == "" {
		reports["dashboard"] = CheckReport{State: CheckNotConfigured}
	} else {
		output, failure := p.Grafana.Dashboard(ctx, p.DashboardUID)
		token.observe(failure)
		if failure == nil && output["outcome"] == "not_found" {
			reports["dashboard"] = CheckReport{State: CheckFailed, Reason: "not_found"}
		} else {
			reports["dashboard"] = checkFailure(failure)
		}
	}
	reports["renderer"] = p.probeRenderer(ctx, &token)

	usage := make(map[string]map[string]bool)
	if p.Templates != nil {
		usage = p.Templates.DatasourceKinds()
	}
	for alias := range p.AlertDatasources {
		if usage[alias] == nil {
			usage[alias] = make(map[string]bool)
		}
		usage[alias]["metrics"] = true
	}
	aliases := make([]string, 0, len(usage))
	for alias := range usage {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	for _, alias := range aliases {
		configurationClosed, allPassed := false, true
		kinds := []string{"metrics", "logs"}
		for _, kind := range kinds {
			if !usage[alias][kind] {
				continue
			}
			closed, passed, report := p.probeDatasource(ctx, alias, kind, &token)
			reports["datasource."+alias+"."+kind] = report
			configurationClosed = configurationClosed || closed
			allPassed = allPassed && passed
		}
		if configurationClosed {
			p.Gates.SetDatasource(alias, false)
		} else if allPassed {
			p.Gates.SetDatasource(alias, true)
		}
	}
	reports["token"] = token.report()
}

// RunOnce never returns an operational preflight error to startup.
func (p *Preflight) RunOnce(ctx context.Context) map[string]CheckReport {
	reports := make(map[string]CheckReport)
	p.runGrafana(ctx, reports)
	return reports
}

// Run executes startup and periodic read-only preflight until cancellation.
func (p *Preflight) Run(ctx context.Context) {
	p.RunOnce(ctx)
	interval := p.Interval
	if interval == 0 {
		interval = 5 * time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.RunOnce(ctx)
		}
	}
}
