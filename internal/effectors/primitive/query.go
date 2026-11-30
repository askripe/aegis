package primitive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// QueryService implements the typed metrics, logs, and alerts operations.
type QueryService struct {
	Grafana   *GrafanaService
	Templates *TemplateRegistry
}

// QueryWindow is the closed union of the three operation window shapes.
type QueryWindow struct {
	TimeMS  *int64   `json:"time_ms,omitempty"`
	StartMS *int64   `json:"start_ms,omitempty"`
	EndMS   *int64   `json:"end_ms,omitempty"`
	StepS   *float64 `json:"step_s,omitempty"`
}

// QueryArgs never accepts raw query text.
type QueryArgs struct {
	TemplateID string             `json:"template_id"`
	Matchers   map[string]string  `json:"matchers"`
	Params     map[string]float64 `json:"params"`
	Datasource string             `json:"datasource"`
	Window     QueryWindow        `json:"window"`
}

func decodeStrict(body []byte, target any) *Error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return Failure(ClassInvalid, CodeBadArgs)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Failure(ClassInvalid, CodeBadArgs)
	}
	return nil
}

// Execute dispatches only the query-family operations.
func (q *QueryService) Execute(ctx context.Context, cmd Command) (map[string]any, *Error) {
	switch cmd.Op {
	case "query", "query_range":
		if cmd.Target == "logs" && cmd.Op == "query_range" {
			var args LogsQueryArgs
			if failure := decodeStrict(cmd.Args, &args); failure != nil {
				return nil, failure
			}
			return q.ExecuteLogs(ctx, args)
		}
		if cmd.Target != "metrics" {
			return nil, Failure(ClassInvalid, CodeUnknownOperation)
		}
		var args QueryArgs
		if failure := decodeStrict(cmd.Args, &args); failure != nil {
			return nil, failure
		}
		return q.Query(ctx, cmd.Target+"."+cmd.Op, args)
	case "snapshot":
		if cmd.Target != "alerts" {
			return nil, Failure(ClassInvalid, CodeUnknownOperation)
		}
		var args AlertsArgs
		if failure := decodeStrict(cmd.Args, &args); failure != nil {
			return nil, failure
		}
		return q.Alerts(ctx, args)
	default:
		return nil, Failure(ClassInvalid, CodeUnknownOperation)
	}
}

// PrometheusTime converts epoch milliseconds without floating-point drift.
func PrometheusTime(ms int64) string {
	seconds := ms / 1000
	remainder := ms % 1000
	if remainder < 0 {
		remainder = -remainder
	}
	prefix := strconv.FormatInt(seconds, 10)
	if ms < 0 && seconds == 0 {
		prefix = "-0"
	}
	return fmt.Sprintf("%s.%03d", prefix, remainder)
}

// LokiTime converts epoch milliseconds to exact Unix nanoseconds.
func LokiTime(ms int64) (string, bool) {
	if ms > math.MaxInt64/1_000_000 || ms < math.MinInt64/1_000_000 {
		return "", false
	}
	return strconv.FormatInt(ms*1_000_000, 10), true
}

func validQueryWindow(start, end int64) bool {
	if start < 0 || end <= start {
		return false
	}
	return end-start <= 31*24*60*60*1000
}

// Query validates a typed template call and executes its configured route.
func (q *QueryService) Query(ctx context.Context, operation string, args QueryArgs) (map[string]any, *Error) {
	if q.Grafana == nil || q.Templates == nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	if operation == "logs.query_range" {
		return q.queryLogs(ctx, LogsQueryArgs{QueryArgs: args, Limit: 200, Direction: "backward"})
	}
	uid, failure := q.Grafana.datasourceFor(args.TemplateID, args.Datasource)
	if failure != nil {
		return nil, failure
	}
	query, failure := q.Templates.Build(args.TemplateID, operation, args.Datasource, args.Matchers, args.Params)
	if failure != nil {
		return nil, failure
	}
	params := url.Values{"query": {query}}
	route := "api/v1/query"
	budget := CallBudget("metrics", "query", false)
	switch operation {
	case "metrics.query":
		if args.Window.TimeMS == nil || args.Window.StartMS != nil || args.Window.EndMS != nil || args.Window.StepS != nil {
			return nil, Failure(ClassInvalid, CodeBadArgs)
		}
		params.Set("time", PrometheusTime(*args.Window.TimeMS))
	case "metrics.query_range":
		route = "api/v1/query_range"
		budget = CallBudget("metrics", "query_range", false)
		if args.Window.TimeMS != nil || args.Window.StartMS == nil || args.Window.EndMS == nil || args.Window.StepS == nil {
			return nil, Failure(ClassInvalid, CodeBadArgs)
		}
		start, end, step := *args.Window.StartMS, *args.Window.EndMS, *args.Window.StepS
		if !validQueryWindow(start, end) {
			return nil, Failure(ClassInvalid, CodeBadWindow)
		}
		if step <= 0 || math.IsNaN(step) || math.IsInf(step, 0) {
			return nil, Failure(ClassInvalid, CodeBadStep)
		}
		points := math.Floor(float64(end-start)/1000/step) + 1
		if points > 11000 {
			return nil, Failure(ClassInvalid, CodeBadStep)
		}
		params.Set("start", PrometheusTime(start))
		params.Set("end", PrometheusTime(end))
		params.Set("step", strconv.FormatFloat(step, 'g', -1, 64))
	default:
		return nil, Failure(ClassInvalid, CodeUnknownOperation)
	}
	return q.runQuery(ctx, operation, uid, route, params, budget)
}

// LogsQueryArgs carries Loki-only controls without adding them to metrics.
// Query accepts QueryArgs for the common template path; ExecuteLogs preserves
// the closed logs schema including limit and direction.
type LogsQueryArgs struct {
	QueryArgs
	Limit     int    `json:"limit"`
	Direction string `json:"direction"`
}

// ExecuteLogs validates the explicit Loki controls before the common request.
func (q *QueryService) ExecuteLogs(ctx context.Context, args LogsQueryArgs) (map[string]any, *Error) {
	if args.Limit == 0 {
		args.Limit = 200
	}
	if args.Limit < 1 || args.Limit > 200 {
		return nil, Failure(ClassInvalid, CodeBadLimit)
	}
	if args.Direction == "" {
		args.Direction = "backward"
	}
	if args.Direction != "backward" && args.Direction != "forward" {
		return nil, Failure(ClassInvalid, CodeBadArgs)
	}
	return q.queryLogs(ctx, args)
}

func (q *QueryService) queryLogs(ctx context.Context, args LogsQueryArgs) (map[string]any, *Error) {
	uid, failure := q.Grafana.datasourceFor(args.TemplateID, args.Datasource)
	if failure != nil {
		return nil, failure
	}
	query, failure := q.Templates.Build(args.TemplateID, "logs.query_range", args.Datasource, args.Matchers, args.Params)
	if failure != nil {
		return nil, failure
	}
	if args.Window.TimeMS != nil || args.Window.StartMS == nil || args.Window.EndMS == nil || args.Window.StepS != nil {
		return nil, Failure(ClassInvalid, CodeBadArgs)
	}
	start, end := *args.Window.StartMS, *args.Window.EndMS
	if !validQueryWindow(start, end) {
		return nil, Failure(ClassInvalid, CodeBadWindow)
	}
	startNS, okStart := LokiTime(start)
	endNS, okEnd := LokiTime(end)
	if !okStart || !okEnd {
		return nil, Failure(ClassInvalid, CodeBadWindow)
	}
	params := url.Values{"query": {query}, "start": {startNS}, "end": {endNS},
		"limit": {strconv.Itoa(args.Limit)}, "direction": {args.Direction}}
	return q.runQuery(ctx, "logs.query_range", uid, "loki/api/v1/query_range", params, CallBudget("logs", "query_range", false))
}

type QuerySeries struct {
	Metric map[string]string `json:"metric,omitempty"`
	Values []any             `json:"values,omitempty"`
	Value  []any             `json:"value,omitempty"`
}

type LogStream struct {
	Stream map[string]string `json:"stream"`
	Values []any             `json:"values"`
}

// ClassifyQueryError maps Prometheus/Loki errorType to stable v2 errors.
func ClassifyQueryError(errorType string) *Error {
	switch errorType {
	case "timeout", "unavailable", "canceled", "internal":
		return Failure(ClassTransient, CodeBadAnswer)
	default:
		return Failure(ClassPermanent, CodeBadQuery)
	}
}

func (q *QueryService) runQuery(ctx context.Context, operation, uid, route string, params url.Values, budget time.Duration) (map[string]any, *Error) {
	path := proxyPath(uid, route)
	response, failure := q.Grafana.HTTP.Do(ctx, HTTPRequest{Method: http.MethodGet, Path: path,
		RouteTemplate: "/api/datasources/proxy/uid/{ds}/" + route, Query: params}, QueryAnswerCap, budget)
	if failure != nil {
		return nil, failure
	}
	routeTemplate := "/api/datasources/proxy/uid/{ds}/" + route
	if response.Status == http.StatusNotFound {
		return nil, Failure(ClassPrecondition, CodeUnsupportedDS)
	}
	if response.Status == http.StatusUnauthorized || response.Status == http.StatusForbidden || response.Status == http.StatusTooManyRequests ||
		response.Status >= 500 || (response.Status >= 300 && response.Status < 400) {
		return nil, ClassifyHTTP(response, http.MethodGet, routeTemplate, q.Grafana.now())
	}
	var envelope struct {
		Status    string `json:"status"`
		ErrorType string `json:"errorType"`
		Data      struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	jsonErr := json.Unmarshal(response.Body, &envelope)
	if jsonErr == nil && envelope.Status == "error" {
		return nil, ClassifyQueryError(envelope.ErrorType)
	}
	if response.Status < 200 || response.Status >= 300 {
		if operation == "logs.query_range" && response.Status == http.StatusBadRequest && jsonErr != nil {
			return nil, Failure(ClassPermanent, CodeBadQuery)
		}
		return nil, ClassifyHTTP(response, http.MethodGet, "/api/datasources/proxy/uid/{ds}/"+route, q.Grafana.now())
	}
	if jsonErr != nil || envelope.Status != "success" {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	if operation == "logs.query_range" {
		streams := make([]LogStream, 0, len(envelope.Data.Result))
		truncated := false
		for _, raw := range envelope.Data.Result {
			var stream LogStream
			if err := json.Unmarshal(raw, &stream); err != nil || stream.Stream == nil {
				return nil, Failure(ClassTransient, CodeBadAnswer)
			}
			for _, entry := range stream.Values {
				values, ok := entry.([]any)
				if !ok || len(values) < 2 {
					return nil, Failure(ClassTransient, CodeBadAnswer)
				}
				line, ok := values[1].(string)
				if !ok {
					return nil, Failure(ClassTransient, CodeBadAnswer)
				}
				if shortened, cut := TruncateUTF8(line, 2<<10); cut {
					values[1] = shortened
					truncated = true
				}
			}
			streams = append(streams, stream)
		}
		outcome := "ok"
		if len(streams) == 0 {
			outcome = "empty"
		}
		output := map[string]any{"outcome": outcome, "streams": streams}
		if truncated {
			output["truncated"] = true
		}
		return CapOutput(output, "streams", 0)
	}
	series := make([]QuerySeries, 0, len(envelope.Data.Result))
	for _, raw := range envelope.Data.Result {
		var item QuerySeries
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, Failure(ClassTransient, CodeBadAnswer)
		}
		if len(item.Values) == 0 && len(item.Value) == 0 {
			return nil, Failure(ClassTransient, CodeBadAnswer)
		}
		series = append(series, item)
	}
	outcome := "ok"
	if len(series) == 0 {
		outcome = "empty"
	}
	maxItems := 200
	if operation == "metrics.query_range" {
		maxItems = 50
	}
	return CapOutput(map[string]any{"outcome": outcome, "series": series}, "series", maxItems)
}

// AlertsWindow and AlertsArgs are intentionally separate from QueryArgs:
// template_id and params are rejected by strict decoding.
type AlertsWindow struct {
	TimeMS *int64 `json:"time_ms"`
}

type AlertsArgs struct {
	Matchers   map[string]string `json:"matchers"`
	Datasource string            `json:"datasource"`
	Window     AlertsWindow      `json:"window"`
}

func alertKey(labels map[string]string) string {
	names := make([]string, 0, len(labels))
	for name := range labels {
		if name != "alertstate" && name != "__name__" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var builder strings.Builder
	for _, name := range names {
		fmt.Fprintf(&builder, "%d:%s=%d:%s;", len(name), name, len(labels[name]), labels[name])
	}
	return builder.String()
}

func sampleMilliseconds(series QuerySeries) (int64, bool) {
	if len(series.Value) < 2 {
		return 0, false
	}
	text, ok := series.Value[1].(string)
	if !ok {
		return 0, false
	}
	seconds, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return 0, false
	}
	return int64(math.Round(seconds * 1000)), true
}

func (q *QueryService) alertSeries(ctx context.Context, uid, query string, at int64) ([]QuerySeries, *Error) {
	params := url.Values{"query": {query}, "time": {PrometheusTime(at)}}
	path := proxyPath(uid, "api/v1/query")
	response, failure := q.Grafana.HTTP.Do(ctx, HTTPRequest{Method: http.MethodGet, Path: path,
		RouteTemplate: "/api/datasources/proxy/uid/{ds}/api/v1/query", Query: params}, QueryAnswerCap, CallBudget("alerts", "snapshot", false))
	if failure != nil {
		return nil, failure
	}
	if response.Status == http.StatusNotFound {
		return nil, Failure(ClassPrecondition, CodeUnsupportedDS)
	}
	if response.Status == http.StatusUnauthorized || response.Status == http.StatusForbidden || response.Status == http.StatusTooManyRequests ||
		response.Status >= 500 || (response.Status >= 300 && response.Status < 400) {
		return nil, ClassifyHTTP(response, http.MethodGet, "/api/datasources/proxy/uid/{ds}/api/v1/query", q.Grafana.now())
	}
	var envelope struct {
		Status    string `json:"status"`
		ErrorType string `json:"errorType"`
		Data      struct {
			Result []QuerySeries `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body, &envelope); err == nil && envelope.Status == "error" {
		return nil, ClassifyQueryError(envelope.ErrorType)
	} else if err != nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	if failure := ClassifyHTTP(response, http.MethodGet, "/api/datasources/proxy/uid/{ds}/api/v1/query", q.Grafana.now()); failure != nil {
		return nil, failure
	}
	if envelope.Status != "success" {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	return envelope.Data.Result, nil
}

// Alerts combines ALERTS and optional ALERTS_FOR_STATE series without making
// the absence of for-state data an error. Its datasource alias resolves only
// from the effector configuration: the alerts effector has no template
// registry, so an additional alias of a variables module answers precondition
// unknown_datasource (P-158).
func (q *QueryService) Alerts(ctx context.Context, args AlertsArgs) (map[string]any, *Error) {
	if args.Window.TimeMS == nil {
		return nil, Failure(ClassInvalid, CodeBadArgs)
	}
	if _, ok := args.Matchers["team"]; !ok {
		return nil, Failure(ClassInvalid, CodeMissingMatcher)
	}
	if _, ok := args.Matchers["kubernetes_cluster_name"]; !ok {
		return nil, Failure(ClassInvalid, CodeMissingMatcher)
	}
	uid, failure := q.Grafana.datasource(args.Datasource)
	if failure != nil {
		return nil, failure
	}
	names := make([]string, 0, len(args.Matchers))
	quoted := make(map[string]string, len(args.Matchers))
	for name, value := range args.Matchers {
		literal, failure := QuoteMatcher(name, value)
		if failure != nil {
			return nil, failure
		}
		quoted[name] = literal
		names = append(names, name)
	}
	sort.Strings(names)
	parts := []string{`alertstate="firing"`}
	for _, name := range names {
		parts = append(parts, name+"="+quoted[name])
	}
	selector := strings.Join(parts, ",")
	firing, failure := q.alertSeries(ctx, uid, "ALERTS{"+selector+"}", *args.Window.TimeMS)
	if failure != nil {
		return nil, failure
	}
	if len(firing) == 0 {
		return map[string]any{"outcome": "empty", "alerts": []any{}}, nil
	}
	forState, failure := q.alertSeries(ctx, uid, "ALERTS_FOR_STATE{"+strings.Join(parts[1:], ",")+"}", *args.Window.TimeMS)
	if failure != nil {
		return nil, failure
	}
	states := make(map[string]int64)
	for _, series := range forState {
		if at, ok := sampleMilliseconds(series); ok {
			key := alertKey(series.Metric)
			if old, exists := states[key]; !exists || at < old {
				states[key] = at
			}
		}
	}
	alerts := make([]map[string]any, 0, min(len(firing), 200))
	for i, series := range firing {
		if i == 200 {
			break
		}
		if series.Metric["alertname"] == "" {
			return nil, Failure(ClassTransient, CodeBadAnswer)
		}
		alert := map[string]any{"alertname": series.Metric["alertname"], "labels": series.Metric}
		if at, ok := states[alertKey(series.Metric)]; ok {
			alert["active_since_ms"] = at
		}
		alerts = append(alerts, alert)
	}
	output := map[string]any{"outcome": "ok", "alerts": alerts}
	if len(firing) > 200 {
		output["truncated"] = true
	}
	return CapOutput(output, "alerts", 200)
}
