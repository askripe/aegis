package main

import (
	"context"
	"reflect"
	"sort"
	"testing"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

func requireManifestErrorPairs(t *testing.T, actual []effector.ErrorDescriptor, expected ...string) {
	t.Helper()
	actualPairs := make([]string, 0, len(actual))
	seen := make(map[string]bool, len(actual))
	for _, descriptor := range actual {
		pair := string(descriptor.Class) + "/" + descriptor.Code
		if seen[pair] {
			t.Fatalf("duplicate manifest error %s in %+v", pair, actual)
		}
		seen[pair] = true
		actualPairs = append(actualPairs, pair)
	}
	expectedSet := make(map[string]bool, len(expected))
	for _, pair := range expected {
		if expectedSet[pair] {
			t.Fatalf("duplicate expected error %s", pair)
		}
		expectedSet[pair] = true
	}
	sort.Strings(actualPairs)
	sortedExpected := append([]string(nil), expected...)
	sort.Strings(sortedExpected)
	if !reflect.DeepEqual(actualPairs, sortedExpected) {
		t.Fatalf("manifest errors mismatch\nactual:   %v\nexpected: %v", actualPairs, sortedExpected)
	}
}

func processorManifestErrorPairs(class effector.OperationClass) []string {
	pairs := []string{
		"invalid/args_schema", "invalid/depth_exceeded", "invalid/invalid_envelope", "invalid/unknown_operation",
		"timeout/timeout", "expired/expired", "expired/cancelled", "exhausted/delivery_exhausted",
		"limit/too_large", "permanent/operation_failed",
	}
	if class != effector.Read {
		pairs = append(pairs, "permanent/write_not_confirmed")
	}
	return pairs
}

func grafanaManifestErrorPairs(target, name string) []string {
	pairs := processorManifestErrorPairs(effector.Read)
	pairs = append(pairs,
		"transient/bad_answer", "transient/connect", "transient/http_5xx", "transient/rate_limited",
		"unauthorized/http_401", "unauthorized/http_403", "unauthorized/redirect", "permanent/http_4xx",
		"expired/wait_exceeds_deadline",
	)
	template := func() {
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_matcher", "invalid/unknown_template", "invalid/template_kind_mismatch",
			"invalid/datasource_mismatch", "invalid/placeholder_mismatch", "precondition/unknown_datasource",
			"precondition/unsupported_datasource", "permanent/bad_query",
		)
	}
	switch target {
	case "grafana":
		switch name {
		case "search":
			pairs = append(pairs, "invalid/bad_args", "invalid/bad_limit", "invalid/bad_uid", "precondition/unsupported_api")
		case "dashboard":
			pairs = append(pairs, "invalid/bad_args", "invalid/bad_uid", "precondition/unsupported_schema")
		case "render_panel":
			pairs = append(pairs,
				"invalid/bad_args", "invalid/bad_uid", "invalid/bad_panel_id", "invalid/bad_window",
				"invalid/bad_vars", "invalid/bad_blob", "precondition/renderer_unavailable",
			)
		}
	case "metrics":
		template()
		if name == "query_range" {
			pairs = append(pairs, "invalid/bad_window", "invalid/bad_step")
		}
	case "logs":
		template()
		pairs = append(pairs, "invalid/bad_limit", "invalid/bad_window")
	case "alerts":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_matcher", "invalid/missing_matcher",
			"precondition/unknown_datasource", "precondition/unsupported_datasource", "permanent/bad_query",
		)
	}
	return pairs
}

func TestGrafanaManifestErrorsExactPerOperation(t *testing.T) {
	for _, target := range []string{"grafana", "metrics", "logs", "alerts"} {
		for name, operation := range grafanaOperations(target) {
			t.Run(target+"."+name, func(t *testing.T) {
				requireManifestErrorPairs(t, operation.Errors, grafanaManifestErrorPairs(target, name)...)
			})
		}
	}
}

func TestGrafanaRepresentativeFailuresAreDeclared(t *testing.T) {
	gates := primitive.NewGateSet()
	gates.Set("render_panel", "closed", primitive.CodeRendererUnavailable)
	grafanaService := &primitive.GrafanaService{Gates: gates}
	datasources := map[string]string{"main": "ds-uid"}
	queryService := &primitive.QueryService{
		Grafana:   &primitive.GrafanaService{Datasources: datasources},
		Templates: primitive.NewTemplateRegistry(datasources),
	}
	instant := map[string]any{"time_ms": 0}
	ranged := map[string]any{"start_ms": 0, "end_ms": 1000, "step_s": 1.0}
	queryArgs := func(window map[string]any) map[string]any {
		return map[string]any{"template_id": "missing", "matchers": map[string]any{}, "params": map[string]any{}, "datasource": "main", "window": window}
	}
	tests := []struct {
		target, name, want string
		owner              *grafanaTarget
		args               map[string]any
	}{
		{target: "grafana", name: "search", want: "invalid/bad_args", owner: &grafanaTarget{target: "grafana", service: grafanaService}, args: map[string]any{"unknown": true}},
		{target: "grafana", name: "dashboard", want: "invalid/bad_args", owner: &grafanaTarget{target: "grafana", service: grafanaService}, args: map[string]any{"unknown": true}},
		{target: "grafana", name: "render_panel", want: "precondition/renderer_unavailable", owner: &grafanaTarget{target: "grafana", service: grafanaService}, args: map[string]any{
			"uid": "dashboard", "panel_id": 1, "from_ms": 0, "to_ms": 1000, "vars": map[string]any{}, "size": "s", "theme": "light",
		}},
		{target: "metrics", name: "query", want: "invalid/unknown_template", owner: &grafanaTarget{target: "metrics", query: queryService}, args: queryArgs(instant)},
		{target: "metrics", name: "query_range", want: "invalid/unknown_template", owner: &grafanaTarget{target: "metrics", query: queryService}, args: queryArgs(ranged)},
		{target: "logs", name: "query_range", want: "invalid/unknown_template", owner: &grafanaTarget{target: "logs", query: queryService}, args: func() map[string]any {
			args := queryArgs(ranged)
			args["limit"], args["direction"] = 100, "backward"
			return args
		}()},
		{target: "alerts", name: "snapshot", want: "invalid/missing_matcher", owner: &grafanaTarget{target: "alerts", query: queryService}, args: map[string]any{
			"matchers": map[string]any{}, "datasource": "main", "window": map[string]any{"time_ms": 0},
		}},
	}
	for _, test := range tests {
		t.Run(test.target+"."+test.name, func(t *testing.T) {
			operation := &grafanaOperation{owner: test.owner, name: test.name}
			_, primitiveFailure := operation.execute(context.Background(), effector.Request{Command: effector.Command{Args: test.args}})
			failure := convertPrimitiveError(primitiveFailure)
			if failure == nil || string(failure.Class)+"/"+failure.Code != test.want {
				t.Fatalf("returned failure = %+v, want %s", failure, test.want)
			}
			pair := string(failure.Class) + "/" + failure.Code
			for _, descriptor := range grafanaOperations(test.target)[test.name].Errors {
				if string(descriptor.Class)+"/"+descriptor.Code == pair {
					return
				}
			}
			t.Fatalf("returned failure %s is not declared", pair)
		})
	}
}
