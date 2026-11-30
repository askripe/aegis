package youtrack

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

type searchFilter struct {
	Project       string
	OwnOnly       bool
	Resolved      *bool
	UpdatedSince  string
	SummaryPrefix string
}

func optionalString(args map[string]any, name string) (string, bool) {
	value, present := args[name]
	if !present || value == nil {
		return "", false
	}
	text, ok := value.(string)
	if !ok {
		return "", false
	}
	return text, true
}

func stringArgumentsValid(args map[string]any, names ...string) bool {
	for _, name := range names {
		value, present := args[name]
		if !present {
			continue
		}
		if _, ok := value.(string); !ok {
			return false
		}
	}
	return true
}

func nullable[T any](value *T) any {
	if value == nil {
		return nil
	}
	return *value
}

func (e *Effector) getIssue(ctx context.Context, args map[string]any) (map[string]any, *effector.Error) {
	issue, _ := args["issue"].(string)
	_, view, absent, readFailure := e.readIssue(ctx, issue)
	if readFailure != nil {
		return nil, readFailure
	}
	if absent {
		return map[string]any{"outcome": "not_found"}, nil
	}
	output := map[string]any{"outcome": "ok", "issue": view.Issue, "id": view.ID, "summary": view.Summary,
		"resolved": nullable(view.Resolved), "state": nullable(view.State), "fields": view.Fields, "links": view.Links,
		"reporter_own": view.ReporterOwn, "marker": view.Marker}
	return boundedOutput(output, "links")
}

func parseResolved(value any) (*bool, bool) {
	if value == nil {
		return nil, true
	}
	resolved, ok := value.(bool)
	if !ok {
		return nil, false
	}
	return &resolved, true
}

func (e *Effector) searchIssues(ctx context.Context, args map[string]any) (map[string]any, *effector.Error) {
	marker, hasMarker := args["marker"].(string)
	_, filterPresent := args["filter"]
	for key := range args {
		if key == "limit" || (hasMarker && (key == "marker" || key == "project")) || (!hasMarker && key == "filter") {
			continue
		}
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	if hasMarker == filterPresent || (hasMarker && !validIssueMarker(marker)) || (hasMarker && !stringArgumentsValid(args, "project")) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	limit := 100
	if raw, present := args["limit"]; present {
		// The command codec decodes args with UseNumber, so a limit that
		// arrived on the wire is a json.Number; programmatic args carry float64.
		var number float64
		ok := false
		switch typed := raw.(type) {
		case float64:
			number, ok = typed, true
		case json.Number:
			parsed, err := typed.Float64()
			number, ok = parsed, err == nil
		}
		if !ok || number != float64(int(number)) || int(number) < 1 || int(number) > 500 {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadLimit)
		}
		limit = int(number)
	}
	var filter searchFilter
	project := ""
	if hasMarker {
		project, _ = optionalString(args, "project")
		if project != "" && !primitive.ValidProject(project) {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadProject)
		}
	} else {
		rawFilter, ok := args["filter"].(map[string]any)
		if !ok {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		for key := range rawFilter {
			switch key {
			case "project", "own_only", "resolved", "updated_since", "summary_prefix":
			default:
				return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
			}
		}
		if !stringArgumentsValid(rawFilter, "project", "updated_since", "summary_prefix") {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		filter.Project, _ = optionalString(rawFilter, "project")
		if filter.Project != "" && !primitive.ValidProject(filter.Project) {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadProject)
		}
		if raw, present := rawFilter["own_only"]; present {
			ownOnly, ok := raw.(bool)
			if !ok {
				return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
			}
			filter.OwnOnly = ownOnly
		}
		if raw, present := rawFilter["resolved"]; present {
			resolved, ok := parseResolved(raw)
			if !ok || resolved == nil {
				return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
			}
			filter.Resolved = resolved
		}
		filter.UpdatedSince, _ = optionalString(rawFilter, "updated_since")
		if filter.UpdatedSince != "" {
			if _, err := time.Parse("2006-01-02", filter.UpdatedSince); err != nil {
				return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
			}
		}
		filter.SummaryPrefix, _ = optionalString(rawFilter, "summary_prefix")
		if filter.SummaryPrefix != "" && !summaryPrefixPattern.MatchString(filter.SummaryPrefix) {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
	}
	login, loginFailure := e.OwnLogin(ctx)
	if loginFailure != nil {
		return nil, loginFailure
	}
	query := e.searchQuery(marker, project, filter, hasMarker)
	items := make([]map[string]any, 0, limit)
	matches := make([]map[string]any, 0)
	ignored := 0
	seen := 0
	truncated := false
	for page := 0; page < 5 && ((!hasMarker && len(items) < limit) || (hasMarker && seen < limit)); page++ {
		if page > 0 {
			if acquireFailure := primitive.AcquirePage(ctx); acquireFailure != nil {
				return nil, convertError(acquireFailure)
			}
		}
		response, callFailure := e.classified(ctx, http.MethodGet, "/api/issues", "/api/issues", url.Values{
			"query": {query}, "fields": {searchFields}, "$top": {"100"}, "$skip": {itoa(page * 100)}}, nil)
		if callFailure != nil {
			return nil, callFailure
		}
		var raw []rawIssue
		if decodeFailure := decodeKnown(response.Body, &raw); decodeFailure != nil {
			return nil, decodeFailure
		}
		if len(raw) == 100 && page == 4 {
			truncated = true
		}
		seen += len(raw)
		for _, rawItem := range raw {
			view, viewFailure := e.projectIssue(rawItem, login)
			if viewFailure != nil {
				return nil, viewFailure
			}
			ownMarker, _ := view.Marker.(string)
			item := map[string]any{"issue": view.Issue, "id": view.ID, "summary": view.Summary, "created": view.Created,
				"resolved": nullable(view.Resolved), "own": view.ReporterOwn, "marker": view.Marker}
			if hasMarker {
				if view.ReporterOwn && ownMarker == marker {
					matches = append(matches, item)
				} else {
					ignored++
				}
				continue
			}
			if len(items) < limit {
				items = append(items, item)
			}
		}
		if len(raw) < 100 {
			break
		}
	}
	if hasMarker {
		// Search results are ordered by creation before the caller selects the
		// oldest create match.
		sort.SliceStable(matches, func(i, j int) bool {
			left, _ := matches[i]["created"].(int64)
			right, _ := matches[j]["created"].(int64)
			return left < right
		})
		if len(matches) > limit {
			matches = matches[:limit]
			truncated = true
		}
		outcome := "ok"
		if len(matches) == 0 {
			outcome = "empty"
		}
		output := map[string]any{"outcome": outcome, "matches": matches, "ignored": ignored, "truncated": truncated}
		return boundedOutput(output, "matches")
	}
	outcome := "ok"
	if len(items) == 0 {
		outcome = "empty"
	}
	return boundedOutput(map[string]any{"outcome": outcome, "items": items, "truncated": truncated}, "items")
}

func (e *Effector) searchQuery(marker, project string, filter searchFilter, markerSearch bool) string {
	if markerSearch {
		// YTE-5: the given project together with every configured project,
		// so an issue moved to another configured project is still found.
		projects := make([]string, 0, len(e.cfg.Projects)+1)
		if project != "" {
			projects = append(projects, project)
		}
		for _, configured := range e.cfg.Projects {
			if !contains(projects, configured) {
				projects = append(projects, configured)
			}
		}
		parts := make([]string, 0, 2)
		if len(projects) == 1 {
			parts = append(parts, "project: "+projects[0])
		} else if len(projects) > 1 {
			parts = append(parts, "project: {"+strings.Join(projects, ", ")+"}")
		}
		parts = append(parts, AegisIDField+": "+marker)
		return strings.Join(parts, " ")
	}
	parts := make([]string, 0, 5)
	if filter.Project != "" {
		parts = append(parts, "project: "+filter.Project)
	}
	if filter.OwnOnly {
		parts = append(parts, "reporter: me")
	}
	if filter.Resolved != nil {
		if *filter.Resolved {
			parts = append(parts, "#Resolved")
		} else {
			parts = append(parts, "#Unresolved")
		}
	}
	if filter.UpdatedSince != "" {
		parts = append(parts, "updated: "+filter.UpdatedSince+" .. Today")
	}
	if filter.SummaryPrefix != "" {
		parts = append(parts, "summary: \""+filter.SummaryPrefix+"\"")
	}
	return strings.Join(parts, " ")
}
