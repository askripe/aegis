package youtrack

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/store"
)

type preRecord struct {
	V           int                `json:"v"`
	Target      string             `json:"target"`
	Op          string             `json:"op"`
	Issue       string             `json:"issue"`
	Fields      map[string]*string `json:"fields,omitempty"`
	LinkPresent *bool              `json:"link_present,omitempty"`
	Updated     *int64             `json:"updated,omitempty"`
}

func (e *Effector) loadOrCreatePre(ctx context.Context, cmd effector.Command, initial preRecord) (preRecord, store.Entry, *effector.Error) {
	if e.effects == nil {
		return preRecord{}, store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	key := "pre." + cmd.CmdID
	entry, err := e.effects.Get(ctx, key)
	if err == nil {
		var existing preRecord
		if json.Unmarshal(entry.Value, &existing) != nil || existing.V != 1 || existing.Target != cmd.Target || existing.Op != cmd.Op || existing.Issue != cmd.Args["issue"] {
			return preRecord{}, store.Entry{}, failure(effector.ClassTransient, primitive.CodeBadAnswer)
		}
		return existing, entry, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return preRecord{}, store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	initial.V, initial.Target, initial.Op = 1, cmd.Target, cmd.Op
	initial.Issue, _ = cmd.Args["issue"].(string)
	encoded, _ := json.Marshal(initial)
	revision, createErr := e.effects.Create(ctx, key, encoded)
	if createErr == nil {
		entry = store.Entry{Key: key, Value: encoded, Revision: revision, Created: e.now()}
		return initial, entry, nil
	}
	if !errors.Is(createErr, store.ErrExists) {
		return preRecord{}, store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	entry, err = e.effects.Get(ctx, key)
	if err != nil {
		return preRecord{}, store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	var existing preRecord
	if json.Unmarshal(entry.Value, &existing) != nil {
		return preRecord{}, store.Entry{}, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	return existing, entry, nil
}

func fieldArgs(args map[string]any) (map[string]*string, bool) {
	raw, ok := args["fields"].(map[string]any)
	if !ok || len(raw) < 1 || len(raw) > 10 {
		return nil, false
	}
	fields := make(map[string]*string, len(raw))
	for name, value := range raw {
		if value == nil {
			fields[name] = nil
			continue
		}
		text, ok := value.(string)
		if !ok {
			return nil, false
		}
		copy := text
		fields[name] = &copy
	}
	return fields, true
}

func sameValue(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func (e *Effector) validateFields(fields map[string]*string) *effector.Error {
	for name := range fields {
		if name == AegisIDField || !contains(e.cfg.WritableFields, name) {
			return failure(effector.ClassInvalid, primitive.CodeBadField)
		}
	}
	return nil
}

func (e *Effector) updateFields(ctx context.Context, cmd effector.Command) (map[string]any, *effector.Error) {
	issue, _ := cmd.Args["issue"].(string)
	if !primitive.ValidIssue(issue) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	fields, ok := fieldArgs(cmd.Args)
	if !ok {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	if fieldFailure := e.validateFields(fields); fieldFailure != nil {
		return nil, fieldFailure
	}
	return e.writeFields(ctx, cmd, issue, fields, false)
}

func (e *Effector) writeFields(ctx context.Context, cmd effector.Command, issue string, desired map[string]*string, stateOnly bool) (map[string]any, *effector.Error) {
	raw, view, absent, readFailure := e.readIssue(ctx, issue)
	if readFailure != nil {
		return nil, readFailure
	}
	if absent {
		return nil, failure(effector.ClassPrecondition, primitive.CodeIssueNotFound)
	}
	rawValues := make(map[string]*string, len(desired))
	if !stateOnly {
		// YTE-9 compares the fields returned by the pre-read itself. The
		// readable_fields projection only shapes get_issue output (YTE-4).
		for _, field := range raw.CustomFields {
			if _, wanted := desired[field.Name]; !wanted {
				continue
			}
			value, valid := scalarField(field)
			if !valid {
				return nil, failure(effector.ClassTransient, primitive.CodeBadAnswer)
			}
			rawValues[field.Name] = value
		}
	}
	preValues := make(map[string]*string, len(desired))
	for name := range desired {
		if stateOnly {
			preValues[name] = view.State
		} else {
			preValues[name] = rawValues[name]
		}
	}
	pre, _, preFailure := e.loadOrCreatePre(ctx, cmd, preRecord{Fields: preValues})
	if preFailure != nil {
		return nil, preFailure
	}
	needsWrite := make(map[string]*string)
	changed := make([]string, 0)
	for name, wanted := range desired {
		current := rawValues[name]
		if stateOnly {
			current = view.State
		}
		before := pre.Fields[name]
		if !sameValue(current, before) {
			changed = append(changed, name)
		}
		if sameValue(current, wanted) {
			continue
		}
		if !sameValue(current, before) {
			return nil, failure(effector.ClassPrecondition, primitive.CodeConcurrentChange)
		}
		needsWrite[name] = wanted
	}
	sort.Strings(changed)
	if len(needsWrite) == 0 {
		output := map[string]any{"outcome": "ok", "changed": changed, "reused": len(changed) > 0}
		if stateOnly {
			output["changed"] = len(changed) > 0
			output["reused"] = len(changed) > 0
			output["resolved"] = nullable(view.Resolved)
		}
		return output, nil
	}
	customFields := make([]map[string]any, 0, len(needsWrite))
	names := make([]string, 0, len(needsWrite))
	for name := range needsWrite {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		var value any
		if needsWrite[name] != nil {
			value = *needsWrite[name]
		}
		customFields = append(customFields, map[string]any{"name": name, "$type": "SimpleIssueCustomField", "value": value})
	}
	_, writeFailure := e.classified(ctx, http.MethodPost, "/api/issues/"+issue, "/api/issues/{issue}",
		url.Values{"fields": {"id"}}, map[string]any{"customFields": customFields})
	if writeFailure != nil {
		return nil, writeFailure
	}
	if stateOnly {
		resolved, resolvedFailure := e.readResolved(ctx, issue)
		if resolvedFailure != nil {
			return nil, resolvedFailure
		}
		return map[string]any{"outcome": "ok", "changed": true, "reused": false, "resolved": resolved}, nil
	}
	changed = changed[:0]
	for name := range needsWrite {
		changed = append(changed, name)
	}
	sort.Strings(changed)
	return map[string]any{"outcome": "ok", "changed": changed, "reused": false}, nil
}

func (e *Effector) setState(ctx context.Context, cmd effector.Command) (map[string]any, *effector.Error) {
	issue, _ := cmd.Args["issue"].(string)
	state, _ := cmd.Args["state"].(string)
	if !primitive.ValidIssue(issue) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	if !contains(e.cfg.AllowedStates, state) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadState)
	}
	var onlyIf []string
	if raw, present := cmd.Args["only_if"]; present {
		values, ok := raw.([]any)
		if !ok {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		for _, value := range values {
			name, ok := value.(string)
			if !ok {
				return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
			}
			onlyIf = append(onlyIf, name)
		}
	}
	_, view, absent, readFailure := e.readIssue(ctx, issue)
	if readFailure != nil {
		return nil, readFailure
	}
	if absent {
		return nil, failure(effector.ClassPrecondition, primitive.CodeIssueNotFound)
	}
	current := ""
	if view.State != nil {
		current = *view.State
	}
	if current == state {
		return map[string]any{"outcome": "ok", "changed": false, "reused": false, "resolved": nullable(view.Resolved)}, nil
	}
	if onlyIf != nil && !contains(onlyIf, current) {
		err := failure(effector.ClassPrecondition, primitive.CodeStateMismatch)
		err.Message = current
		return nil, e.rememberFailure(cmd.CmdID, err)
	}
	// writeFields reads again deliberately: only_if and the pre-read comparison
	// are evaluated from current state on every attempt, and after a successful
	// write it reads the issue once more for the resolution time below.
	wanted := state
	return e.writeFields(ctx, cmd, issue, map[string]*string{e.cfg.StateField: &wanted}, true)
}

// readResolved reads the issue's resolution time for the set_state result:
// epoch milliseconds, or null while the issue is not resolved. It is read back
// after a successful write so the synthetic resolution of CMD-18 never falls
// back to the publication time (ING-10, D-32).
func (e *Effector) readResolved(ctx context.Context, issue string) (any, *effector.Error) {
	_, view, absent, readFailure := e.readIssue(ctx, issue)
	if readFailure != nil {
		return nil, readFailure
	}
	if absent {
		return nil, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	return nullable(view.Resolved), nil
}

type linkType struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	SourceToTarget string `json:"sourceToTarget"`
	TargetToSource string `json:"targetToSource"`
}

// resolveLinkType finds the configured link type in GET /api/issueLinkTypes.
// The list pages as PRIM-14 pages a YouTrack list ($top=100, $skip by 100, at
// most ten pages, a short page ends it, one read token per later page through
// the page acquirer); only a list read to its end answers bad_link_type, ten
// full pages without the type finish precondition list_truncated (owner
// answer E-70 to blocker F-1039, option (a) of D-202, P-140, F-1040).
func (e *Effector) resolveLinkType(ctx context.Context, name string) (linkType, *effector.Error) {
	e.projectMu.Lock()
	cached, ok := e.linkTypeIDs[name]
	e.projectMu.Unlock()
	if ok {
		return cached, nil
	}
	for page := 0; page < primitive.YouTrackListPages; page++ {
		if page > 0 {
			if acquireFailure := primitive.AcquirePage(ctx); acquireFailure != nil {
				return linkType{}, convertError(acquireFailure)
			}
		}
		response, callFailure := e.classified(ctx, http.MethodGet, "/api/issueLinkTypes", "/api/issueLinkTypes",
			url.Values{"fields": {"id,name,sourceToTarget,targetToSource"}, "$top": {itoa(primitive.YouTrackListPageSize)},
				"$skip": {itoa(page * primitive.YouTrackListPageSize)}}, nil)
		if callFailure != nil {
			return linkType{}, callFailure
		}
		var types []linkType
		if decodeFailure := decodeKnown(response.Body, &types); decodeFailure != nil {
			return linkType{}, decodeFailure
		}
		for _, candidate := range types {
			if candidate.Name != name && candidate.SourceToTarget != name && candidate.TargetToSource != name {
				continue
			}
			e.projectMu.Lock()
			e.linkTypeIDs[name] = candidate
			e.projectMu.Unlock()
			return candidate, nil
		}
		if len(types) < primitive.YouTrackListPageSize {
			return linkType{}, failure(effector.ClassInvalid, primitive.CodeBadLinkType)
		}
	}
	return linkType{}, failure(effector.ClassPrecondition, primitive.CodeListTruncated)
}

func linkMatches(view issueView, wanted linkType, name, direction, other string) bool {
	for _, link := range view.Links {
		if link.Issue != other {
			continue
		}
		if link.Type != wanted.Name && link.Type != wanted.SourceToTarget && link.Type != wanted.TargetToSource && link.Type != name {
			continue
		}
		if direction == "both" || link.Direction == direction {
			return true
		}
	}
	return false
}

func (e *Effector) linkIssues(ctx context.Context, cmd effector.Command) (map[string]any, *effector.Error) {
	issue, _ := cmd.Args["issue"].(string)
	other, _ := cmd.Args["other"].(string)
	name, _ := cmd.Args["link_type"].(string)
	direction, _ := cmd.Args["direction"].(string)
	if !primitive.ValidIssue(issue) || !primitive.ValidIssue(other) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	if !contains(e.cfg.AllowedLinkTypes, name) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadLinkType)
	}
	if direction != "" && direction != "outward" && direction != "inward" && direction != "both" {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	_, view, absent, readFailure := e.readIssue(ctx, issue)
	if readFailure != nil {
		return nil, readFailure
	}
	if absent {
		return nil, failure(effector.ClassPrecondition, primitive.CodeIssueNotFound)
	}
	wanted, resolveFailure := e.resolveLinkType(ctx, name)
	if resolveFailure != nil {
		return nil, resolveFailure
	}
	if direction == "" {
		switch {
		case name == wanted.SourceToTarget && name != wanted.TargetToSource:
			direction = "outward"
		case name == wanted.TargetToSource && name != wanted.SourceToTarget:
			direction = "inward"
		default:
			// A type name, or a directed name shared by both directions, does not
			// authorize the effector to choose a direction on the caller's behalf.
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
	}
	present := linkMatches(view, wanted, name, direction, other)
	presentBefore := present
	pre, _, preFailure := e.loadOrCreatePre(ctx, cmd, preRecord{LinkPresent: &presentBefore})
	if preFailure != nil {
		return nil, preFailure
	}
	if present {
		changed := pre.LinkPresent != nil && !*pre.LinkPresent
		return map[string]any{"outcome": "ok", "changed": changed, "reused": changed}, nil
	}
	if pre.LinkPresent != nil && *pre.LinkPresent {
		return nil, failure(effector.ClassPrecondition, primitive.CodeConcurrentChange)
	}
	suffix := "s"
	if direction == "inward" {
		suffix = "t"
	}
	response, callFailure := e.do(ctx, http.MethodPost, "/api/issues/"+issue+"/links/"+wanted.ID+suffix+"/issues",
		"/api/issues/{issue}/links/{typeId}/issues", url.Values{"fields": {"id"}}, map[string]any{"idReadable": other})
	if callFailure != nil {
		return nil, callFailure
	}
	if response.Status == http.StatusNotFound {
		return nil, failure(effector.ClassPrecondition, primitive.CodeIssueNotFound)
	}
	if httpFailure := primitive.ClassifyHTTP(response, http.MethodPost, "/api/issues/{issue}/links/{typeId}/issues", e.now()); httpFailure != nil {
		return nil, convertError(httpFailure)
	}
	return map[string]any{"outcome": "ok", "changed": true, "reused": false}, nil
}
