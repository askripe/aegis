package youtrack

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/store"
)

type createArgs struct {
	Project     string
	Summary     string
	Description string
	Marker      string
	Fields      map[string]*string
	Tags        []string
}

type issueRef struct {
	Issue string `json:"issue"`
	ID    string `json:"id"`
}

type createIntent struct {
	V         int       `json:"v"`
	Marker    string    `json:"marker"`
	CmdID     string    `json:"cmd_id"`
	Project   string    `json:"project"`
	CreatedAt string    `json:"created_at"`
	Issue     *issueRef `json:"issue"`
	Misses    int       `json:"misses,omitempty"`
}

func markerHash(marker string) string {
	sum := sha256.Sum256([]byte(marker))
	return hex.EncodeToString(sum[:])[:40]
}

func intentKey(marker string) string { return "mark." + markerHash(marker) }

func parseCreateArgs(args map[string]any) (createArgs, *effector.Error) {
	var parsed createArgs
	parsed.Project, _ = args["project"].(string)
	parsed.Summary, _ = args["summary"].(string)
	parsed.Description, _ = args["description"].(string)
	parsed.Marker, _ = args["marker"].(string)
	if !primitive.ValidProject(parsed.Project) {
		return parsed, failure(effector.ClassInvalid, primitive.CodeBadProject)
	}
	if !utf8.ValidString(parsed.Summary) || utf8.RuneCountInString(parsed.Summary) < 1 || utf8.RuneCountInString(parsed.Summary) > 255 || strings.ContainsAny(parsed.Summary, "\r\n") {
		return parsed, failure(effector.ClassInvalid, primitive.CodeBadSummary)
	}
	if textFailure := validateText(parsed.Description, 32<<10); textFailure != nil {
		return parsed, textFailure
	}
	if !validIssueMarker(parsed.Marker) {
		return parsed, failure(effector.ClassInvalid, primitive.CodeBadMarker)
	}
	if raw, present := args["fields"]; present {
		// YTE-8 makes fields optional: an empty map requests no custom field
		// beyond the Aegis ID marker (only update_fields requires 1…10, YTE-9).
		if object, ok := raw.(map[string]any); ok && len(object) == 0 {
			parsed.Fields = map[string]*string{}
		} else {
			fields, ok := fieldArgs(map[string]any{"fields": raw})
			if !ok {
				return parsed, failure(effector.ClassInvalid, primitive.CodeBadField)
			}
			parsed.Fields = fields
		}
	}
	if raw, present := args["tags"]; present {
		values, ok := raw.([]any)
		if !ok || len(values) > 5 {
			return parsed, failure(effector.ClassInvalid, primitive.CodeBadTag)
		}
		for _, rawTag := range values {
			tag, ok := rawTag.(string)
			if !ok || tag == "" {
				return parsed, failure(effector.ClassInvalid, primitive.CodeBadTag)
			}
			parsed.Tags = append(parsed.Tags, tag)
		}
	}
	return parsed, nil
}

func (e *Effector) validateCreate(args createArgs) *effector.Error {
	if len(e.cfg.Projects) > 0 && !contains(e.cfg.Projects, args.Project) {
		return failure(effector.ClassInvalid, primitive.CodeBadProject)
	}
	if fieldFailure := e.validateFields(args.Fields); fieldFailure != nil {
		return fieldFailure
	}
	for _, tag := range args.Tags {
		if !contains(e.cfg.AllowedTags, tag) {
			return failure(effector.ClassInvalid, primitive.CodeBadTag)
		}
	}
	return nil
}

func (e *Effector) checkCreateGate(ctx context.Context, project string) *effector.Error {
	e.manifestMu.RLock()
	known, open := e.gateKnown, e.gateOpen
	e.manifestMu.RUnlock()
	if known && !open {
		return failure(effector.ClassPrecondition, primitive.CodeCreateGateClosed)
	}
	e.projectMu.Lock()
	gate, cached := e.projectGates[project]
	e.projectMu.Unlock()
	if cached && e.now().Before(gate.expires) {
		if !gate.open {
			return failure(effector.ClassPrecondition, primitive.CodeCreateGateClosed)
		}
		return nil
	}
	attached, checkFailure := e.legacy.CheckAegisID(ctx, project)
	if checkFailure != nil {
		// A failed probe never changes a previously open gate. Without a cached
		// answer the safe create state is unknown/transient, not closed.
		if cached && gate.open {
			return nil
		}
		return convertError(checkFailure)
	}
	e.projectMu.Lock()
	e.projectGates[project] = projectGate{open: attached, expires: e.now().Add(e.cfg.PreflightInterval)}
	e.projectMu.Unlock()
	if !attached {
		return failure(effector.ClassPrecondition, primitive.CodeCreateGateClosed)
	}
	return nil
}

func (e *Effector) projectID(ctx context.Context, project string) (string, *effector.Error) {
	e.projectMu.Lock()
	id := e.projectIDs[project]
	e.projectMu.Unlock()
	if id != "" {
		return id, nil
	}
	response, callFailure := e.classified(ctx, http.MethodGet, "/api/admin/projects/"+project,
		"/api/admin/projects/{id}", url.Values{"fields": {"id"}}, nil)
	if callFailure != nil {
		return "", callFailure
	}
	var answer struct {
		ID string `json:"id"`
	}
	if decodeFailure := decodeKnown(response.Body, &answer); decodeFailure != nil || answer.ID == "" {
		return "", failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	e.projectMu.Lock()
	e.projectIDs[project] = answer.ID
	e.projectMu.Unlock()
	return answer.ID, nil
}

func encodeIntent(intent createIntent) []byte {
	encoded, _ := json.Marshal(intent)
	return encoded
}

func decodeIntent(entry store.Entry) (createIntent, bool) {
	var intent createIntent
	if json.Unmarshal(entry.Value, &intent) != nil || intent.V != 1 || !validIssueMarker(intent.Marker) || intent.CmdID == "" || !primitive.ValidProject(intent.Project) {
		return createIntent{}, false
	}
	return intent, true
}

func (e *Effector) getIntent(ctx context.Context, marker string) (createIntent, store.Entry, bool, *effector.Error) {
	if e.effects == nil {
		return createIntent{}, store.Entry{}, false, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	entry, err := e.effects.Get(ctx, intentKey(marker))
	if errors.Is(err, store.ErrNotFound) {
		return createIntent{}, store.Entry{}, false, nil
	}
	if err != nil {
		return createIntent{}, store.Entry{}, false, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	intent, ok := decodeIntent(entry)
	if !ok {
		return createIntent{}, store.Entry{}, false, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	return intent, entry, true, nil
}

func (e *Effector) saveIntent(ctx context.Context, intent createIntent, entry store.Entry) (store.Entry, *effector.Error) {
	encoded := encodeIntent(intent)
	revision, err := e.effects.Update(ctx, intentKey(intent.Marker), encoded, entry.Revision)
	if err != nil {
		return store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	stored, err := e.effects.Get(ctx, intentKey(intent.Marker))
	if err != nil || stored.Revision != revision {
		return store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	return stored, nil
}

func (e *Effector) acquireIntent(ctx context.Context, cmd effector.Command, args createArgs) (createIntent, store.Entry, *effector.Error) {
	intent, entry, found, getFailure := e.getIntent(ctx, args.Marker)
	if getFailure != nil {
		return intent, entry, getFailure
	}
	if !found {
		intent = createIntent{V: 1, Marker: args.Marker, CmdID: cmd.CmdID, Project: args.Project,
			CreatedAt: e.nowUTC().Format("2006-01-02T15:04:05.000Z")}
		encoded := encodeIntent(intent)
		_, err := e.effects.Create(ctx, intentKey(args.Marker), encoded)
		if err == nil {
			_, storedEntry, storedFound, getFailure := e.getIntent(ctx, args.Marker)
			if getFailure != nil || !storedFound {
				return intent, store.Entry{}, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
			}
			return intent, storedEntry, nil
		}
		if !errors.Is(err, store.ErrExists) {
			return intent, entry, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
		}
		intent, entry, found, getFailure = e.getIntent(ctx, args.Marker)
		if getFailure != nil || !found {
			return intent, entry, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
		}
	}
	if intent.Issue != nil && intent.CmdID != cmd.CmdID {
		return intent, entry, nil
	}
	if intent.CmdID == cmd.CmdID {
		return intent, entry, nil
	}
	// Another command owns a pending intent. A live owner's sent record governs
	// reconciliation; an owner that has finished, or an unsent orphan older than
	// 30 seconds, is taken over.
	state, stateFailure := e.intentOwnerState(ctx, intent, entry)
	if stateFailure != nil {
		return intent, entry, stateFailure
	}
	switch state {
	case ownerLive:
		return intent, entry, nil
	case ownerYoungOrphan:
		err := failure(effector.ClassTransient, primitive.CodeLockBusy)
		err.Defer = true
		err.RetryAfter = 2 * time.Second
		return intent, entry, err
	}
	return e.takeOverIntent(ctx, cmd, intent, entry)
}

type intentOwner int

const (
	ownerLive intentOwner = iota
	ownerYoungOrphan
	ownerClaimable
)

// intentOwnerState judges the command that owns an intent without an issue
// (F-943, F-944). An owner whose done.<owner> exists has finished, even with
// its sent.<owner> kept after write_not_confirmed (YTE-8): a later command
// with the marker searches and creates as the new owner (YTE-8, YTE-22,
// TKM-15). An owner with sent.<owner> and no done is live. Without
// sent.<owner> the intent is an orphan, taken over only after 30 seconds of
// its revision's server time (STR-5); created_at is never a liveness clock.
func (e *Effector) intentOwnerState(ctx context.Context, intent createIntent, entry store.Entry) (intentOwner, *effector.Error) {
	if _, doneErr := e.effects.Get(ctx, "done."+intent.CmdID); doneErr == nil {
		return ownerClaimable, nil
	} else if !errors.Is(doneErr, store.ErrNotFound) {
		return ownerLive, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	_, sentErr := e.effects.Get(ctx, "sent."+intent.CmdID)
	if sentErr == nil {
		return ownerLive, nil
	}
	if !errors.Is(sentErr, store.ErrNotFound) {
		return ownerLive, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	if entry.Created.IsZero() || e.serverNow().Sub(entry.Created) <= 30*time.Second {
		return ownerYoungOrphan, nil
	}
	return ownerClaimable, nil
}

// takeOverIntent makes cmd the owner of the intent by a revision-conditioned
// update with a fresh miss count; the caller continues with YTE-7 step 3.
func (e *Effector) takeOverIntent(ctx context.Context, cmd effector.Command, intent createIntent, entry store.Entry) (createIntent, store.Entry, *effector.Error) {
	intent.CmdID = cmd.CmdID
	intent.CreatedAt = e.nowUTC().Format("2006-01-02T15:04:05.000Z")
	intent.Misses = 0
	entry, saveFailure := e.saveIntent(ctx, intent, entry)
	return intent, entry, saveFailure
}

func (e *Effector) createSearch(ctx context.Context, project, marker string) ([]issueRef, bool, *effector.Error) {
	output, searchFailure := e.searchIssues(ctx, map[string]any{"marker": marker, "project": project, "limit": float64(500)})
	if searchFailure != nil {
		return nil, false, searchFailure
	}
	truncated, _ := output["truncated"].(bool)
	if truncated {
		return nil, true, nil
	}
	rawMatches, _ := output["matches"].([]map[string]any)
	matches := make([]issueRef, 0, len(rawMatches))
	for _, match := range rawMatches {
		issue, _ := match["issue"].(string)
		id, _ := match["id"].(string)
		if issue != "" {
			matches = append(matches, issueRef{Issue: issue, ID: id})
		}
	}
	return matches, false, nil
}

func createOutput(matches []issueRef, reused bool) map[string]any {
	duplicates := make([]string, 0)
	if len(matches) > 1 {
		for _, duplicate := range matches[1:] {
			duplicates = append(duplicates, duplicate.Issue)
		}
	}
	output := map[string]any{"outcome": "ok", "issue": "", "id": "", "reused": reused, "duplicates": duplicates}
	if len(matches) > 0 {
		output["issue"] = matches[0].Issue
		output["id"] = matches[0].ID
	}
	return output
}

func (e *Effector) recordDuplicates(output map[string]any, marker string) {
	duplicates, _ := output["duplicates"].([]string)
	if len(duplicates) == 0 {
		return
	}
	e.log.Warn("duplicate_issues", "issues", duplicates, "marker_hash", markerHash(marker))
	if e.metrics != nil {
		e.metrics.IncDuplicateIssues("youtrack", "create_issue")
	}
}

func (e *Effector) finishFoundCreate(ctx context.Context, intent createIntent, entry store.Entry, matches []issueRef) (map[string]any, *effector.Error) {
	if len(matches) == 0 {
		return nil, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	oldest := matches[0]
	intent.Issue = &oldest
	intent.Misses = 0
	_, _ = e.saveIntent(ctx, intent, entry) // best effort after the external read
	output := createOutput(matches, true)
	e.recordDuplicates(output, intent.Marker)
	return output, nil
}

type createPlanKey struct{}

type createPlan struct {
	intent                 createIntent
	entry                  store.Entry
	matches                []issueRef
	searched               bool
	wait                   time.Duration
	reconcileAfterDeadline bool
}

func (e *Effector) createIssue(ctx context.Context, request effector.Request, args createArgs) (map[string]any, *effector.Error) {
	var intent createIntent
	var entry store.Entry
	var matches []issueRef
	searched := false
	plan, hasPlan := ctx.Value(createPlanKey{}).(createPlan)
	if hasPlan && !request.Repeat {
		intent, entry, matches, searched = plan.intent, plan.entry, plan.matches, plan.searched
	} else {
		var intentFailure *effector.Error
		intent, entry, intentFailure = e.acquireIntent(ctx, request.Command, args)
		if intentFailure != nil {
			return nil, intentFailure
		}
	}
	if intent.CmdID != request.Command.CmdID {
		if intent.Issue != nil {
			return createOutput([]issueRef{*intent.Issue}, true), nil
		}
		if searched && len(matches) > 0 {
			return e.finishFoundCreate(ctx, intent, entry, matches)
		}
		// The other command owns the only permitted in-flight create. This
		// delivery remains open and reconciles by the shared marker later.
		return nil, failure(effector.ClassTransient, primitive.CodeLockBusy)
	}
	if !request.Repeat && !searched {
		var truncated bool
		var searchFailure *effector.Error
		matches, truncated, searchFailure = e.createSearch(ctx, args.Project, args.Marker)
		if searchFailure != nil {
			return nil, searchFailure
		}
		if truncated {
			return nil, failure(effector.ClassTransient, primitive.CodeListTruncated)
		}
		searched = true
	}
	if searched && len(matches) > 0 {
		return e.finishFoundCreate(ctx, intent, entry, matches)
	}
	projectID, projectFailure := e.projectID(ctx, args.Project)
	if projectFailure != nil {
		return nil, projectFailure
	}
	customFields := make([]map[string]any, 0, len(args.Fields)+1)
	names := make([]string, 0, len(args.Fields))
	for name := range args.Fields {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		var value any
		if args.Fields[name] != nil {
			value = *args.Fields[name]
		}
		customFields = append(customFields, map[string]any{"name": name, "$type": "SimpleIssueCustomField", "value": value})
	}
	customFields = append(customFields, map[string]any{"name": AegisIDField, "$type": "SimpleIssueCustomField", "value": args.Marker})
	tags := make([]map[string]string, 0, len(args.Tags))
	for _, tag := range args.Tags {
		tags = append(tags, map[string]string{"name": tag})
	}
	body := map[string]any{"project": map[string]any{"id": projectID}, "summary": args.Summary,
		"description": args.Description, "customFields": customFields}
	if len(tags) > 0 {
		body["tags"] = tags
	}
	response, writeFailure := e.do(ctx, http.MethodPost, "/api/issues", "/api/issues", url.Values{"fields": {"id,idReadable"}}, body)
	if writeFailure != nil {
		return nil, writeFailure
	}
	if httpFailure := primitive.ClassifyHTTP(response, http.MethodPost, "/api/issues", e.now()); httpFailure != nil {
		converted := convertError(httpFailure)
		converted.Definite = response.Status >= 400 && response.Status < 500
		if converted.Definite {
			// A repeat 429 restores sent and defers in the common processor, so
			// its intent must survive too. Other definite rejections remove both.
			if !request.Repeat || response.Status != http.StatusTooManyRequests {
				_ = e.effects.Delete(context.WithoutCancel(ctx), intentKey(args.Marker), entry.Revision)
			}
		}
		return nil, converted
	}
	var created struct {
		ID         string `json:"id"`
		IDReadable string `json:"idReadable"`
	}
	if decodeFailure := decodeKnown(response.Body, &created); decodeFailure != nil || created.IDReadable == "" || created.ID == "" {
		return nil, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	ref := issueRef{Issue: created.IDReadable, ID: created.ID}
	intent.Issue = &ref
	intent.Misses = 0
	_, _ = e.saveIntent(context.WithoutCancel(ctx), intent, entry)
	return createOutput([]issueRef{ref}, false), nil
}

func (e *Effector) reconcileCreate(ctx context.Context, request effector.Request) effector.ReconcileResult {
	marker := request.Identity.Marker
	project := request.Identity.Project
	intent, entry, found, intentFailure := e.getIntent(ctx, marker)
	if intentFailure != nil {
		return effector.ReconcileResult{Failure: intentFailure}
	}
	if !found {
		intent = createIntent{V: 1, Marker: marker, CmdID: request.Command.CmdID, Project: project,
			CreatedAt: e.nowUTC().Format("2006-01-02T15:04:05.000Z")}
		encoded := encodeIntent(intent)
		revision, err := e.effects.Create(ctx, intentKey(marker), encoded)
		if err != nil {
			return effector.ReconcileResult{Failure: failure(effector.ClassTransient, effector.CodeStoreUnavailable)}
		}
		entry = store.Entry{Key: intentKey(marker), Value: encoded, Revision: revision}
	}
	matches, truncated, searchFailure := e.createSearch(ctx, project, marker)
	if searchFailure != nil {
		return effector.ReconcileResult{Failure: searchFailure}
	}
	if truncated {
		return effector.ReconcileResult{Failure: failure(effector.ClassTransient, primitive.CodeListTruncated)}
	}
	if len(matches) > 0 {
		output, outputFailure := e.finishFoundCreate(ctx, intent, entry, matches)
		return effector.ReconcileResult{Found: outputFailure == nil, Output: output, Failure: outputFailure}
	}
	if intent.CmdID != request.Command.CmdID {
		// A second command attached to a live owner's intent never gets an
		// independent repeat budget or advances the owner's two-miss state.
		// An owner that has finished is taken over (F-943, F-944).
		state, stateFailure := e.intentOwnerState(ctx, intent, entry)
		if stateFailure != nil {
			return effector.ReconcileResult{Failure: stateFailure}
		}
		if state != ownerClaimable {
			return effector.ReconcileResult{Again: true}
		}
		var takeFailure *effector.Error
		intent, entry, takeFailure = e.takeOverIntent(ctx, request.Command, intent, entry)
		if takeFailure != nil {
			return effector.ReconcileResult{Failure: takeFailure}
		}
	}
	intent.Misses++
	updatedEntry, saveFailure := e.saveIntent(ctx, intent, entry)
	if saveFailure != nil {
		return effector.ReconcileResult{Failure: saveFailure}
	}
	_ = updatedEntry
	if intent.Misses < 2 {
		return effector.ReconcileResult{Again: true}
	}
	intent.Misses = 0
	entry, saveFailure = e.saveIntent(ctx, intent, updatedEntry)
	if saveFailure != nil {
		return effector.ReconcileResult{Failure: saveFailure}
	}
	_ = entry
	return effector.ReconcileResult{ReliableMiss: true}
}
