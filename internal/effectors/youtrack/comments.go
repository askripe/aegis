package youtrack

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
)

func (e *Effector) listAttachments(ctx context.Context, args map[string]any) (map[string]any, *effector.Error) {
	issue, _ := args["issue"].(string)
	list, callFailure := e.legacy.ListAttachments(ctx, issue)
	if callFailure != nil {
		return nil, convertError(callFailure)
	}
	output, outputFailure := primitive.AttachmentsOutput(list)
	return output, convertError(outputFailure)
}

func (e *Effector) listComments(ctx context.Context, args map[string]any) (map[string]any, *effector.Error) {
	issue, _ := args["issue"].(string)
	list, callFailure := e.legacy.ListComments(ctx, issue)
	if callFailure != nil {
		return nil, convertError(callFailure)
	}
	output, outputFailure := primitive.CommentsOutput(list)
	return output, convertError(outputFailure)
}

func (e *Effector) countComments(ctx context.Context, args map[string]any) (map[string]any, *effector.Error) {
	issue, _ := args["issue"].(string)
	if !primitive.ValidIssue(issue) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	kind := ""
	if raw, present := args["marker_kind"]; present {
		value, ok := raw.(string)
		if !ok {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		kind = value
	}
	if kind != "" && kind != "Enrichment" && kind != "Comment" {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	prefix := ""
	if raw, present := args["marker_prefix"]; present {
		value, ok := raw.(string)
		if !ok {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		prefix = value
	}
	if prefix != "" && !markerPrefixPattern.MatchString(prefix) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	login, loginFailure := e.OwnLogin(ctx)
	if loginFailure != nil {
		return nil, loginFailure
	}
	comments, absent, truncated, listFailure := e.listRawComments(ctx, issue)
	if listFailure != nil {
		return nil, listFailure
	}
	if absent {
		return map[string]any{"outcome": "not_found"}, nil
	}
	total, own := 0, 0
	items := make([]map[string]any, 0)
	for _, comment := range comments {
		if comment.Deleted {
			continue
		}
		total++
		markerKind, marker, isOwn := commentIdentity(login, comment)
		if !isOwn {
			continue
		}
		own++
		if kind != "" && markerKind != kind {
			continue
		}
		if prefix != "" && !strings.HasPrefix(marker, prefix) {
			continue
		}
		items = append(items, map[string]any{"comment_id": comment.ID, "marker_kind": markerKind, "marker": marker,
			"parts": countParts(comment.Text), "created": comment.Created, "updated": comment.Updated, "size": len(comment.Text)})
	}
	sort.SliceStable(items, func(i, j int) bool {
		left, _ := items[i]["created"].(int64)
		right, _ := items[j]["created"].(int64)
		if left == right {
			return items[i]["comment_id"].(string) < items[j]["comment_id"].(string)
		}
		return left < right
	})
	return boundedOutput(map[string]any{"outcome": "ok", "total": total, "own": own, "items": items, "truncated": truncated}, "items")
}

func (e *Effector) takeWriteToken(ctx context.Context) *effector.Error {
	if e.limiter == nil {
		return nil
	}
	limits := limiter.DefaultOperationLimits()
	limits.AttemptTimeout = 20 * time.Second
	limits.CallBound = e.callBound(primitive.YouTrackWriteCall)
	limits.Backoff = 2 * time.Second
	limits.BackoffMax = 60 * time.Second
	result, err := e.limiter.Acquire(ctx, limiter.AcquireRequest{Keys: []limiter.KeyRequest{{Key: WriteRateKey, N: 1}}, Limits: limits})
	if err != nil {
		return failure(effector.ClassTransient, effector.CodeStoreUnavailable)
	}
	if result.Grant != nil {
		return nil
	}
	errFailure := failure(effector.ClassTransient, effector.CodeRateLimited)
	errFailure.Defer = true
	if result.Refusal != nil {
		errFailure.RetryAfter = result.Refusal.Wait
	} else {
		errFailure.RetryAfter = result.Decision.Delay
	}
	return errFailure
}

func (e *Effector) deleteComments(ctx context.Context, cmd effector.Command) (map[string]any, *effector.Error) {
	args := cmd.Args
	issue, _ := args["issue"].(string)
	if !primitive.ValidIssue(issue) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	rawIDs, ok := args["comment_ids"].([]any)
	if !ok || len(rawIDs) < 1 || len(rawIDs) > 50 {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	ids := make([]string, len(rawIDs))
	seen := make(map[string]bool)
	for i, raw := range rawIDs {
		id, ok := raw.(string)
		if !ok || !commentIDPattern.MatchString(id) || seen[id] {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		ids[i], seen[id] = id, true
	}
	login, loginFailure := e.OwnLogin(ctx)
	if loginFailure != nil {
		return nil, loginFailure
	}
	comments, absent, truncated, listFailure := e.listRawComments(ctx, issue)
	if listFailure != nil {
		return nil, listFailure
	}
	if absent {
		return map[string]any{"outcome": "ok", "deleted": []string{}, "already_absent": ids}, nil
	}
	if truncated {
		return nil, failure(effector.ClassPrecondition, primitive.CodeListTruncated)
	}
	byID := make(map[string]rawComment, len(comments))
	for _, comment := range comments {
		byID[comment.ID] = comment
	}
	remaining := make([]string, 0, len(ids))
	alreadyAbsent := make([]string, 0)
	for _, id := range ids {
		comment, present := byID[id]
		if !present || comment.Deleted {
			alreadyAbsent = append(alreadyAbsent, id)
			continue
		}
		if !ownComment(login, comment) {
			err := failure(effector.ClassPrecondition, primitive.CodeNotOwnComment)
			err.Message = id
			return nil, e.rememberFailure(cmd.CmdID, err)
		}
		remaining = append(remaining, id)
	}
	deleted := make([]string, 0, len(remaining))
	for _, id := range remaining {
		if tokenFailure := e.takeWriteToken(ctx); tokenFailure != nil {
			return nil, tokenFailure
		}
		_, deleteFailure := e.classified(ctx, http.MethodDelete, "/api/issues/"+issue+"/comments/"+id,
			"/api/issues/{issue}/comments/{id}", nil, nil)
		if deleteFailure != nil {
			return nil, deleteFailure
		}
		deleted = append(deleted, id)
	}
	return map[string]any{"outcome": "ok", "deleted": deleted, "already_absent": alreadyAbsent}, nil
}

func (e *Effector) appendComment(ctx context.Context, cmd effector.Command) (map[string]any, *effector.Error) {
	issue, _ := cmd.Args["issue"].(string)
	id, _ := cmd.Args["comment_id"].(string)
	addition, _ := cmd.Args["text"].(string)
	part, _ := cmd.Args["part"].(string)
	if !primitive.ValidIssue(issue) || !commentIDPattern.MatchString(id) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	if !validPart(part) {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadPart)
	}
	if textFailure := validateText(addition, 16<<10); textFailure != nil {
		return nil, textFailure
	}
	login, loginFailure := e.OwnLogin(ctx)
	if loginFailure != nil {
		return nil, loginFailure
	}
	comment, absent, readFailure := e.readComment(ctx, issue, id)
	if readFailure != nil {
		return nil, readFailure
	}
	if absent || comment.Deleted {
		return nil, failure(effector.ClassPrecondition, primitive.CodeIssueNotFound)
	}
	if !ownComment(login, comment) {
		return nil, failure(effector.ClassPrecondition, primitive.CodeNotOwnComment)
	}
	if hasPart(comment.Text, part) {
		return map[string]any{"outcome": "ok", "comment_id": id, "reused": true}, nil
	}
	updatedText, textFailure := appendPartText(comment.Text, addition, part)
	if textFailure != nil {
		return nil, textFailure
	}
	pre, _, preFailure := e.loadOrCreatePre(ctx, cmd, preRecord{Updated: &comment.Updated})
	if preFailure != nil {
		return nil, preFailure
	}
	if pre.Updated == nil || *pre.Updated != comment.Updated {
		return nil, failure(effector.ClassPrecondition, primitive.CodeConcurrentChange)
	}
	_, writeFailure := e.classified(ctx, http.MethodPost, "/api/issues/"+issue+"/comments/"+id,
		"/api/issues/{issue}/comments/{id}", map[string][]string{"fields": {"id,updated"}}, map[string]any{"text": updatedText})
	if writeFailure != nil {
		return nil, writeFailure
	}
	return map[string]any{"outcome": "ok", "comment_id": id, "reused": false}, nil
}
