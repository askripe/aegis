package youtrack

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
)

const (
	getIssueFields   = "id,idReadable,summary,created,updated,resolved,reporter(login),project(shortName),customFields(name,value(name,login,text)),links(direction,linkType(name,sourceToTarget,targetToSource),issues(idReadable))"
	searchFields     = "id,idReadable,summary,created,resolved,reporter(login),project(shortName),customFields(name,value)"
	commentFields    = "id,text,created,updated,deleted,author(login)"
	appendReadFields = "id,text,deleted,updated,author(login)"
)

type rawAuthor struct {
	Login string `json:"login"`
}

type rawComment struct {
	ID      string    `json:"id"`
	Text    string    `json:"text"`
	Created int64     `json:"created"`
	Updated int64     `json:"updated"`
	Deleted bool      `json:"deleted"`
	Author  rawAuthor `json:"author"`
}

type rawCustomField struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

type rawLink struct {
	Direction string `json:"direction"`
	LinkType  struct {
		Name           string `json:"name"`
		SourceToTarget string `json:"sourceToTarget"`
		TargetToSource string `json:"targetToSource"`
	} `json:"linkType"`
	Issues []struct {
		IDReadable string `json:"idReadable"`
	} `json:"issues"`
}

type rawIssue struct {
	ID         string    `json:"id"`
	IDReadable string    `json:"idReadable"`
	Summary    string    `json:"summary"`
	Created    int64     `json:"created"`
	Updated    int64     `json:"updated"`
	Resolved   *int64    `json:"resolved"`
	Reporter   rawAuthor `json:"reporter"`
	Project    struct {
		ShortName string `json:"shortName"`
	} `json:"project"`
	CustomFields []rawCustomField `json:"customFields"`
	Links        []rawLink        `json:"links"`
}

type issueLink struct {
	Type      string `json:"type"`
	Direction string `json:"direction"`
	Issue     string `json:"issue"`
}

type issueView struct {
	Issue       string
	ID          string
	Summary     string
	Created     int64
	Resolved    *int64
	State       *string
	Fields      map[string]*string
	Links       []issueLink
	ReporterOwn bool
	Marker      any
}

func convertError(failure *primitive.Error) *effector.Error {
	if failure == nil {
		return nil
	}
	return &effector.Error{Class: effector.ErrorClass(failure.Class), Code: failure.Code,
		Message: failure.Message, RetryAfter: failure.RetryAfter,
		Method: failure.Method, Route: failure.Route, Status: failure.Status}
}

func (e *Effector) pausePrimitive(ctx context.Context, key string, failure *primitive.Error) {
	if e.limiter == nil || failure == nil {
		return
	}
	status := 0
	if failure.Code == primitive.CodeRateLimited {
		status = http.StatusTooManyRequests
	} else if failure.Code == primitive.CodeHTTP5xx && failure.RetryAfter > 0 {
		status = http.StatusServiceUnavailable
	}
	if status != 0 {
		_ = e.limiter.RaisePause(ctx, limiter.PauseRequest{UsedKeys: []string{key}, StatusCode: status,
			RetryAfter: responseRetryAfter(failure), Backoff: 2 * time.Second, Waiting: waitingFromContext(ctx)})
	}
}

// waitingInputContext carries the admission-built waiting input of the command
// being handled, so a pause raised deep inside the upstream adapter publishes
// the command's RLM-8 signal without threading the frame through every call.
type waitingInputContext struct{}

func waitingFromContext(ctx context.Context) *limiter.WaitingInput {
	if input, ok := ctx.Value(waitingInputContext{}).(*limiter.WaitingInput); ok {
		return input
	}
	return nil
}

func responseRetryAfter(failure *primitive.Error) string {
	if failure.RetryAfter <= 0 {
		return ""
	}
	return strconv.FormatInt(int64(failure.RetryAfter/time.Second), 10)
}

func failure(class effector.ErrorClass, code string) *effector.Error {
	return effector.Failure(class, code)
}

type rateKeyContext struct{}

func rateKeyFor(ctx context.Context, method string) string {
	if key, ok := ctx.Value(rateKeyContext{}).(string); ok {
		return key
	}
	if method == http.MethodGet {
		return ReadRateKey
	}
	return WriteRateKey
}

// revisionGrace applies STR-5 to a stored revision. A missing server timestamp
// defers for the complete grace and never falls back to a payload timestamp.
func revisionGrace(created time.Time, grace time.Duration, serverNow time.Time) time.Duration {
	if created.IsZero() {
		return grace
	}
	return effector.GraceDelay(created, grace, serverNow)
}

// callKind is the CallBudget row of one generic YouTrack request: a GET is a
// read, every other method a write (attachment uploads use the primitive
// client and the attach row).
func callKind(method string) string {
	if method == http.MethodGet {
		return primitive.YouTrackReadCall
	}
	return primitive.YouTrackWriteCall
}

func (e *Effector) do(ctx context.Context, method, path, route string, query url.Values, body any) (*primitive.HTTPResponse, *effector.Error) {
	var encoded []byte
	var err error
	if body != nil {
		encoded, err = json.Marshal(body)
		if err != nil {
			return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
	}
	contentType := ""
	if body != nil {
		contentType = "application/json"
	}
	response, callFailure := e.http.Do(ctx, primitive.HTTPRequest{Method: method, Path: path, RouteTemplate: route,
		Query: query, Body: encoded, ContentType: contentType}, primitive.YouTrackPageCap, e.callBound(callKind(method)))
	if callFailure != nil {
		return nil, convertError(callFailure)
	}
	if e.limiter != nil && response != nil && (response.Status == http.StatusTooManyRequests || (response.Status == http.StatusServiceUnavailable && response.Header.Get("Retry-After") != "")) {
		pauseErr := e.limiter.RaisePause(ctx, limiter.PauseRequest{UsedKeys: []string{rateKeyFor(ctx, method)}, StatusCode: response.Status,
			RetryAfter: response.Header.Get("Retry-After"), Backoff: 2 * time.Second, Waiting: waitingFromContext(ctx)})
		if pauseErr != nil {
			return nil, failure(effector.ClassTransient, effector.CodeStoreUnavailable)
		}
	}
	return response, nil
}

func (e *Effector) classified(ctx context.Context, method, path, route string, query url.Values, body any) (*primitive.HTTPResponse, *effector.Error) {
	response, callFailure := e.do(ctx, method, path, route, query, body)
	if callFailure != nil {
		return response, callFailure
	}
	if httpFailure := primitive.ClassifyHTTP(response, method, route, e.now()); httpFailure != nil {
		return response, convertError(httpFailure)
	}
	return response, nil
}

func decodeKnown(body []byte, target any) *effector.Error {
	if failure := primitive.DecodeJSON(body, target); failure != nil {
		return convertError(failure)
	}
	return nil
}

func boundedOutput(output map[string]any, collection string) (map[string]any, *effector.Error) {
	encoded, err := json.Marshal(output)
	if err != nil {
		return nil, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	if len(encoded) <= primitive.OutputCap {
		return output, nil
	}
	capped, capFailure := primitive.CapOutput(output, collection, 0)
	return capped, convertError(capFailure)
}

func scalarField(field rawCustomField) (*string, bool) {
	if len(field.Value) == 0 || bytes.Equal(field.Value, []byte("null")) {
		return nil, true
	}
	var text string
	if json.Unmarshal(field.Value, &text) == nil {
		return &text, true
	}
	var object struct {
		Name  *string `json:"name"`
		Login *string `json:"login"`
		Text  *string `json:"text"`
	}
	if json.Unmarshal(field.Value, &object) != nil {
		return nil, false
	}
	for _, value := range []*string{object.Name, object.Login, object.Text} {
		if value != nil {
			return value, true
		}
	}
	return nil, false
}

func validEpochMS(value int64) bool {
	return value >= 946684800000 && value < 4102444800000 // [2000-01-01, 2100-01-01)
}

func (e *Effector) projectIssue(raw rawIssue, login string) (issueView, *effector.Error) {
	if raw.Resolved != nil && !validEpochMS(*raw.Resolved) {
		return issueView{}, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	view := issueView{Issue: raw.IDReadable, ID: raw.ID, Summary: raw.Summary, Created: raw.Created,
		Resolved: raw.Resolved, Fields: make(map[string]*string), Links: []issueLink{},
		ReporterOwn: login != "" && raw.Reporter.Login == login, Marker: nil}
	var aegisValue *string
	for _, field := range raw.CustomFields {
		value, ok := scalarField(field)
		if !ok {
			continue
		}
		if field.Name == e.cfg.StateField {
			view.State = value
		}
		if contains(e.cfg.ReadableFields, field.Name) {
			copy := value
			view.Fields[field.Name] = copy
		}
		if field.Name == AegisIDField {
			aegisValue = value
		}
	}
	if view.ReporterOwn && aegisValue != nil && validIssueMarker(*aegisValue) {
		view.Marker = *aegisValue
	}
	for _, link := range raw.Links {
		typeName := link.LinkType.Name
		switch link.Direction {
		case "OUTWARD", "outward":
			if link.LinkType.SourceToTarget != "" {
				typeName = link.LinkType.SourceToTarget
			}
		case "INWARD", "inward":
			if link.LinkType.TargetToSource != "" {
				typeName = link.LinkType.TargetToSource
			}
		}
		direction := "outward"
		if link.Direction == "INWARD" || link.Direction == "inward" {
			direction = "inward"
		}
		for _, linked := range link.Issues {
			view.Links = append(view.Links, issueLink{Type: typeName, Direction: direction, Issue: linked.IDReadable})
		}
	}
	return view, nil
}

func (e *Effector) readIssue(ctx context.Context, issue string) (rawIssue, issueView, bool, *effector.Error) {
	if !primitive.ValidIssue(issue) {
		return rawIssue{}, issueView{}, false, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	login, loginFailure := e.OwnLogin(ctx)
	if loginFailure != nil {
		return rawIssue{}, issueView{}, false, loginFailure
	}
	response, callFailure := e.do(ctx, http.MethodGet, "/api/issues/"+issue, "/api/issues/{issue}", url.Values{"fields": {getIssueFields}}, nil)
	if callFailure != nil {
		return rawIssue{}, issueView{}, false, callFailure
	}
	if response.Status == http.StatusNotFound {
		return rawIssue{}, issueView{}, true, nil
	}
	if httpFailure := primitive.ClassifyHTTP(response, http.MethodGet, "/api/issues/{issue}", e.now()); httpFailure != nil {
		return rawIssue{}, issueView{}, false, convertError(httpFailure)
	}
	var raw rawIssue
	if decodeFailure := decodeKnown(response.Body, &raw); decodeFailure != nil || raw.IDReadable == "" {
		return rawIssue{}, issueView{}, false, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	view, viewFailure := e.projectIssue(raw, login)
	return raw, view, false, viewFailure
}

func (e *Effector) readComment(ctx context.Context, issue, id string) (rawComment, bool, *effector.Error) {
	response, callFailure := e.do(ctx, http.MethodGet, "/api/issues/"+issue+"/comments/"+id,
		"/api/issues/{issue}/comments/{id}", url.Values{"fields": {appendReadFields}}, nil)
	if callFailure != nil {
		return rawComment{}, false, callFailure
	}
	if response.Status == http.StatusNotFound {
		return rawComment{}, true, nil
	}
	if httpFailure := primitive.ClassifyHTTP(response, http.MethodGet, "/api/issues/{issue}/comments/{id}", e.now()); httpFailure != nil {
		return rawComment{}, false, convertError(httpFailure)
	}
	var comment rawComment
	if decodeFailure := decodeKnown(response.Body, &comment); decodeFailure != nil || comment.ID == "" {
		return rawComment{}, false, failure(effector.ClassTransient, primitive.CodeBadAnswer)
	}
	return comment, false, nil
}

func (e *Effector) listRawComments(ctx context.Context, issue string) ([]rawComment, bool, bool, *effector.Error) {
	items := make([]rawComment, 0)
	for page := 0; page < 10; page++ {
		if page > 0 {
			if acquireFailure := primitive.AcquirePage(ctx); acquireFailure != nil {
				return nil, false, false, convertError(acquireFailure)
			}
		}
		response, callFailure := e.do(ctx, http.MethodGet, "/api/issues/"+issue+"/comments",
			"/api/issues/{issue}/comments", url.Values{"fields": {commentFields}, "$top": {"100"}, "$skip": {itoa(page * 100)}}, nil)
		if callFailure != nil {
			return nil, false, false, callFailure
		}
		if response.Status == http.StatusNotFound {
			return []rawComment{}, true, false, nil
		}
		if httpFailure := primitive.ClassifyHTTP(response, http.MethodGet, "/api/issues/{issue}/comments", e.now()); httpFailure != nil {
			return nil, false, false, convertError(httpFailure)
		}
		var raw []rawComment
		if decodeFailure := decodeKnown(response.Body, &raw); decodeFailure != nil {
			return nil, false, false, decodeFailure
		}
		items = append(items, raw...)
		if len(raw) < 100 {
			return items, false, false, nil
		}
	}
	return items, false, true, nil
}

func itoa(value int) string {
	return fmtInt(int64(value))
}

func fmtInt(value int64) string {
	// Kept in one place so all paging and timestamps use canonical decimal.
	return strconv.FormatInt(value, 10)
}
