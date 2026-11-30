// Package primitive implements the external HTTP and validation primitives
// shared by v2 effectors. Transport errors and records deliberately exclude
// credentials, query values, response bodies, and binary payloads.
package primitive

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Class is an EFC error class. v2 primitives never emit ClassUncertain.
type Class string

const (
	ClassTransient    Class = "transient"
	ClassTimeout      Class = "timeout"
	ClassUnauthorized Class = "unauthorized"
	ClassLimit        Class = "limit"
	ClassPrecondition Class = "precondition"
	ClassInvalid      Class = "invalid"
	ClassPermanent    Class = "permanent"
	ClassExpired      Class = "expired"
)

const (
	CodeUnknownOperation     = "unknown_operation"
	CodeBadUID               = "bad_uid"
	CodeBadLimit             = "bad_limit"
	CodeBadWindow            = "bad_window"
	CodeBadPanelID           = "bad_panel_id"
	CodeBadVars              = "bad_vars"
	CodeBadArgs              = "bad_args"
	CodeBadStep              = "bad_step"
	CodeMissingMatcher       = "missing_matcher"
	CodeBadMatcher           = "bad_matcher"
	CodePlaceholderMismatch  = "placeholder_mismatch"
	CodeUnknownTemplate      = "unknown_template"
	CodeTemplateKindMismatch = "template_kind_mismatch"
	CodeDatasourceMismatch   = "datasource_mismatch"
	CodeBadName              = "bad_name"
	CodeBadMarker            = "bad_marker"
	CodeBadText              = "bad_text"
	CodeMarkerInText         = "marker_in_text"
	CodeBadBlob              = "bad_blob"
	CodeHTTP5xx              = "http_5xx"
	CodeConnect              = "connect"
	CodeBadAnswer            = "bad_answer"
	CodeRateLimited          = "rate_limited"
	CodeOwnUserUnknown       = "own_user_unknown"
	CodeLockBusy             = "lock_busy"
	CodeTimeout              = "timeout"
	CodeHTTP401              = "http_401"
	CodeHTTP403              = "http_403"
	CodeRedirect             = "redirect"
	CodeTooLarge             = "too_large"
	CodeRendererUnavailable  = "renderer_unavailable"
	CodeUnknownDatasource    = "unknown_datasource"
	CodeUnsupportedAPI       = "unsupported_api"
	CodeUnsupportedDS        = "unsupported_datasource"
	CodeUnsupportedSchema    = "unsupported_schema"
	CodeIssueNotFound        = "issue_not_found"
	CodeListTruncated        = "list_truncated"
	CodeCapReached           = "cap_reached"
	CodeStateMismatch        = "state_mismatch"
	CodeConcurrentChange     = "concurrent_change"
	CodeNotOwnComment        = "not_own_comment"
	CodeCommentFull          = "comment_full"
	CodeCreateGateClosed     = "create_gate_closed"
	CodeHTTP4xx              = "http_4xx"
	CodeBadQuery             = "bad_query"
	CodeWriteNotConfirmed    = "write_not_confirmed"
	CodeWaitExceedsDeadline  = "wait_exceeds_deadline"
	CodeExpired              = "expired"
	CodeCancelled            = "cancelled"
	CodeBadProject           = "bad_project"
	CodeBadSummary           = "bad_summary"
	CodeBadField             = "bad_field"
	CodeBadState             = "bad_state"
	CodeBadLinkType          = "bad_link_type"
	CodeBadTag               = "bad_tag"
	CodeBadPart              = "bad_part"
)

var validCodes = map[Class]map[string]bool{
	ClassTransient:    codes(CodeHTTP5xx, CodeConnect, CodeBadAnswer, CodeRateLimited, CodeOwnUserUnknown, CodeLockBusy),
	ClassTimeout:      codes(CodeTimeout),
	ClassUnauthorized: codes(CodeHTTP401, CodeHTTP403, CodeRedirect),
	ClassLimit:        codes(CodeTooLarge),
	ClassPrecondition: codes(CodeRendererUnavailable, CodeUnknownDatasource, CodeUnsupportedAPI,
		CodeUnsupportedDS, CodeUnsupportedSchema, CodeIssueNotFound, CodeListTruncated, CodeCapReached,
		CodeStateMismatch, CodeConcurrentChange, CodeNotOwnComment, CodeCommentFull, CodeCreateGateClosed),
	ClassInvalid: codes(CodeUnknownOperation, CodeBadUID, CodeBadLimit, CodeBadWindow, CodeBadPanelID,
		CodeBadVars, CodeBadArgs, CodeBadStep, CodeMissingMatcher, CodeBadMatcher, CodePlaceholderMismatch,
		CodeUnknownTemplate, CodeTemplateKindMismatch, CodeDatasourceMismatch, CodeBadName, CodeBadMarker,
		CodeBadText, CodeMarkerInText, CodeBadBlob, CodeBadProject, CodeBadSummary, CodeBadField,
		CodeBadState, CodeBadLinkType, CodeBadTag, CodeBadPart),
	ClassPermanent: codes(CodeHTTP4xx, CodeBadQuery, CodeWriteNotConfirmed),
	ClassExpired:   codes(CodeExpired, CodeWaitExceedsDeadline, CodeCancelled),
}

func codes(values ...string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

// Error is the secret-safe primitive failure. RetryAfter, Method, Route and
// Status are transport metadata and are never serialized into a result; Route
// is only ever an allowlisted route template, never a request path (PRIM-18).
type Error struct {
	Class      Class         `json:"class"`
	Code       string        `json:"code"`
	Message    string        `json:"message"`
	RetryAfter time.Duration `json:"-"`
	Method     string        `json:"-"`
	Route      string        `json:"-"`
	Status     int           `json:"-"`
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// Failure constructs a fixed-message error. Dynamic upstream text is never
// accepted by this constructor.
func Failure(class Class, code string) *Error {
	return &Error{Class: class, Code: code, Message: code}
}

// RouteFailure adds only an allowlisted route template and numeric status.
func RouteFailure(class Class, code, method, route string, status int) *Error {
	message := code
	if method != "" || route != "" {
		message = fmt.Sprintf("%s %s: %s", method, route, code)
	}
	if status != 0 {
		message = fmt.Sprintf("%s (status %d)", message, status)
	}
	return &Error{Class: class, Code: code, Message: message, Method: method, Route: route, Status: status}
}

// Validate rejects classes/codes outside the effective v2 taxonomy. In
// particular, the withdrawn uncertain/unreconciled outcome cannot be created.
func (e *Error) Validate() bool {
	if e == nil {
		return true
	}
	return validCodes[e.Class][e.Code]
}

// Command contains only fields needed by primitives. Envelope validation and
// transport-owned fields remain in internal/effector.
type Command struct {
	CmdID    string
	Corr     string
	Target   string
	Op       string
	Args     []byte
	NotAfter time.Time
	Attempt  int
}

// ParseRetryAfter accepts both HTTP delta-seconds and HTTP-date forms.
func ParseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err == nil {
		if seconds <= 0 {
			return 0
		}
		const maxDuration = time.Duration(1<<63 - 1)
		if seconds > int64(maxDuration/time.Second) {
			return maxDuration
		}
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		if delay := at.Sub(now); delay > 0 {
			return delay
		}
	}
	return 0
}
