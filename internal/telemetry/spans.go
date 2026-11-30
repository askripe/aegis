package telemetry

import (
	"context"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var (
	boundedSubjectToken = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	subjectPlaceholder  = regexp.MustCompile(`^<[a-z_]+>$`)
)

// SubjectFamily replaces non-bounded subject tokens with <id> and leaves
// configured operation/type tokens intact. Command ids, issue ids, pids and
// hashes therefore cannot become span-name or metric-family fragments.
func SubjectFamily(subject string) string {
	parts := strings.Split(subject, ".")
	for i, part := range parts {
		if i < 2 || boundedSubjectToken.MatchString(part) || subjectPlaceholder.MatchString(part) {
			continue
		}
		parts[i] = "<id>"
	}
	return strings.Join(parts, ".")
}

// SpanSpec carries only the attributes allowed by OBS-6. It has no body,
// comment, description, credential, authorization or query-label fields.
type SpanSpec struct {
	Name string
	Kind trace.SpanKind

	Messaging     bool
	Destination   string
	SubjectFamily string
	MessageID     string
	Type          string
	Entry         string
	Target        string
	Op            string
	PID           string
	CmdID         string
	Source        string
	Outcome       string
	ErrorClass    string
	ErrorCode     string
	HTTPStatus    int
}

// IngressReceive describes the one SERVER span for an accepted hook.
func IngressReceive() SpanSpec {
	return SpanSpec{Name: "ingress.receive", Kind: trace.SpanKindServer}
}

// BusPublish describes a PRODUCER span and its bounded family.
func BusPublish(subject, messageID string) SpanSpec {
	family := SubjectFamily(subject)
	return SpanSpec{
		Name: "bus.publish " + family, Kind: trace.SpanKindProducer, Messaging: true,
		Destination: subject, SubjectFamily: family, MessageID: messageID,
	}
}

// StageIngest describes ingest consumption.
func StageIngest() SpanSpec {
	return SpanSpec{Name: "stage.ingest", Kind: trace.SpanKindConsumer, Messaging: true}
}

// Transition describes a process transition.
func Transition(processType, entry string) SpanSpec {
	return SpanSpec{Name: "proc.transition " + processType, Kind: trace.SpanKindConsumer, Messaging: true, Type: processType, Entry: entry}
}

// EffectorExecute describes command execution.
func EffectorExecute(target, op string) SpanSpec {
	return SpanSpec{Name: "effector.execute " + target + "." + op, Kind: trace.SpanKindConsumer, Messaging: true, Target: target, Op: op}
}

// EffectorReconcile describes marker-search reconciliation.
func EffectorReconcile(target, op string) SpanSpec {
	return SpanSpec{Name: "effector.reconcile " + target + "." + op, Kind: trace.SpanKindInternal, Target: target, Op: op}
}

// LimiterAcquire describes limiter acquisition.
func LimiterAcquire(target string) SpanSpec {
	return SpanSpec{Name: "limiter.acquire " + target, Kind: trace.SpanKindInternal, Target: target}
}

// Upstream describes one external HTTP call.
func Upstream(target, op string, status int) SpanSpec {
	return SpanSpec{Name: "upstream " + target + "." + op, Kind: trace.SpanKindClient, Target: target, Op: op, HTTPStatus: status}
}

// StartSpan starts spec with only the closed OBS-6 attribute set.
func (t *Telemetry) StartSpan(ctx context.Context, spec SpanSpec) (context.Context, trace.Span) {
	attributes := make([]attribute.KeyValue, 0, 17)
	if spec.Messaging {
		attributes = append(attributes, attribute.String("messaging.system", "nats"))
	}
	if spec.Destination != "" {
		attributes = append(attributes, attribute.String("messaging.destination.name", spec.Destination))
	}
	if spec.MessageID != "" {
		attributes = append(attributes, attribute.String("messaging.message.id", spec.MessageID))
	}
	for _, item := range []struct {
		key   string
		value string
	}{
		{"aegis.type", spec.Type}, {"aegis.entry", spec.Entry}, {"aegis.target", spec.Target},
		{"aegis.op", spec.Op}, {"aegis.pid", spec.PID}, {"aegis.cmd_id", spec.CmdID},
		{"aegis.source", spec.Source}, {"aegis.outcome", spec.Outcome},
		{"aegis.error.class", spec.ErrorClass}, {"aegis.error.code", spec.ErrorCode},
	} {
		if item.value != "" {
			attributes = append(attributes, attribute.String(item.key, item.value))
		}
	}
	if spec.HTTPStatus != 0 {
		attributes = append(attributes, attribute.Int("http.response.status_code", spec.HTTPStatus))
	}
	ctx, span := t.Tracer("github.com/askripe/aegis/internal/telemetry").Start(
		ctx, spec.Name, trace.WithSpanKind(spec.Kind), trace.WithAttributes(attributes...),
	)
	if spec.ErrorClass != "" || spec.ErrorCode != "" {
		span.SetStatus(codes.Error, "")
	}
	return ctx, span
}

// Record sets a bounded outcome and marks failed transitions, dead letters or
// final effector failures ERROR without copying an error message. Unlike Finish
// it leaves the span open, for callers that keep one span across nested
// settlement steps and end it at their own scope exit.
func Record(span trace.Span, outcome, errorClass, errorCode string, failed bool) {
	if outcome != "" {
		span.SetAttributes(attribute.String("aegis.outcome", outcome))
	}
	if errorClass != "" {
		span.SetAttributes(attribute.String("aegis.error.class", errorClass))
	}
	if errorCode != "" {
		span.SetAttributes(attribute.String("aegis.error.code", errorCode))
	}
	if failed {
		span.SetStatus(codes.Error, "")
	}
}

// Finish records a bounded outcome and ends the span.
func Finish(span trace.Span, outcome, errorClass, errorCode string, failed bool) {
	Record(span, outcome, errorClass, errorCode, failed)
	span.End()
}
