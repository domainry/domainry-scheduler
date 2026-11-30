package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	schedulersdk "github.com/domainry/domainry-scheduler-sdk"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	schedulerRunOperation        = "scheduler.run.dispatch"
	schedulerDeadLetterOperation = "scheduler.run.dead_letter"
	schedulerRedriveOperation    = "scheduler.run.redrive"
)

func startSchedulerClaimTrace(ctx context.Context) (context.Context, trace.Span) {
	return telemetry.StartUseCase(ctx, "scheduler.run.claim",
		attribute.String("domainry.owner", "scheduler"),
		attribute.String("domainry.module", "scheduler"),
		attribute.String("domainry.operation.key", "scheduler.run.claim"),
		attribute.String("domainry.operation.kind", "enqueue"),
		attribute.String("domainry.span.kind", "scheduler"),
	)
}

func finishSchedulerClaimTrace(span trace.Span, run schedulersdk.Run, claimed bool, err error) {
	if span == nil {
		return
	}
	outcome := "not_claimed"
	if claimed {
		outcome = "claimed"
	}
	if err != nil {
		outcome = "error"
		span.SetStatus(codes.Error, schedulerRunErrorCode(err))
		span.SetAttributes(attribute.String("domainry.error.code", schedulerRunErrorCode(err)), attribute.String("domainry.error.kind", "scheduler_claim"))
	}
	attributes := []attribute.KeyValue{attribute.String("domainry.outcome", outcome)}
	if run.RunID != "" {
		attributes = append(attributes,
			attribute.String("domainry.execution_id", run.RunID),
			attribute.String("domainry.content.reference", monitoringmodel.ContentReference("run", run.RunID)),
		)
	}
	if run.Trigger.Attempt > 0 {
		attributes = append(attributes, attribute.Int("domainry.attempt", run.Trigger.Attempt))
	}
	span.SetAttributes(attributes...)
	span.End()
}

func startSchedulerRunTrace(ctx context.Context, run schedulersdk.Run) (context.Context, trace.Span, schedulersdk.Run) {
	applicationMetadata, link := schedulerApplicationMetadata(run.Trigger.Metadata)
	run.Trigger.Metadata = applicationMetadata
	if link.OwnerExecutionID == "" {
		link.OwnerExecutionID = run.RunID
	}
	ctx = requestcontext.WithOwnerExecutionID(ctx, run.RunID)
	eligibleAt := run.EligibleAt
	if eligibleAt.IsZero() {
		eligibleAt = run.Trigger.ScheduledFor
	}
	wait := time.Since(eligibleAt)
	if wait < 0 {
		wait = 0
	}
	attributes := []attribute.KeyValue{
		attribute.String("domainry.owner", "scheduler"),
		attribute.String("domainry.module", "scheduler"),
		attribute.String("domainry.operation.key", schedulerRunOperation),
		attribute.String("domainry.operation.kind", "execute"),
		attribute.String("domainry.span.kind", "scheduler"),
		attribute.String("domainry.execution_id", run.RunID),
		attribute.String("domainry.content.reference", monitoringmodel.ContentReference("run", run.RunID)),
		attribute.Int("domainry.attempt", run.Trigger.Attempt),
		attribute.Float64("domainry.queue.wait_ms", float64(wait)/float64(time.Millisecond)),
	}
	traceCtx, span := telemetry.StartAsyncSpan(ctx, "github.com/domainry/domainry-scheduler/run", schedulerRunOperation, link,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attributes...))
	return traceCtx, span, run
}

func startSchedulerDispositionTrace(ctx context.Context, run schedulersdk.Run, operation, operationKind string, linkOriginal bool) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	options := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attribute.String("domainry.owner", "scheduler"),
			attribute.String("domainry.module", "scheduler"),
			attribute.String("domainry.operation.key", operation),
			attribute.String("domainry.operation.kind", operationKind),
			attribute.String("domainry.span.kind", "scheduler"),
			attribute.String("domainry.execution_id", run.RunID),
			attribute.String("domainry.content.reference", monitoringmodel.ContentReference("run", run.RunID)),
			attribute.Int("domainry.attempt", run.Trigger.Attempt),
		),
	}
	if linkOriginal {
		if original, ok := schedulerOriginalTraceLink(run); ok {
			options = append(options, trace.WithLinks(original))
		}
	}
	return otel.Tracer("github.com/domainry/domainry-scheduler/disposition").Start(ctx, operation, options...)
}

func schedulerOriginalTraceLink(run schedulersdk.Run) (trace.Link, bool) {
	_, link := schedulerApplicationMetadata(run.Trigger.Metadata)
	traceID, traceErr := trace.TraceIDFromHex(link.TraceID)
	spanID, spanErr := trace.SpanIDFromHex(link.SpanID)
	if traceErr != nil || spanErr != nil || !traceID.IsValid() || !spanID.IsValid() {
		return trace.Link{}, false
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.TraceFlags(link.TraceFlags), Remote: true,
	})
	return trace.Link{SpanContext: spanContext, Attributes: []attribute.KeyValue{
		attribute.String("domainry.execution_id", run.RunID),
	}}, true
}

func finishSchedulerDispositionTrace(span trace.Span, outcome string, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.SetStatus(codes.Error, schedulerRunErrorCode(err))
		span.SetAttributes(
			attribute.String("domainry.error.code", schedulerRunErrorCode(err)),
			attribute.String("domainry.error.kind", "scheduler_disposition"),
		)
	}
	span.SetAttributes(attribute.String("domainry.outcome", strings.TrimSpace(outcome)))
	span.End()
}

func finishSchedulerRunTrace(span trace.Span, _ schedulersdk.DownstreamReceipt, err error) {
	if span == nil {
		return
	}
	outcome := "accepted"
	if err != nil {
		outcome = "error"
		span.SetStatus(codes.Error, schedulerRunErrorCode(err))
		span.SetAttributes(
			attribute.String("domainry.error.code", schedulerRunErrorCode(err)),
			attribute.String("domainry.error.kind", "scheduler_dispatch"),
		)
	}
	span.SetAttributes(attribute.String("domainry.outcome", outcome))
	span.End()
}

func schedulerApplicationMetadata(raw json.RawMessage) (json.RawMessage, telemetry.AsyncLink) {
	if len(raw) == 0 {
		return nil, telemetry.AsyncLink{}
	}
	var payload map[string]any
	if json.Unmarshal(raw, &payload) != nil {
		return append(json.RawMessage(nil), raw...), telemetry.AsyncLink{}
	}
	application, link := telemetry.ConsumeAsyncPayload(payload)
	encoded, err := json.Marshal(application)
	if err != nil {
		return append(json.RawMessage(nil), raw...), link
	}
	return encoded, link
}

func schedulerRunErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "dispatch_timeout"
	case errors.Is(err, context.Canceled):
		return "dispatch_cancelled"
	case strings.Contains(strings.ToLower(err.Error()), "lease lost"):
		return "lease_lost"
	case strings.Contains(strings.ToLower(err.Error()), "no durable receipt"):
		return "receipt_missing"
	default:
		return "dispatch_failed"
	}
}
