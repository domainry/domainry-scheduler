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
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const schedulerRunOperation = "scheduler.run.dispatch"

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
	wait := time.Since(run.Trigger.ScheduledFor)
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
