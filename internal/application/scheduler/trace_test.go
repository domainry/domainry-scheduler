package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	schedulersdk "github.com/domainry/domainry-scheduler-sdk"
	"github.com/domainry/domainry-scheduler-sdk/modulehost"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestSchedulerRunTraceContinuesDurableProducerAndExposesOnlySafeSelectors(t *testing.T) {
	recorder := schedulerTraceRecorder(t)

	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	producer = requestcontext.WithOwnerExecutionID(producer, "run-42")
	metadata, err := json.Marshal(telemetry.EnsureAsyncPayload(producer, map[string]any{"customer": "acme"}))
	if err != nil {
		t.Fatal(err)
	}
	eligibleAt := time.Now().UTC().Add(-250 * time.Millisecond)
	run := schedulersdk.Run{
		RunID: "run-42", Status: "leased", CreatedAt: time.Now().UTC().Add(-time.Second),
		Trigger:    schedulersdk.Trigger{RunID: "run-42", Attempt: 2, ScheduledFor: time.Now().UTC().Add(-time.Hour), Metadata: metadata},
		EligibleAt: eligibleAt,
	}
	_, span, sanitized := startSchedulerRunTrace(t.Context(), run)
	finishSchedulerRunTrace(span, schedulersdk.DownstreamReceipt{ID: "receipt-1"}, nil)
	if string(sanitized.Trigger.Metadata) != `{"customer":"acme"}` {
		t.Fatalf("application metadata=%s", sanitized.Trigger.Metadata)
	}
	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans=%d", len(ended))
	}
	observed := ended[0]
	if observed.Name() != schedulerRunOperation || observed.Parent().TraceID() != traceID || observed.Parent().SpanID() != spanID || observed.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("span name=%q parent=%v kind=%v", observed.Name(), observed.Parent(), observed.SpanKind())
	}
	attributes := map[string]any{}
	for _, item := range observed.Attributes() {
		attributes[string(item.Key)] = item.Value.AsInterface()
	}
	want := map[string]any{
		"domainry.owner": "scheduler", "domainry.module": "scheduler", "domainry.operation.key": schedulerRunOperation,
		"domainry.operation.kind": "execute", "domainry.span.kind": "scheduler", "domainry.execution_id": "run-42",
		"domainry.content.reference": monitoringmodel.ContentReference("run", "run-42"), "domainry.attempt": int64(2), "domainry.outcome": "accepted",
	}
	for key, value := range want {
		if attributes[key] != value {
			t.Fatalf("attribute %s=%v want=%v; all=%v", key, attributes[key], value, attributes)
		}
	}
	if wait, ok := attributes["domainry.queue.wait_ms"].(float64); !ok || wait < 0 || wait > 5_000 {
		t.Fatalf("queue wait=%v", attributes["domainry.queue.wait_ms"])
	}
}

func TestSchedulerRedriveDispositionKeepsControlParentAndLinksOriginalRequest(t *testing.T) {
	recorder := schedulerTraceRecorder(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	metadata, err := json.Marshal(telemetry.EnsureAsyncPayload(producer, nil))
	if err != nil {
		t.Fatal(err)
	}
	controlCtx, controlSpan := otel.Tracer("test").Start(t.Context(), "redrive.request")
	run := schedulersdk.Run{RunID: "run-redrive", Trigger: schedulersdk.Trigger{RunID: "run-redrive", Attempt: 3, Metadata: metadata}}
	_, dispositionSpan := startSchedulerDispositionTrace(controlCtx, run, schedulerRedriveOperation, "redrive", true)
	finishSchedulerDispositionTrace(dispositionSpan, "requeued", nil)
	controlSpan.End()

	var disposition sdktrace.ReadOnlySpan
	for _, ended := range recorder.Ended() {
		if ended.Name() == schedulerRedriveOperation {
			disposition = ended
			break
		}
	}
	if disposition == nil {
		t.Fatal("redrive disposition span was not emitted")
	}
	if disposition.Parent().SpanID() != controlSpan.SpanContext().SpanID() || len(disposition.Links()) != 1 || disposition.Links()[0].SpanContext.TraceID() != traceID || disposition.Links()[0].SpanContext.SpanID() != spanID {
		t.Fatalf("parent=%v links=%+v", disposition.Parent(), disposition.Links())
	}
	attributes := map[string]any{}
	for _, item := range disposition.Attributes() {
		attributes[string(item.Key)] = item.Value.AsInterface()
	}
	if attributes["domainry.execution_id"] != "run-redrive" || attributes["domainry.operation.kind"] != "redrive" || attributes["domainry.outcome"] != "requeued" || attributes["domainry.attempt"] != int64(3) {
		t.Fatalf("attributes=%v", attributes)
	}
}

func TestTerminalSchedulerFailureEmitsDeadLetterDispositionUnderAttempt(t *testing.T) {
	recorder := schedulerTraceRecorder(t)
	now := time.Now().UTC()
	definition := testServiceDefinition("dead-letter-trace", "fail")
	definition.Policy.MaxAttempts = 1
	host := &hostStub{definition: definition, due: []modulehost.DueTrigger{{Definition: definition, ScheduledFor: now}}}
	host.dispatchFn = func(context.Context) (schedulersdk.DownstreamReceipt, error) {
		return schedulersdk.DownstreamReceipt{}, errors.New("provider unavailable")
	}
	service := NewService(t.Context(), nil, schedulersdk.ApplicationRef{RuntimeID: "runtime-a"}, host, host, host, host, schedulersdk.DeploymentModeModule)
	if _, err := service.Tick(t.Context(), now, 1); err == nil {
		t.Fatal("terminal dispatch failure was not returned")
	}
	var attempt, deadLetter sdktrace.ReadOnlySpan
	for _, ended := range recorder.Ended() {
		switch ended.Name() {
		case schedulerRunOperation:
			attempt = ended
		case schedulerDeadLetterOperation:
			deadLetter = ended
		}
	}
	if attempt == nil || deadLetter == nil || deadLetter.Parent().SpanID() != attempt.SpanContext().SpanID() || deadLetter.Status().Code != codes.Error {
		t.Fatalf("attempt=%v dead_letter=%v", attempt, deadLetter)
	}
}

func schedulerTraceRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(t.Context())
		otel.SetTracerProvider(previous)
	})
	return recorder
}

func TestSchedulerDispatchDoesNotSendInternalTraceEnvelopeToDownstreamOwner(t *testing.T) {
	_ = schedulerTraceRecorder(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	producer = requestcontext.WithOwnerExecutionID(producer, "run-1")
	metadata, err := json.Marshal(telemetry.EnsureAsyncPayload(producer, map[string]any{"customer": "acme"}))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	definition := testServiceDefinition("trace-boundary", "run")
	host := &hostStub{definition: definition, due: []modulehost.DueTrigger{{Definition: definition, ScheduledFor: now, Metadata: metadata}}}
	service := NewService(t.Context(), nil, schedulersdk.ApplicationRef{RuntimeID: "runtime-a"}, host, host, host, host, schedulersdk.DeploymentModeModule)
	processed, err := service.Tick(t.Context(), now, 1)
	if err != nil || processed != 1 {
		t.Fatalf("processed=%d err=%v", processed, err)
	}
	if !host.claimTraceValid {
		t.Fatal("Scheduler claim did not run inside the producer span persisted for async continuation")
	}
	if string(host.lastTrigger.Metadata) != `{"customer":"acme"}` {
		t.Fatalf("downstream metadata=%s", host.lastTrigger.Metadata)
	}
}
