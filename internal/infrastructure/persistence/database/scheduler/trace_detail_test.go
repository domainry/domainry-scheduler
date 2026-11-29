package scheduler_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	schedulersdk "github.com/domainry/domainry-scheduler-sdk"
	schedulermodulehost "github.com/domainry/domainry-scheduler-sdk/modulehost"
	database "github.com/domainry/domainry-scheduler/internal/infrastructure/persistence/database"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
	"go.opentelemetry.io/otel/trace"
	_ "modernc.org/sqlite"
)

func TestSchedulerTraceDetailIsRuntimeScopedRedactedAndBounded(t *testing.T) {
	db, err := sql.Open("sqlite", "file:scheduler-trace-detail?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = database.EnsureSchema(t.Context(), db, "sqlite", ""); err != nil {
		t.Fatal(err)
	}
	dialect, err := database.Renderer("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := database.NewStore(db, dialect, "runtime-a", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	otherRuntime, err := database.NewStore(db, dialect, "runtime-b", "worker-b")
	if err != nil {
		t.Fatal(err)
	}

	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	producer = requestcontext.WithWorkspaceID(producer, "workspace-a")
	due := schedulermodulehost.DueTrigger{
		Definition: schedulersdk.Definition{
			Key: "nightly", Revision: "v1",
			Target: schedulersdk.TargetRef{Type: "runtime_operation", Owner: "records", Operation: "sync", Payload: json.RawMessage(`{"customer":"acme","password":"password-value","authorization":"Bearer secret-token"}`)},
		},
		ScheduledFor: time.Now().UTC().Add(-time.Second),
		Metadata:     json.RawMessage(`{"tenant_note":"safe","api_key":"secret-token"}`),
	}
	run, claimed, err := store.Claim(producer, due, time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim=%v run=%+v err=%v", claimed, run, err)
	}
	var durableMetadata string
	if err = db.QueryRowContext(t.Context(), `SELECT metadata_json FROM _scheduler_runs WHERE runtime_id = ? AND run_id = ?`, "runtime-a", run.RunID).Scan(&durableMetadata); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(durableMetadata, traceID.String()) || !strings.Contains(durableMetadata, run.RunID) {
		t.Fatalf("durable async trace identity missing: %s", durableMetadata)
	}

	attempt := 1
	request := monitoringcontract.TraceDetailRequest{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           "scheduler", OwnerExecutionID: run.RunID,
		ContentReference: monitoringmodel.ContentReference("run", run.RunID),
		SpanKind:         "scheduler", OperationKey: "scheduler.run.dispatch", Attempt: &attempt,
	}
	principal := monitoringcontract.TraceDetailPrincipal{WorkspaceID: "workspace-a", SubjectID: "operator", RequestID: strings.Repeat("a", 32)}
	detail, err := store.SchedulerTraceDetail(t.Context(), request, principal)
	if err != nil {
		t.Fatal(err)
	}
	if err = detail.ValidateFor(request); err != nil {
		t.Fatalf("invalid detail: %v\n%+v", err, detail)
	}
	encoded, _ := json.Marshal(detail)
	text := string(encoded)
	for _, forbidden := range []string{"password-value", "secret-token", traceID.String(), spanID.String(), telemetry.AsyncPayloadKey, "worker-a"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("sensitive/internal value %q escaped into detail: %s", forbidden, text)
		}
	}
	if !strings.Contains(text, `safe`) || !strings.Contains(text, `acme`) {
		t.Fatalf("authorized application evidence missing: %s", text)
	}

	if err = store.Fail(t.Context(), run, errors.New("downstream failed"), time.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	secondTraceID, _ := trace.TraceIDFromHex("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	secondSpanID, _ := trace.SpanIDFromHex("bbbbbbbbbbbbbbbb")
	secondProducer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: secondTraceID, SpanID: secondSpanID, TraceFlags: trace.FlagsSampled}))
	retry, retryClaimed, err := store.Claim(secondProducer, due, time.Minute)
	if err != nil || !retryClaimed || retry.Trigger.Attempt != 2 {
		t.Fatalf("retry claimed=%v run=%+v err=%v", retryClaimed, retry, err)
	}
	if err = db.QueryRowContext(t.Context(), `SELECT metadata_json FROM _scheduler_runs WHERE runtime_id = ? AND run_id = ?`, "runtime-a", run.RunID).Scan(&durableMetadata); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(durableMetadata, traceID.String()) || strings.Contains(durableMetadata, secondTraceID.String()) {
		t.Fatalf("retry replaced original async trace identity: %s", durableMetadata)
	}

	if _, err = otherRuntime.SchedulerTraceDetail(t.Context(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorNotFound {
		t.Fatalf("cross-runtime lookup err=%v", err)
	}
	request.ContentReference = monitoringmodel.ContentReference("run", "invented")
	if _, err = store.SchedulerTraceDetail(t.Context(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorNotFound {
		t.Fatalf("invented reference err=%v", err)
	}
	request.ContentReference = monitoringmodel.ContentReference("run", run.RunID)
	request.Attempt = nil
	if _, err = store.SchedulerTraceDetail(context.Background(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorInvalid {
		t.Fatalf("missing attempt err=%v", err)
	}
}
