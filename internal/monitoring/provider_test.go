package monitoring

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
)

type persistenceStub struct {
	snapshot monitoringmodel.PersistenceSnapshot
}

func (stub persistenceStub) SchedulerMonitoringSnapshot(context.Context, time.Time) (monitoringmodel.PersistenceSnapshot, error) {
	return stub.snapshot, nil
}

type traceDetailPersistenceStub struct {
	persistenceStub
	request   monitoringcontract.TraceDetailRequest
	principal monitoringcontract.TraceDetailPrincipal
}

func (stub *traceDetailPersistenceStub) SchedulerTraceDetail(_ context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	stub.request, stub.principal = request, principal
	content := json.RawMessage(`{"status":"succeeded"}`)
	digest := sha256.Sum256(content)
	return monitoringcontract.TraceDetail{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           request.Owner, OwnerExecutionID: request.OwnerExecutionID, ContentReference: request.ContentReference,
		SpanKind: request.SpanKind, Title: "Scheduler run", Redacted: true, RetrievedAt: time.Now().UTC(),
		Sections: []monitoringcontract.TraceDetailSection{{
			Key: "state", Label: "State", MediaType: monitoringcontract.TraceDetailMediaTypeJSON, Content: content,
			PayloadSHA256: hex.EncodeToString(digest[:]), OriginalBytes: int64(len(content)),
		}},
	}, nil
}

func TestProviderPublishesExactSchedulerInventoryAndDurableCapacity(t *testing.T) {
	now := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	provider, err := NewProvider(Sources{
		Persistence: persistenceStub{snapshot: monitoringmodel.PersistenceSnapshot{
			Pending: 8, PendingLimit: 10, LocalLiveLeased: 1, Retrying: 2, ExpiredLeased: 1, OpenDeadLetters: 1,
			OldestPendingAt: now.Add(-10 * time.Minute), OldestActionableAt: now.Add(-8 * time.Minute),
			Arrivals: 12, Completions: 10, CompletionTotal: 10, CompletionGood: 9, CompletionBad: 1,
		}},
		Runtime: func() monitoringmodel.RuntimeSnapshot {
			return monitoringmodel.RuntimeSnapshot{
				WorkerRunning: true, WorkerSlots: 1, ExecutorConfigured: true,
				Executor: monitoringmodel.ExecutorSnapshot{Window: monitoringmodel.ObservationWindow, Total: 10, Failures: 1, LatencyTotal: time.Second},
			}
		},
	}, "module")
	if err != nil {
		t.Fatal(err)
	}
	provider.now = func() time.Time { return now }
	descriptor := provider.Descriptor()
	assertKeys(t, descriptor.CapacityKeys, []string{capacityPendingLimit, capacityWorkerSlots})
	assertKeys(t, descriptor.QueueKeys, []string{queueRun})
	assertKeys(t, descriptor.DependencyKeys, []string{dependencyExecutor})
	assertKeys(t, descriptor.SLOKeys, []string{sloRunCompletion})
	assertKeys(t, descriptor.ControlKeys, []string{controlPause, controlRedrive, controlResume})

	observation, err := provider.Observe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = observation.Validate(); err != nil {
		t.Fatalf("invalid observation: %v\n%+v", err, observation)
	}
	if observation.Capacities[0].Current == nil || *observation.Capacities[0].Current != 8 || *observation.Capacities[0].ConfiguredLimit != 10 {
		t.Fatalf("pending admission capacity was not preserved: %+v", observation.Capacities[0])
	}
	if observation.Capacities[1].Current == nil || *observation.Capacities[1].Current != 1 || *observation.Capacities[1].ConfiguredLimit != 1 {
		t.Fatalf("worker capacity invented batch parallelism: %+v", observation.Capacities[1])
	}
	if observation.Queues[0].Depth == nil || *observation.Queues[0].Depth != 4 || observation.Queues[0].State != monitoringcontract.QueueStateNotConverging {
		t.Fatalf("retry/expired/dead-letter recovery work was not exposed: %+v", observation.Queues[0])
	}
	if observation.Dependencies[0].State != monitoringcontract.DependencyDegraded || observation.Status != monitoringcontract.OwnerStatusDegraded {
		t.Fatalf("executor failures were not surfaced: %+v", observation)
	}
}

func TestProviderDoesNotReportStoppedWorkerAsZeroUsage(t *testing.T) {
	provider, err := NewProvider(Sources{
		Persistence: persistenceStub{snapshot: monitoringmodel.PersistenceSnapshot{PendingLimit: 100}},
		Runtime: func() monitoringmodel.RuntimeSnapshot {
			return monitoringmodel.RuntimeSnapshot{WorkerSlots: 1, ExecutorConfigured: true}
		},
	}, "saas")
	if err != nil {
		t.Fatal(err)
	}
	observation, err := provider.Observe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	worker := observation.Capacities[1]
	if worker.Meta.Availability != monitoringcontract.AvailabilityUnknown || worker.Current != nil || worker.ConfiguredLimit != nil {
		t.Fatalf("stopped worker masqueraded as known zero capacity: %+v", worker)
	}
}

func TestProviderRoutesTraceDetailOnlyToSchedulerSource(t *testing.T) {
	source := &traceDetailPersistenceStub{}
	provider, err := NewProvider(Sources{Persistence: source}, "module")
	if err != nil {
		t.Fatal(err)
	}
	attempt := 1
	request := monitoringcontract.TraceDetailRequest{
		ContractVersion: monitoringcontract.TraceDetailContractVersion, Owner: ownerScheduler, OwnerExecutionID: "run-1",
		ContentReference: "run:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SpanKind:         "scheduler", OperationKey: "scheduler.run.dispatch", Attempt: &attempt,
	}
	principal := monitoringcontract.TraceDetailPrincipal{WorkspaceID: "workspace-a", SubjectID: "operator", RequestID: "0123456789abcdef0123456789abcdef"}
	detail, err := provider.ResolveTraceDetail(t.Context(), request, principal)
	if err != nil || detail.OwnerExecutionID != request.OwnerExecutionID {
		t.Fatalf("detail=%+v err=%v", detail, err)
	}
	if source.request != request || source.principal != principal {
		t.Fatalf("source request=%+v principal=%+v", source.request, source.principal)
	}
	request.Owner = "agent"
	if _, err = provider.ResolveTraceDetail(t.Context(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorInvalid {
		t.Fatalf("foreign owner err=%v", err)
	}
}

func assertKeys(t *testing.T, actual, expected []string) {
	t.Helper()
	if len(actual) != len(expected) {
		t.Fatalf("keys mismatch: got=%v want=%v", actual, expected)
	}
	for index := range expected {
		if actual[index] != expected[index] {
			t.Fatalf("keys mismatch: got=%v want=%v", actual, expected)
		}
	}
}
