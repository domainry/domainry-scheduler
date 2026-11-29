package monitoring

import (
	"context"
	"fmt"
	"math"
	"time"

	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	monitoringmodulehost "github.com/domainry/domainry-monitoring-sdk/modulehost"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
)

const (
	ownerScheduler             = "scheduler"
	capacityPendingLimit       = "scheduler.pending_limit"
	capacityWorkerSlots        = "scheduler.worker_slots"
	queueRun                   = "scheduler.run"
	dependencyExecutor         = "scheduler.executor"
	sloRunCompletion           = "scheduler.run_completion"
	controlPause               = "scheduler.pause"
	controlRedrive             = "scheduler.redrive"
	controlResume              = "scheduler.resume"
	freshnessSeconds     int64 = 30
)

type PersistenceSource interface {
	SchedulerMonitoringSnapshot(context.Context, time.Time) (monitoringmodel.PersistenceSnapshot, error)
}

type TraceDetailSource interface {
	SchedulerTraceDetail(context.Context, monitoringcontract.TraceDetailRequest, monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error)
}

type Sources struct {
	Persistence PersistenceSource
	Runtime     func() monitoringmodel.RuntimeSnapshot
}

type Provider struct {
	sources    Sources
	descriptor monitoringcontract.OwnerDescriptor
	now        func() time.Time
}

func NewProvider(sources Sources, topology string) (*Provider, error) {
	if sources.Persistence == nil {
		return nil, fmt.Errorf("Scheduler monitoring persistence source is required")
	}
	if topology != "module" && topology != "saas" {
		return nil, fmt.Errorf("Scheduler monitoring topology %q is invalid", topology)
	}
	descriptor := monitoringcontract.SealOwnerDescriptor(monitoringcontract.OwnerDescriptor{
		Owner: ownerScheduler, Module: ownerScheduler, Service: "domainry-scheduler", Topology: topology, FreshnessSeconds: freshnessSeconds,
		CapacityKeys: []string{capacityPendingLimit, capacityWorkerSlots}, QueueKeys: []string{queueRun},
		DependencyKeys: []string{dependencyExecutor}, SLOKeys: []string{sloRunCompletion},
		ControlKeys: []string{controlPause, controlRedrive, controlResume},
	})
	return &Provider{sources: sources, descriptor: descriptor, now: func() time.Time { return time.Now().UTC() }}, nil
}

func (provider *Provider) Descriptor() monitoringcontract.OwnerDescriptor { return provider.descriptor }

func (provider *Provider) ResolveTraceDetail(ctx context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	if err := request.Validate(); err != nil || request.Owner != ownerScheduler {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorInvalid, err)
	}
	if err := principal.Validate(); err != nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorDenied, err)
	}
	source, ok := provider.sources.Persistence.(TraceDetailSource)
	if !ok || source == nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, nil)
	}
	detail, err := source.SchedulerTraceDetail(ctx, request, principal)
	if err != nil {
		return monitoringcontract.TraceDetail{}, err
	}
	if err := detail.ValidateFor(request); err != nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	return detail, nil
}

func (provider *Provider) Observe(ctx context.Context) (monitoringcontract.OwnerObservation, error) {
	observedAt := provider.now().UTC()
	persistence, err := provider.sources.Persistence.SchedulerMonitoringSnapshot(ctx, observedAt)
	if err != nil {
		return monitoringcontract.OwnerObservation{}, err
	}
	runtime := monitoringmodel.RuntimeSnapshot{}
	if provider.sources.Runtime != nil {
		runtime = provider.sources.Runtime()
	}
	observation := monitoringcontract.OwnerObservation{
		Descriptor: provider.descriptor, ObservedAt: observedAt,
		Capacities: []monitoringcontract.CapacityObservation{
			pendingCapacity(persistence, observedAt), workerCapacity(persistence, runtime, observedAt),
		},
		Queues:       []monitoringcontract.QueueObservation{runQueue(persistence, observedAt)},
		Dependencies: []monitoringcontract.DependencyObservation{executorDependency(runtime, observedAt)},
		SLOInputs:    []monitoringcontract.SLOInput{runCompletionSLO(persistence, observedAt)},
		Controls: []monitoringcontract.ControlDescriptor{
			{Key: controlPause, Label: "Pause Scheduler dispatch", Effect: "write", Risk: "medium", Permission: "scheduler.operations.pause"},
			{Key: controlRedrive, Label: "Redrive Scheduler dead letters", Effect: "write", Risk: "high", Permission: "scheduler.operations.redrive"},
			{Key: controlResume, Label: "Resume Scheduler dispatch", Effect: "write", Risk: "medium", Permission: "scheduler.operations.resume"},
		},
	}
	observation.Status = schedulerStatus(observation)
	return observation.Normalize(), nil
}

func pendingCapacity(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.CapacityObservation {
	if snapshot.PendingLimit <= 0 {
		return unknownCapacity(capacityPendingLimit, "backlog", "runs", "scheduler.pending_limit", "scheduler_pending_limit_invalid")
	}
	windowSeconds := monitoringmodel.ObservationWindow.Seconds()
	out := boundedCapacity(capacityPendingLimit, "backlog", "scheduler_trigger_admission", "runs", "scheduler.pending_limit", observedAt, float64(snapshot.Pending), float64(snapshot.PendingLimit), .70, .90)
	out.Meta.WindowSeconds = int64(windowSeconds)
	out.ArrivalRate = monitoringcontract.Number(float64(snapshot.Arrivals) / windowSeconds)
	out.CompletionRate = monitoringcontract.Number(float64(snapshot.Completions) / windowSeconds)
	out.Backlog = monitoringcontract.Number(float64(snapshot.Pending))
	if !snapshot.OldestPendingAt.IsZero() {
		out.OldestAgeSeconds = monitoringcontract.Number(math.Max(observedAt.Sub(snapshot.OldestPendingAt).Seconds(), 0))
	}
	return out
}

func workerCapacity(snapshot monitoringmodel.PersistenceSnapshot, runtime monitoringmodel.RuntimeSnapshot, observedAt time.Time) monitoringcontract.CapacityObservation {
	if runtime.WorkerSlots <= 0 {
		return notConfiguredCapacity(capacityWorkerSlots, "concurrency", "workers", "scheduler.worker_slots")
	}
	if !runtime.WorkerRunning {
		return unknownCapacity(capacityWorkerSlots, "concurrency", "workers", "scheduler.worker_slots", "scheduler_worker_not_running")
	}
	return boundedCapacity(capacityWorkerSlots, "concurrency", "local_worker_leases", "workers", "scheduler.worker_slots", observedAt, float64(snapshot.LocalLiveLeased), float64(runtime.WorkerSlots), .70, .90)
}

func runQueue(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.QueueObservation {
	depth := snapshot.Retrying + snapshot.ExpiredLeased + snapshot.OpenDeadLetters
	windowSeconds := monitoringmodel.ObservationWindow.Seconds()
	arrivalRate := float64(snapshot.Arrivals) / windowSeconds
	completionRate := float64(snapshot.Completions) / windowSeconds
	state := monitoringcontract.QueueStateStable
	switch {
	case snapshot.ExpiredLeased > 0 || snapshot.OpenDeadLetters > 0:
		state = monitoringcontract.QueueStateNotConverging
	case depth > 0 && arrivalRate > completionRate:
		state = monitoringcontract.QueueStateGrowing
	case depth > 0 && completionRate > arrivalRate:
		state = monitoringcontract.QueueStateConverging
	}
	out := monitoringcontract.QueueObservation{
		Key: queueRun, Owner: ownerScheduler,
		Meta:  monitoringcontract.AvailableMeta(observedAt, "scheduler_recovery_work", "runs", int64(windowSeconds)),
		Depth: monitoringcontract.Number(float64(depth)), ArrivalRate: monitoringcontract.Number(arrivalRate), CompletionRate: monitoringcontract.Number(completionRate),
		CapacityKey: capacityPendingLimit, State: state,
	}
	if !snapshot.OldestActionableAt.IsZero() {
		out.OldestAgeSeconds = monitoringcontract.Number(math.Max(observedAt.Sub(snapshot.OldestActionableAt).Seconds(), 0))
	}
	if depth > 0 && completionRate > arrivalRate {
		out.DrainETASeconds = monitoringcontract.Number(float64(depth) / (completionRate - arrivalRate))
	}
	return out
}

func executorDependency(runtime monitoringmodel.RuntimeSnapshot, observedAt time.Time) monitoringcontract.DependencyObservation {
	if !runtime.ExecutorConfigured {
		return monitoringcontract.DependencyObservation{Key: dependencyExecutor, Owner: ownerScheduler, Kind: "executor", Required: true, Meta: monitoringcontract.NotConfiguredMeta("scheduler_dispatcher", "state"), State: monitoringcontract.DependencyNotConfigured}
	}
	window := runtime.Executor.Window
	if window <= 0 {
		window = monitoringmodel.ObservationWindow
	}
	out := monitoringcontract.DependencyObservation{
		Key: dependencyExecutor, Owner: ownerScheduler, Kind: "executor", Required: true,
		Meta: monitoringcontract.AvailableMeta(observedAt, "scheduler_dispatch_calls", "state", int64(window.Seconds())), State: monitoringcontract.DependencyAvailable,
	}
	if runtime.Executor.Total > 0 {
		errorRatio := float64(runtime.Executor.Failures) / float64(runtime.Executor.Total)
		out.ErrorRatio = monitoringcontract.Number(errorRatio)
		out.LatencySeconds = monitoringcontract.Number(runtime.Executor.LatencyTotal.Seconds() / float64(runtime.Executor.Total))
		if errorRatio > .01 {
			out.State = monitoringcontract.DependencyDegraded
		}
	}
	return out
}

func runCompletionSLO(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.SLOInput {
	return monitoringcontract.SLOInput{
		Key: sloRunCompletion, Owner: ownerScheduler,
		Meta:      monitoringcontract.AvailableMeta(observedAt, "scheduler_terminal_outcomes", "runs", int64(monitoringmodel.ObservationWindow.Seconds())),
		Objective: monitoringcontract.Number(.99), Total: monitoringcontract.Number(float64(snapshot.CompletionTotal)),
		Good: monitoringcontract.Number(float64(snapshot.CompletionGood)), Bad: monitoringcontract.Number(float64(snapshot.CompletionBad)),
	}
}

func boundedCapacity(key, kind, source, unit, profile string, observedAt time.Time, current, limit, warning, critical float64) monitoringcontract.CapacityObservation {
	state := monitoringcontract.CapacityStateNormal
	ratio := current / limit
	if ratio >= 1 {
		state = monitoringcontract.CapacityStateExhausted
	} else if ratio >= critical {
		state = monitoringcontract.CapacityStateCritical
	} else if ratio >= warning {
		state = monitoringcontract.CapacityStateWarning
	}
	return monitoringcontract.CapacityObservation{Key: key, Owner: ownerScheduler, ResourceKind: kind, Meta: monitoringcontract.AvailableMeta(observedAt, source, unit, 0), Current: monitoringcontract.Number(current), ConfiguredLimit: monitoringcontract.Number(limit), State: state, ThresholdProfile: profile}
}

func unknownCapacity(key, kind, unit, profile, code string) monitoringcontract.CapacityObservation {
	return monitoringcontract.CapacityObservation{Key: key, Owner: ownerScheduler, ResourceKind: kind, Meta: monitoringcontract.UnknownMeta("scheduler_snapshot", unit, code), State: monitoringcontract.CapacityStateUnknown, ThresholdProfile: profile}
}

func notConfiguredCapacity(key, kind, unit, profile string) monitoringcontract.CapacityObservation {
	return monitoringcontract.CapacityObservation{Key: key, Owner: ownerScheduler, ResourceKind: kind, Meta: monitoringcontract.NotConfiguredMeta("scheduler_snapshot", unit), State: monitoringcontract.CapacityStateUnknown, ThresholdProfile: profile}
}

func schedulerStatus(observation monitoringcontract.OwnerObservation) monitoringcontract.OwnerStatus {
	status := monitoringcontract.OwnerStatusHealthy
	for _, dependency := range observation.Dependencies {
		if dependency.Required && dependency.State == monitoringcontract.DependencyUnavailable {
			return monitoringcontract.OwnerStatusUnavailable
		}
		if dependency.Required && dependency.State != monitoringcontract.DependencyAvailable && dependency.State != monitoringcontract.DependencyNotConfigured {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	for _, capacity := range observation.Capacities {
		if capacity.Meta.Availability == monitoringcontract.AvailabilityUnknown || capacity.State != monitoringcontract.CapacityStateNormal && capacity.State != monitoringcontract.CapacityStateUnknown {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	for _, queue := range observation.Queues {
		if queue.State == monitoringcontract.QueueStateGrowing || queue.State == monitoringcontract.QueueStateNotConverging {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	for _, slo := range observation.SLOInputs {
		if slo.Total != nil && slo.Bad != nil && *slo.Total > 0 && *slo.Bad / *slo.Total > .01 {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	return status
}

var _ monitoringmodulehost.Provider = (*Provider)(nil)
var _ monitoringmodulehost.TraceDetailResolver = (*Provider)(nil)
