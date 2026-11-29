package scheduler

import (
	"sync"
	"sync/atomic"
	"time"

	monitoringmodulehost "github.com/domainry/domainry-monitoring-sdk/modulehost"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
)

type executorBucket struct {
	minute       int64
	total        int64
	failures     int64
	latencyNanos int64
}

type serviceMonitoring struct {
	workerRunning atomic.Bool
	mu            sync.Mutex
	buckets       [6]executorBucket
	provider      monitoringmodulehost.Provider
}

func newServiceMonitoring() *serviceMonitoring { return &serviceMonitoring{} }

func (monitoring *serviceMonitoring) recordExecutor(at time.Time, duration time.Duration, err error) {
	minute := at.UTC().Unix() / 60
	index := int(minute % int64(len(monitoring.buckets)))
	monitoring.mu.Lock()
	bucket := &monitoring.buckets[index]
	if bucket.minute != minute {
		*bucket = executorBucket{minute: minute}
	}
	bucket.total++
	bucket.latencyNanos += duration.Nanoseconds()
	if err != nil {
		bucket.failures++
	}
	monitoring.mu.Unlock()
}

func (monitoring *serviceMonitoring) snapshot(now time.Time) monitoringmodel.ExecutorSnapshot {
	cutoffMinute := now.UTC().Add(-monitoringmodel.ObservationWindow).Unix() / 60
	out := monitoringmodel.ExecutorSnapshot{Window: monitoringmodel.ObservationWindow}
	monitoring.mu.Lock()
	defer monitoring.mu.Unlock()
	for _, bucket := range monitoring.buckets {
		if bucket.minute < cutoffMinute {
			continue
		}
		out.Total += bucket.total
		out.Failures += bucket.failures
		out.LatencyTotal += time.Duration(bucket.latencyNanos)
	}
	return out
}

func (b *Service) SetMonitoringProvider(provider monitoringmodulehost.Provider) {
	b.monitoring.mu.Lock()
	b.monitoring.provider = provider
	b.monitoring.mu.Unlock()
}

func (b *Service) MonitoringProvider() monitoringmodulehost.Provider {
	b.monitoring.mu.Lock()
	defer b.monitoring.mu.Unlock()
	return b.monitoring.provider
}

func (b *Service) MonitoringRuntimeSnapshot() monitoringmodel.RuntimeSnapshot {
	return monitoringmodel.RuntimeSnapshot{
		WorkerRunning:      b.monitoring.workerRunning.Load(),
		WorkerSlots:        1,
		ExecutorConfigured: b.host != nil && b.host.Dispatcher() != nil,
		Executor:           b.monitoring.snapshot(time.Now().UTC()),
	}
}
