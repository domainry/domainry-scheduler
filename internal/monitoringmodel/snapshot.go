package monitoringmodel

import "time"

const ObservationWindow = 5 * time.Minute

type PersistenceSnapshot struct {
	ObservedAt         time.Time
	Pending            int64
	PendingLimit       int64
	LiveLeased         int64
	LocalLiveLeased    int64
	ExpiredLeased      int64
	Retrying           int64
	RetryDue           int64
	OpenDeadLetters    int64
	OldestPendingAt    time.Time
	OldestActionableAt time.Time
	Arrivals           int64
	Completions        int64
	CompletionTotal    int64
	CompletionGood     int64
	CompletionBad      int64
}

type ExecutorSnapshot struct {
	Window       time.Duration
	Total        int64
	Failures     int64
	LatencyTotal time.Duration
}

type RuntimeSnapshot struct {
	WorkerRunning      bool
	WorkerSlots        int64
	ExecutorConfigured bool
	Executor           ExecutorSnapshot
}
