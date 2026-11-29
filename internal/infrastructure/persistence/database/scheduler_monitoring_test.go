package database

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func TestSchedulerMonitoringSnapshotUsesAdmissionAndDurableRunStates(t *testing.T) {
	db, err := sql.Open("sqlite", "file:scheduler-monitoring?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = EnsureSchema(t.Context(), db, "sqlite", ""); err != nil {
		t.Fatal(err)
	}
	dialect, err := Renderer("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewStore(db, dialect, "runtime-a", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ConfigureTriggerBacklogLimit(9); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	insertRun := func(id, status, owner string, createdAt, updatedAt, leaseExpiresAt, nextRetryAt, failedAt, resolvedAt time.Time) {
		t.Helper()
		nullTime := func(value time.Time) any {
			if value.IsZero() {
				return nil
			}
			return value.UnixMilli()
		}
		_, insertErr := db.ExecContext(t.Context(), `INSERT INTO _scheduler_runs
            (run_id, runtime_id, definition_key, definition_revision, scheduled_for, window_key, target_json, status, attempt, lease_owner, lease_expires_at, fencing_token, next_retry_at, failed_at, dead_letter_resolved_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			id, "runtime-a", "definition-"+id, "v1", createdAt.UnixMilli(), "window-"+id, `{}`, status, 1, nullableTest(owner), nullTime(leaseExpiresAt), 1, nullTime(nextRetryAt), nullTime(failedAt), nullTime(resolvedAt), createdAt.UnixMilli(), updatedAt.UnixMilli())
		if insertErr != nil {
			t.Fatal(insertErr)
		}
	}
	insertRun("local-live", "leased", "worker-a", now.Add(-4*time.Minute), now.Add(-time.Minute), now.Add(time.Minute), time.Time{}, time.Time{}, time.Time{})
	insertRun("other-live", "leased", "worker-b", now.Add(-3*time.Minute), now.Add(-time.Minute), now.Add(time.Minute), time.Time{}, time.Time{}, time.Time{})
	insertRun("expired", "leased", "worker-a", now.Add(-10*time.Minute), now.Add(-2*time.Minute), now.Add(-time.Minute), time.Time{}, time.Time{}, time.Time{})
	insertRun("retry-future", "retrying", "", now.Add(-8*time.Minute), now.Add(-2*time.Minute), time.Time{}, now.Add(time.Minute), time.Time{}, time.Time{})
	insertRun("retry-due", "retrying", "", now.Add(-7*time.Minute), now.Add(-2*time.Minute), time.Time{}, now.Add(-time.Minute), time.Time{}, time.Time{})
	insertRun("dead", "dead_letter", "", now.Add(-6*time.Minute), now.Add(-2*time.Minute), time.Time{}, time.Time{}, now.Add(-2*time.Minute), time.Time{})
	insertRun("success", "succeeded", "", now.Add(-4*time.Minute), now.Add(-time.Minute), time.Time{}, time.Time{}, time.Time{}, time.Time{})

	snapshot, err := store.SchedulerMonitoringSnapshot(t.Context(), now)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Pending != 5 || snapshot.PendingLimit != 9 || snapshot.LiveLeased != 2 || snapshot.LocalLiveLeased != 1 || snapshot.ExpiredLeased != 1 {
		t.Fatalf("capacity snapshot does not match admission/leases: %+v", snapshot)
	}
	if snapshot.Retrying != 2 || snapshot.RetryDue != 1 || snapshot.OpenDeadLetters != 1 {
		t.Fatalf("recovery state mismatch: %+v", snapshot)
	}
	if snapshot.Arrivals != 3 || snapshot.Completions != 2 || snapshot.CompletionGood != 1 || snapshot.CompletionBad != 1 || snapshot.CompletionTotal != 2 {
		t.Fatalf("throughput/SLO window mismatch: %+v", snapshot)
	}
	if snapshot.OldestPendingAt != now.Add(-10*time.Minute) || snapshot.OldestActionableAt != now.Add(-10*time.Minute) {
		t.Fatalf("oldest pending/actionable timestamps mismatch: %+v", snapshot)
	}

	other, err := NewStore(db, dialect, "runtime-b", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	otherSnapshot, err := other.SchedulerMonitoringSnapshot(t.Context(), now)
	if err != nil || otherSnapshot.Pending != 0 {
		t.Fatalf("runtime isolation failed: snapshot=%+v err=%v", otherSnapshot, err)
	}
}

func nullableTest(value string) any {
	if value == "" {
		return nil
	}
	return fmt.Sprint(value)
}
