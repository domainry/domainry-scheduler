package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/domainry/domainry-foundation/entityid"
	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	sharedworkerscope "github.com/domainry/domainry-foundation/workerscope"
	"github.com/domainry/domainry-orm/query"
	schedulersdk "github.com/domainry/domainry-scheduler-sdk"
	"github.com/domainry/domainry-scheduler-sdk/modulehost"
	schedulerpersistence "github.com/domainry/domainry-scheduler-sdk/persistence"
	"github.com/domainry/domainry-scheduler-sdk/schedule"
)

type Store struct {
	db                  modulehost.Database
	dialect             modulehost.Dialect
	runtimeID, workerID string
	capacityMu          sync.RWMutex
	maxPendingTriggers  int
	workerScopes        *sharedworkerscope.Store
}

const (
	definitionStateSourceRuntime = "runtime_definition"
	definitionStateSourcePlan    = "scheduled_plan"
	schedulerCapacityOwner       = sharedworkerscope.OwnerSchedulerTriggerCapacity
	schedulerCapacityRecovery    = "transactional_guard"
)

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func New(db modulehost.Database, dialect modulehost.Dialect, runtimeID, workerID string) (*Store, error) {
	if db == nil {
		return nil, fmt.Errorf("Scheduler database is required")
	}
	if dialect == nil {
		return nil, fmt.Errorf("Scheduler database dialect is required")
	}
	runtimeID, workerID = strings.TrimSpace(runtimeID), strings.TrimSpace(workerID)
	if runtimeID == "" || workerID == "" {
		return nil, fmt.Errorf("Scheduler runtime and worker identity are required")
	}
	defaults := schedulersdk.NormalizeWorkerConfig(schedulersdk.WorkerConfig{})
	return &Store{db: db, dialect: dialect, runtimeID: runtimeID, workerID: workerID, maxPendingTriggers: defaults.MaxPendingTriggers, workerScopes: sharedworkerscope.NewStore(db, dialect)}, nil
}

func (s *Store) ConfigureTriggerBacklogLimit(limit int) error {
	if limit < 1 || limit > 1_000_000 {
		return fmt.Errorf("Scheduler trigger backlog limit must be between 1 and 1000000")
	}
	s.capacityMu.Lock()
	s.maxPendingTriggers = limit
	s.capacityMu.Unlock()
	return nil
}

func (s *Store) triggerBacklogLimit() int {
	s.capacityMu.RLock()
	defer s.capacityMu.RUnlock()
	return s.maxPendingTriggers
}

func (s *Store) pendingTriggerCount(ctx context.Context, source modulehost.Queryer) (int, error) {
	statement, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").
		Projections(query.Project(query.CountAll())).
		Where(query.And(query.Equal("runtime_id", s.runtimeID), query.In("status", "leased", "retrying"))).Build()
	if err != nil {
		return 0, err
	}
	var pending int
	err = source.QueryRowContext(ctx, statement, args...).Scan(&pending)
	return pending, err
}

func (s *Store) TriggerBacklog(ctx context.Context) (schedulersdk.TriggerBacklog, error) {
	pending, err := s.pendingTriggerCount(ctx, s.db)
	return schedulersdk.TriggerBacklog{Pending: pending, Limit: s.triggerBacklogLimit()}, err
}

func (s *Store) lockTriggerCapacity(ctx context.Context, tx *sql.Tx) error {
	return s.workerScopes.LockCapacity(ctx, tx, sharedworkerscope.NewIdentity(schedulerCapacityOwner, s.runtimeID), time.Time{})
}

func (s *Store) checkTriggerCapacity(ctx context.Context, tx *sql.Tx) error {
	pending, err := s.pendingTriggerCount(ctx, tx)
	if err != nil {
		return err
	}
	if pending >= s.triggerBacklogLimit() {
		return schedulersdk.ErrTriggerBacklogFull
	}
	return nil
}

func (s *Store) Reconcile(ctx context.Context, d schedulersdk.Definition, next time.Time) error {
	return s.reconcileWith(ctx, s.db, d, next, definitionStateSourceRuntime, true)
}

func (s *Store) ReconcileScheduledPlan(ctx context.Context, d schedulersdk.Definition, next time.Time, enabled bool) error {
	return s.reconcileWith(ctx, s.db, d, next, definitionStateSourcePlan, enabled)
}

func (s *Store) reconcileWith(ctx context.Context, executor sqlExecutor, d schedulersdk.Definition, next time.Time, sourceKind string, enabled bool) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	now := formatTime(time.Now())
	predicate := s.definitionSourceIdentity(d.Key, sourceKind)

	changed, changedArgs, err := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").
		Set("definition_revision", d.Revision).Set("enabled", enabled).Set("definition_json", string(raw)).Set("next_run_at", formatTime(next)).Set("updated_at", now).
		Where(query.And(predicate, query.Or(query.IsNull("definition_revision"), query.NotEqual("definition_revision", d.Revision)))).Build()
	if err != nil {
		return err
	}
	result, err := executor.ExecContext(ctx, changed, changedArgs...)
	if err != nil {
		return err
	}
	affected, _ := result.RowsAffected()
	if affected > 0 {
		return nil
	}
	stableBuilder := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").Set("definition_json", string(raw)).Set("updated_at", now).Where(predicate)
	// A completed one-time plan disables its execution state. Rehydrating the
	// same immutable plan revision must preserve that terminal cursor instead
	// of turning every restart into another due scan. Explicit plan management
	// changes revision before changing enabled state.
	if sourceKind != definitionStateSourcePlan || !enabled {
		stableBuilder.Set("enabled", enabled)
	}
	stable, stableArgs, err := stableBuilder.Build()
	if err != nil {
		return err
	}
	result, err = executor.ExecContext(ctx, stable, stableArgs...)
	if err != nil {
		return err
	}
	affected, _ = result.RowsAffected()
	if affected > 0 {
		return nil
	}
	sourceID := s.runtimeID
	if sourceKind == definitionStateSourcePlan {
		sourceID = strings.TrimPrefix(d.Key, "scheduled-plan:")
	}
	insert, insertArgs, err := query.NewInsertBuilder(s.dialect, "_scheduler_schedules").Columns(
		"runtime_id", "schedule_id", "kind", "source_kind", "source_id", "definition_revision", "enabled", "definition_json", "next_run_at", "snapshot_revision", "created_at", "updated_at",
	).Values(s.runtimeID, d.Key, sourceKind, sourceKind, sourceID, d.Revision, enabled, string(raw), formatTime(next), int64(0), now, now).Build()
	if err != nil {
		return err
	}
	_, err = executor.ExecContext(ctx, insert, insertArgs...)
	if err == nil {
		return nil
	}
	if !isUnique(err) {
		return err
	}
	result, err = executor.ExecContext(ctx, stable, stableArgs...)
	if err != nil {
		return err
	}
	affected, _ = result.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("Scheduler definition key %q conflicts with another state source", d.Key)
	}
	return nil
}

func (s *Store) DisableMissing(ctx context.Context, active []string, revision int64) error {
	return s.disableMissingWith(ctx, s.db, active, revision)
}

func (s *Store) disableMissingWith(ctx context.Context, executor sqlExecutor, active []string, revision int64) error {
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").Set("enabled", false).Set("snapshot_revision", revision).Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("kind", definitionStateSourceRuntime))).Build()
	if err != nil {
		return err
	}
	if _, err = executor.ExecContext(ctx, update, args...); err != nil {
		return err
	}
	if len(active) == 0 {
		return nil
	}
	values := make([]any, len(active))
	for i, key := range active {
		values[i] = key
	}
	update, args, err = query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").Set("enabled", true).Set("snapshot_revision", revision).Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("kind", definitionStateSourceRuntime), query.In("schedule_id", values...))).Build()
	if err != nil {
		return err
	}
	_, err = executor.ExecContext(ctx, update, args...)
	return err
}

// ApplyDefinitionSnapshot projects one fenced canonical SaaS snapshot into the
// execution state while holding the canonical publication cursor row. A stale
// reader therefore either applies before the newer canonical commit or observes
// the new cursor and performs no writes; it cannot regress the shared worker
// projection after a newer snapshot has committed.
func (s *Store) ApplyDefinitionSnapshot(ctx context.Context, snapshot schedulerpersistence.DefinitionSnapshot, now time.Time) (bool, error) {
	if snapshot.PublisherFence == nil || snapshot.Revision <= 0 || strings.TrimSpace(snapshot.ContentSHA256) == "" {
		return false, fmt.Errorf("Scheduler fenced definition projection identity is required")
	}
	if err := snapshot.PublisherFence.Validate(); err != nil {
		return false, err
	}
	if strings.TrimSpace(snapshot.SourceKind) != runtimeDefinitionSourceKind || strings.TrimSpace(snapshot.SourceID) != s.runtimeID {
		return false, fmt.Errorf("Scheduler fenced definition projection does not match the bound Runtime application")
	}
	contentHash, err := schedulersdk.DefinitionSnapshotContentSHA256(snapshot.Definitions)
	if err != nil {
		return false, err
	}
	if contentHash != snapshot.ContentSHA256 {
		return false, fmt.Errorf("Scheduler fenced definition projection content hash is inconsistent")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	current, err := s.lockDefinitionSnapshotCursor(ctx, tx, snapshot)
	if err != nil || !current {
		return false, err
	}
	active := make([]string, 0, len(snapshot.Definitions))
	for _, definition := range snapshot.Definitions {
		definition = definition.Normalize()
		if err := definition.Validate(); err != nil {
			return false, err
		}
		if err := schedule.Validate(definition.Schedule); err != nil {
			return false, fmt.Errorf("scheduler definition %s: %w", definition.Key, err)
		}
		if !strings.EqualFold(strings.TrimSpace(definition.Status), "enabled") {
			continue
		}
		active = append(active, definition.Key)
		next := schedule.NextSchedule(definition.Schedule, now)
		if !definition.InitialNextRunAt.IsZero() && definition.InitialNextRunAt.Before(next) {
			next = definition.InitialNextRunAt.UTC()
		}
		if err := s.reconcileWith(ctx, tx, definition, next, definitionStateSourceRuntime, true); err != nil {
			return false, err
		}
	}
	if err := s.disableMissingWith(ctx, tx, active, snapshot.Revision); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) lockDefinitionSnapshotCursor(ctx context.Context, tx *sql.Tx, snapshot schedulerpersistence.DefinitionSnapshot) (bool, error) {
	fence := *snapshot.PublisherFence
	predicate := query.And(
		query.Equal("runtime_id", s.runtimeID), query.Equal("schedule_id", definitionProjectionScheduleID), query.Equal("kind", definitionProjectionKind),
	)
	// The idempotent write locks the execution-projection cursor that was
	// advanced atomically with the shared Definition CAS. A stale reader can no
	// longer project after a newer canonical snapshot commits.
	lockStatement, lockArgs, err := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").
		Set("snapshot_revision", snapshot.Revision).Where(query.And(
		predicate, query.Equal("publication_generation", fence.Generation), query.Equal("publication_session_sha256", fence.SessionSHA256),
		query.Equal("snapshot_revision", snapshot.Revision), query.Equal("publication_content_sha256", snapshot.ContentSHA256),
	)).Build()
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, lockStatement, lockArgs...); err != nil {
		return false, err
	}
	selectStatement, selectArgs, err := query.NewSelectBuilder(s.dialect, "_scheduler_schedules").Columns(
		"publication_generation", "publication_session_sha256", "snapshot_revision", "publication_content_sha256",
	).Where(predicate).Build()
	if err != nil {
		return false, err
	}
	var generation uint64
	var sessionHash string
	var revision int64
	var contentHash string
	if err := tx.QueryRowContext(ctx, selectStatement, selectArgs...).Scan(&generation, &sessionHash, &revision, &contentHash); err != nil {
		if err == sql.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	return generation == fence.Generation && sessionHash == fence.SessionSHA256 && revision == snapshot.Revision && contentHash == snapshot.ContentSHA256, nil
}

func (s *Store) Reschedule(ctx context.Context, key string, nextRunAt time.Time, _ string) error {
	key = strings.TrimSpace(key)
	if key == "" || nextRunAt.IsZero() {
		return fmt.Errorf("Scheduler definition key and next run time are required")
	}
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").
		Set("next_run_at", formatTime(nextRunAt.UTC())).Set("updated_at", formatTime(time.Now().UTC())).
		Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("schedule_id", key))).Build()
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, update, args...)
	if err != nil {
		return err
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return fmt.Errorf("Scheduler definition %q is not reconciled", key)
	}
	return nil
}

func (s *Store) Due(ctx context.Context, now time.Time, limit int) ([]modulehost.DueTrigger, error) {
	if limit <= 0 {
		limit = 25
	}
	at := formatTime(now)
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_schedules").Columns("definition_json", "next_run_at").Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("enabled", true), query.IsNotNull("definition_json"), query.LessThanOrEqual("next_run_at", at))).OrderBy(query.Ascending("next_run_at")).Limit(limit).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, queryValue, args...)
	if err != nil {
		return nil, err
	}
	states, err := scanDueRows(rows)
	if err != nil {
		return nil, err
	}
	result := make([]modulehost.DueTrigger, 0, limit)
	for _, state := range states {
		remaining := limit - len(result)
		if remaining <= 0 {
			break
		}
		resolution := schedule.ResolveMisfire(state.Definition.Schedule, state.Definition.Policy, state.Cursor, now, remaining)
		if len(resolution.Windows) == 0 {
			if !resolution.CursorAfter.IsZero() || resolution.Disable {
				if _, err := s.fastForwardMisfire(ctx, state.Definition, state.Cursor, resolution.CursorAfter, resolution.Disable, now); err != nil {
					return nil, err
				}
			}
			continue
		}
		for index, window := range resolution.Windows {
			item := modulehost.DueTrigger{Definition: state.Definition, ScheduledFor: window, ExpectedCursor: window}
			if index == len(resolution.Windows)-1 {
				item.NextRunAt = resolution.CursorAfter
			}
			result = append(result, item)
		}
	}
	remaining := limit - len(result)
	if remaining <= 0 {
		return result, nil
	}
	retryQuery, retryArgs, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns("definition_key", "scheduled_for").Where(query.And(
		query.Equal("runtime_id", s.runtimeID),
		query.Or(
			query.And(query.Equal("status", "retrying"), query.LessThanOrEqual("next_retry_at", at)),
			query.And(query.Equal("status", "leased"), query.LessThanOrEqual("lease_expires_at", at)),
		),
	)).OrderBy(query.Ascending("scheduled_for")).Limit(remaining).Build()
	if err != nil {
		return nil, err
	}
	retries, err := s.db.QueryContext(ctx, retryQuery, retryArgs...)
	if err != nil {
		return nil, err
	}
	defer retries.Close()
	for retries.Next() {
		var key string
		var scheduled int64
		if err := retries.Scan(&key, &scheduled); err != nil {
			return nil, err
		}
		definition, found, err := s.definition(ctx, key)
		if err != nil {
			return nil, err
		}
		if found {
			result = append(result, modulehost.DueTrigger{Definition: definition, ScheduledFor: parseTime(scheduled)})
		}
	}
	return result, retries.Err()
}

type dueDefinitionState struct {
	Definition schedulersdk.Definition
	Cursor     time.Time
}

func scanDueRows(rows *sql.Rows) ([]dueDefinitionState, error) {
	defer rows.Close()
	var result []dueDefinitionState
	for rows.Next() {
		var raw string
		var due int64
		if err := rows.Scan(&raw, &due); err != nil {
			return nil, err
		}
		var definition schedulersdk.Definition
		if err := json.Unmarshal([]byte(raw), &definition); err != nil {
			return nil, err
		}
		result = append(result, dueDefinitionState{Definition: definition, Cursor: parseTime(due)})
	}
	return result, rows.Err()
}

func (s *Store) fastForwardMisfire(ctx context.Context, definition schedulersdk.Definition, expected, next time.Time, disable bool, now time.Time) (bool, error) {
	if next.IsZero() {
		next = expected
	}
	builder := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").
		Set("next_run_at", formatTime(next)).Set("last_run_at", formatTime(expected)).Set("last_run_status", "misfire_skipped").Set("updated_at", formatTime(now)).
		Where(query.And(s.definitionIdentity(definition.Key), query.Equal("enabled", true), query.Equal("next_run_at", formatTime(expected))))
	if disable {
		builder.Set("enabled", false)
	}
	statement, args, err := builder.Build()
	if err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return false, err
	}
	affected, _ := result.RowsAffected()
	return affected == 1, nil
}

func (s *Store) Claim(ctx context.Context, due modulehost.DueTrigger, ttl time.Duration) (schedulersdk.Run, bool, error) {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	now := time.Now().UTC()
	id, err := entityid.New("run")
	if err != nil {
		return schedulersdk.Run{}, false, err
	}
	due.Metadata = schedulerDurableMetadata(requestcontext.WithOwnerExecutionID(ctx, id), due.Metadata)
	target, _ := json.Marshal(due.Definition.Target)
	windowKey := due.ScheduledFor.UTC().Format(time.RFC3339)
	insert, args, err := query.NewInsertBuilder(s.dialect, "_scheduler_runs").Columns("run_id", "runtime_id", "definition_key", "definition_revision", "scheduled_for", "window_key", "target_json", "metadata_json", "status", "attempt", "lease_owner", "lease_expires_at", "fencing_token", "created_at", "updated_at").Values(id, s.runtimeID, due.Definition.Key, due.Definition.Revision, formatTime(due.ScheduledFor), windowKey, string(target), nullable(string(due.Metadata)), "leased", 1, s.workerID, formatTime(now.Add(ttl)), int64(1), formatTime(now), formatTime(now)).Build()
	if err != nil {
		return schedulersdk.Run{}, false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return schedulersdk.Run{}, false, err
	}
	defer tx.Rollback()
	if err = s.lockTriggerCapacity(ctx, tx); err != nil {
		return schedulersdk.Run{}, false, err
	}
	existingQuery, existingArgs, buildErr := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns("run_id").Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("definition_key", due.Definition.Key), query.Equal("scheduled_for", formatTime(due.ScheduledFor)))).Build()
	if buildErr != nil {
		return schedulersdk.Run{}, false, buildErr
	}
	var existingID string
	if existingErr := tx.QueryRowContext(ctx, existingQuery, existingArgs...).Scan(&existingID); existingErr == nil {
		_ = tx.Rollback()
		run, claimed, takeErr := s.takeExpired(ctx, existingID, ttl, now)
		if takeErr != nil || claimed {
			return run, claimed, takeErr
		}
		run, getErr := s.get(ctx, existingID)
		return run, false, getErr
	} else if existingErr != sql.ErrNoRows {
		return schedulersdk.Run{}, false, existingErr
	}
	if err = s.checkTriggerCapacity(ctx, tx); err != nil {
		return schedulersdk.Run{}, false, err
	}
	if _, err = tx.ExecContext(ctx, insert, args...); err != nil {
		if !isUnique(err) {
			return schedulersdk.Run{}, false, err
		}
		_ = tx.Rollback()
		existingID, lookupErr := s.runIDForWindow(ctx, s.db, due.Definition.Key, due.ScheduledFor)
		if lookupErr != nil {
			return schedulersdk.Run{}, false, lookupErr
		}
		run, claimed, takeErr := s.takeExpired(ctx, existingID, ttl, now)
		if takeErr != nil || claimed {
			return run, claimed, takeErr
		}
		run, getErr := s.get(ctx, existingID)
		return run, false, getErr
	}
	if !due.ExpectedCursor.IsZero() {
		advanced, err := s.advanceCursorWith(ctx, tx, due.Definition, due.ExpectedCursor, due.NextRunAt, now, "leased")
		if err != nil {
			return schedulersdk.Run{}, false, err
		}
		if !advanced {
			return schedulersdk.Run{}, false, nil
		}
	}
	if err = tx.Commit(); err != nil {
		return schedulersdk.Run{}, false, err
	}
	run, err := s.get(ctx, id)
	return run, err == nil, err
}

// schedulerDurableMetadata persists only the Foundation-owned async Trace
// link next to the existing Scheduler metadata. The link is added only when
// the producer context contains a valid span and it never overwrites a link
// that was already persisted for an earlier attempt.
func schedulerDurableMetadata(ctx context.Context, raw json.RawMessage) json.RawMessage {
	payload := map[string]any{}
	if len(raw) > 0 && json.Unmarshal(raw, &payload) != nil {
		return append(json.RawMessage(nil), raw...)
	}
	payload = telemetry.EnsureAsyncPayload(ctx, payload)
	if len(payload) == 0 {
		return append(json.RawMessage(nil), raw...)
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return append(json.RawMessage(nil), raw...)
	}
	return encoded
}

func (s *Store) runIDForWindow(ctx context.Context, source modulehost.Queryer, definitionKey string, scheduledFor time.Time) (string, error) {
	statement, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns("run_id").Where(query.And(
		query.Equal("runtime_id", s.runtimeID), query.Equal("definition_key", definitionKey), query.Equal("scheduled_for", formatTime(scheduledFor)),
	)).Build()
	if err != nil {
		return "", err
	}
	var runID string
	err = source.QueryRowContext(ctx, statement, args...).Scan(&runID)
	return runID, err
}

func (s *Store) takeExpired(ctx context.Context, id string, ttl time.Duration, now time.Time) (schedulersdk.Run, bool, error) {
	predicate := query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", id), query.Or(query.And(query.Equal("status", "leased"), query.LessThanOrEqual("lease_expires_at", formatTime(now))), query.And(query.Equal("status", "retrying"), query.LessThanOrEqual("next_retry_at", formatTime(now)))))
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("status", "leased").Set("lease_owner", s.workerID).Set("lease_expires_at", formatTime(now.Add(ttl))).SetExpression("fencing_token", query.Add(query.Column("fencing_token"), query.Value(1))).SetExpression("attempt", query.Add(query.Column("attempt"), query.Value(1))).Set("updated_at", formatTime(now)).Where(predicate).Build()
	if err != nil {
		return schedulersdk.Run{}, false, err
	}
	result, err := s.db.ExecContext(ctx, update, args...)
	if err != nil {
		return schedulersdk.Run{}, false, err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		return schedulersdk.Run{}, false, nil
	}
	run, err := s.get(ctx, id)
	return run, err == nil, err
}

func (s *Store) Renew(ctx context.Context, run schedulersdk.Run, ttl time.Duration) (schedulersdk.Run, bool, error) {
	now := time.Now().UTC()
	predicate := s.liveLease(run)
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("lease_expires_at", formatTime(now.Add(ttl))).Set("updated_at", formatTime(now)).Where(predicate).Build()
	if err != nil {
		return run, false, err
	}
	result, err := s.db.ExecContext(ctx, update, args...)
	if err != nil {
		return run, false, err
	}
	n, _ := result.RowsAffected()
	if n == 0 {
		return run, false, nil
	}
	run.Lease.ExpiresAt = now.Add(ttl)
	run.UpdatedAt = now
	return run, true, nil
}
func (s *Store) Accept(ctx context.Context, run schedulersdk.Run, receipt schedulersdk.DownstreamReceipt) error {
	raw, _ := json.Marshal(receipt)
	return s.finish(ctx, run, "succeeded", string(raw), "")
}
func (s *Store) Fail(ctx context.Context, run schedulersdk.Run, failure error, retryAt time.Time) error {
	definition, found, err := s.definition(ctx, run.Trigger.DefinitionKey)
	if err != nil {
		return err
	}
	maxAttempts := 3
	if found && definition.Policy.MaxAttempts > 0 {
		maxAttempts = definition.Policy.MaxAttempts
	}
	terminal := run.Trigger.Attempt >= maxAttempts
	status := "retrying"
	if terminal {
		status = "dead_letter"
	}
	now := time.Now().UTC()
	builder := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("status", status).Set("last_error", failure.Error()).Set("lease_owner", nil).Set("lease_expires_at", nil).Set("updated_at", formatTime(now)).Where(s.liveLease(run))
	if terminal {
		builder.Set("next_retry_at", nil).Set("failed_at", formatTime(now)).Set("dead_letter_resolved_at", nil).
			Set("dead_letter_resolved_by", nil).Set("dead_letter_resolution_operation_id", nil).Set("dead_letter_resolution_reason", nil)
	} else {
		builder.Set("next_retry_at", formatTime(retryAt))
	}
	update, args, err := builder.Build()
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, update, args...)
	if err != nil {
		return err
	}
	n, _ := result.RowsAffected()
	if n != 1 {
		return fmt.Errorf("Scheduler lease lost for run %s", run.RunID)
	}
	return tx.Commit()
}

func (s *Store) List(ctx context.Context, limit int) ([]schedulersdk.Run, error) {
	if limit <= 0 {
		limit = 50
	}
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns("run_id").Where(query.Equal("runtime_id", s.runtimeID)).OrderBy(query.Descending("id")).Limit(limit).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, queryValue, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]schedulersdk.Run, 0, len(ids))
	for _, id := range ids {
		run, err := s.get(ctx, id)
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, nil
}

func (s *Store) Get(ctx context.Context, id string) (schedulersdk.Run, error) {
	return s.get(ctx, strings.TrimSpace(id))
}

func (s *Store) Retry(ctx context.Context, id, reason string) (schedulersdk.Run, error) {
	now := time.Now().UTC()
	resolvedBy, operationID := deadLetterResolutionIdentity(ctx)
	predicate := query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", strings.TrimSpace(id)), query.In("status", "failed", "dead_letter"))
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("status", "retrying").Set("next_retry_at", formatTime(now)).Set("lease_owner", nil).Set("lease_expires_at", nil).
		Set("dead_letter_resolved_at", formatTime(now)).Set("dead_letter_resolved_by", nullable(resolvedBy)).
		Set("dead_letter_resolution_operation_id", nullable(operationID)).Set("dead_letter_resolution_reason", nullable(strings.TrimSpace(reason))).
		Set("updated_at", formatTime(now)).Where(predicate).Build()
	if err != nil {
		return schedulersdk.Run{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return schedulersdk.Run{}, err
	}
	defer tx.Rollback()
	if err = s.lockTriggerCapacity(ctx, tx); err != nil {
		return schedulersdk.Run{}, err
	}
	statusQuery, statusArgs, statusErr := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns("status").Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", strings.TrimSpace(id)))).Build()
	if statusErr != nil {
		return schedulersdk.Run{}, statusErr
	}
	var currentStatus string
	if statusErr = tx.QueryRowContext(ctx, statusQuery, statusArgs...).Scan(&currentStatus); statusErr != nil || currentStatus != "failed" && currentStatus != "dead_letter" {
		return schedulersdk.Run{}, fmt.Errorf("Scheduler run %q is not retryable", id)
	}
	if err = s.checkTriggerCapacity(ctx, tx); err != nil {
		return schedulersdk.Run{}, err
	}
	result, err := tx.ExecContext(ctx, update, args...)
	if err != nil {
		return schedulersdk.Run{}, err
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return schedulersdk.Run{}, fmt.Errorf("Scheduler run %q is not retryable", id)
	}
	if err = tx.Commit(); err != nil {
		return schedulersdk.Run{}, err
	}
	return s.get(ctx, id)
}

var _ modulehost.TriggerBacklogStore = (*Store)(nil)

func (s *Store) Cancel(ctx context.Context, id, reason string) (schedulersdk.Run, error) {
	now := time.Now().UTC()
	predicate := query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", strings.TrimSpace(id)), query.In("status", "leased", "retrying"))
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("status", "cancelled").Set("last_error", nullable(strings.TrimSpace(reason))).Set("next_retry_at", nil).Set("lease_owner", nil).Set("lease_expires_at", nil).SetExpression("fencing_token", query.Add(query.Column("fencing_token"), query.Value(1))).Set("updated_at", formatTime(now)).Where(predicate).Build()
	if err != nil {
		return schedulersdk.Run{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return schedulersdk.Run{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, update, args...)
	if err != nil {
		return schedulersdk.Run{}, err
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return schedulersdk.Run{}, fmt.Errorf("Scheduler run %q is not cancellable", id)
	}
	if err = tx.Commit(); err != nil {
		return schedulersdk.Run{}, err
	}
	return s.get(ctx, id)
}

func (s *Store) DeadLetter(ctx context.Context, runID string) (schedulersdk.DeadLetter, error) {
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns(
		"definition_key", "last_error", "failed_at", "dead_letter_resolved_at", "dead_letter_resolved_by", "dead_letter_resolution_operation_id", "dead_letter_resolution_reason",
	).Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", strings.TrimSpace(runID)), query.IsNotNull("failed_at"))).Build()
	if err != nil {
		return schedulersdk.DeadLetter{}, err
	}
	var definition, reason string
	var failed int64
	var resolved sql.NullInt64
	var resolvedBy, operationID, resolutionReason sql.NullString
	if err = s.db.QueryRowContext(ctx, queryValue, args...).Scan(&definition, &reason, &failed, &resolved, &resolvedBy, &operationID, &resolutionReason); err != nil {
		return schedulersdk.DeadLetter{}, err
	}
	status := "open"
	if resolved.Valid {
		status = "resolved"
	}
	return schedulersdk.DeadLetter{
		RunID: strings.TrimSpace(runID), DefinitionKey: definition, Status: status, Reason: reason,
		FailedAt: parseTime(failed), ResolvedAt: parseOptionalTime(resolved), ResolvedBy: resolvedBy.String,
		ResolutionOperationID: operationID.String, ResolutionReason: resolutionReason.String,
	}, nil
}

func (s *Store) DeadLetters(ctx context.Context, limit int) ([]schedulersdk.DeadLetter, error) {
	if limit <= 0 {
		limit = 50
	}
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").
		Columns("run_id", "definition_key", "last_error", "failed_at", "dead_letter_resolved_at", "dead_letter_resolved_by", "dead_letter_resolution_operation_id", "dead_letter_resolution_reason").
		Where(query.And(query.Equal("runtime_id", s.runtimeID), query.IsNotNull("failed_at"))).
		OrderBy(query.Descending("failed_at")).Limit(limit).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, queryValue, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]schedulersdk.DeadLetter, 0)
	for rows.Next() {
		var runID, definition, reason string
		var failed int64
		var resolved sql.NullInt64
		var resolvedBy, operationID, resolutionReason sql.NullString
		if err := rows.Scan(&runID, &definition, &reason, &failed, &resolved, &resolvedBy, &operationID, &resolutionReason); err != nil {
			return nil, err
		}
		status := "open"
		if resolved.Valid {
			status = "resolved"
		}
		items = append(items, schedulersdk.DeadLetter{
			RunID: runID, DefinitionKey: definition, Status: status, Reason: reason,
			FailedAt: parseTime(failed), ResolvedAt: parseOptionalTime(resolved), ResolvedBy: resolvedBy.String,
			ResolutionOperationID: operationID.String, ResolutionReason: resolutionReason.String,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func (s *Store) ResolveDeadLetter(ctx context.Context, runID, reason string) (schedulersdk.DeadLetter, error) {
	now := time.Now().UTC()
	resolvedBy, operationID := deadLetterResolutionIdentity(ctx)
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("dead_letter_resolved_at", formatTime(now)).
		Set("dead_letter_resolved_by", nullable(resolvedBy)).Set("dead_letter_resolution_operation_id", nullable(operationID)).
		Set("dead_letter_resolution_reason", nullable(strings.TrimSpace(reason))).Set("updated_at", formatTime(now)).
		Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", strings.TrimSpace(runID)), query.IsNotNull("failed_at"), query.IsNull("dead_letter_resolved_at"))).Build()
	if err != nil {
		return schedulersdk.DeadLetter{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return schedulersdk.DeadLetter{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, update, args...)
	if err != nil {
		return schedulersdk.DeadLetter{}, err
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return schedulersdk.DeadLetter{}, fmt.Errorf("Scheduler dead letter %q is not open", runID)
	}
	if err = tx.Commit(); err != nil {
		return schedulersdk.DeadLetter{}, err
	}
	return s.DeadLetter(ctx, runID)
}

func (s *Store) RequeueDeadLetter(ctx context.Context, runID, reason string) (schedulersdk.Run, error) {
	if _, err := s.DeadLetter(ctx, runID); err != nil {
		return schedulersdk.Run{}, err
	}
	return s.Retry(ctx, runID, reason)
}

func (s *Store) finish(ctx context.Context, run schedulersdk.Run, status, receipt, lastError string) error {
	update, args, err := query.NewUpdateBuilder(s.dialect, "_scheduler_runs").Set("status", status).Set("receipt_json", nullable(receipt)).Set("last_error", nullable(lastError)).Set("lease_owner", nil).Set("lease_expires_at", nil).Set("updated_at", formatTime(time.Now())).Where(s.liveLease(run)).Build()
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, update, args...)
	if err != nil {
		return err
	}
	n, _ := result.RowsAffected()
	if n != 1 {
		return fmt.Errorf("Scheduler lease lost for run %s", run.RunID)
	}
	return tx.Commit()
}

func (s *Store) get(ctx context.Context, id string) (schedulersdk.Run, error) {
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Columns("id", "run_id", "definition_key", "definition_revision", "scheduled_for", "window_key", "target_json", "metadata_json", "status", "attempt", "lease_owner", "lease_expires_at", "fencing_token", "next_retry_at", "receipt_json", "last_error", "created_at", "updated_at").Where(query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", id))).Build()
	if err != nil {
		return schedulersdk.Run{}, err
	}
	var physicalID int64
	var runID, def, rev, window, target, status string
	var scheduled, created, updated int64
	var metadata, owner, receipt, last sql.NullString
	var expires, nextRetry sql.NullInt64
	var attempt int
	var token int64
	if err = s.db.QueryRowContext(ctx, queryValue, args...).Scan(&physicalID, &runID, &def, &rev, &scheduled, &window, &target, &metadata, &status, &attempt, &owner, &expires, &token, &nextRetry, &receipt, &last, &created, &updated); err != nil {
		return schedulersdk.Run{}, err
	}
	var targetRef schedulersdk.TargetRef
	_ = json.Unmarshal([]byte(target), &targetRef)
	var rc schedulersdk.DownstreamReceipt
	_ = json.Unmarshal([]byte(receipt.String), &rc)
	scheduledFor := parseTime(scheduled)
	eligibleAt := scheduledFor
	if nextRetry.Valid {
		eligibleAt = parseTime(nextRetry.Int64)
	}
	return schedulersdk.Run{ID: physicalID, RunID: runID, Trigger: schedulersdk.Trigger{RunID: runID, DefinitionKey: def, DefinitionRev: rev, ScheduledFor: scheduledFor, WindowKey: window, Target: targetRef, IdempotencyKey: runIdempotencyKey(s.runtimeID, def, scheduledFor), Attempt: attempt, Metadata: json.RawMessage(metadata.String)}, EligibleAt: eligibleAt, Lease: schedulersdk.Lease{Owner: owner.String, Token: token, ExpiresAt: parseOptionalTime(expires)}, Status: status, DownstreamReceipt: rc, LastError: last.String, CreatedAt: parseTime(created), UpdatedAt: parseTime(updated)}, nil
}

func (s *Store) definition(ctx context.Context, key string) (schedulersdk.Definition, bool, error) {
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_schedules").Columns("definition_json").Where(s.definitionIdentity(key)).Build()
	if err != nil {
		return schedulersdk.Definition{}, false, err
	}
	var raw string
	err = s.db.QueryRowContext(ctx, queryValue, args...).Scan(&raw)
	if err == sql.ErrNoRows {
		return schedulersdk.Definition{}, false, nil
	}
	if err != nil {
		return schedulersdk.Definition{}, false, err
	}
	var value schedulersdk.Definition
	err = json.Unmarshal([]byte(raw), &value)
	return value, err == nil, err
}
func (s *Store) advanceCursor(ctx context.Context, d schedulersdk.Definition, scheduled, next, now time.Time, status string) (bool, error) {
	return s.advanceCursorWith(ctx, s.db, d, scheduled, next, now, status)
}
func (s *Store) advanceCursorWith(ctx context.Context, executor sqlExecutor, d schedulersdk.Definition, scheduled, next, now time.Time, status string) (bool, error) {
	disable := schedule.Type(schedule.Data(d.Schedule)) == "once"
	if next.IsZero() && !disable {
		next = schedule.NextSchedule(d.Schedule, scheduled)
	}
	if next.IsZero() {
		next = scheduled
	}
	builder := query.NewUpdateBuilder(s.dialect, "_scheduler_schedules").Set("next_run_at", formatTime(next)).Set("last_run_at", formatTime(scheduled)).Set("last_run_status", status).Set("updated_at", formatTime(now)).Where(query.And(s.definitionIdentity(d.Key), query.Equal("enabled", true), query.Equal("next_run_at", formatTime(scheduled))))
	if disable {
		builder.Set("enabled", false)
	}
	update, args, err := builder.Build()
	if err != nil {
		return false, err
	}
	result, err := executor.ExecContext(ctx, update, args...)
	if err != nil {
		return false, err
	}
	affected, _ := result.RowsAffected()
	return affected == 1, nil
}
func (s *Store) definitionIdentity(key string) query.Predicate {
	return query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("schedule_id", strings.TrimSpace(key)))
}
func (s *Store) definitionSourceIdentity(key, sourceKind string) query.Predicate {
	return query.And(s.definitionIdentity(key), query.Equal("source_kind", sourceKind))
}
func (s *Store) liveLease(run schedulersdk.Run) query.Predicate {
	return query.And(query.Equal("runtime_id", s.runtimeID), query.Equal("run_id", run.RunID), query.Equal("lease_owner", run.Lease.Owner), query.Equal("fencing_token", run.Lease.Token), query.Equal("status", "leased"))
}
func runIdempotencyKey(runtimeID, definitionKey string, scheduledFor time.Time) string {
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", runtimeID, definitionKey, scheduledFor.UTC().UnixMilli())))
	return fmt.Sprintf("sched_%x", digest[:16])
}
func nullable(value string) any {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return value
}

func deadLetterResolutionIdentity(ctx context.Context) (string, string) {
	actor := strings.TrimSpace(requestcontext.ActorID(ctx))
	operationID := strings.TrimSpace(requestcontext.OwnerExecutionID(ctx))
	if operationID == "" {
		operationID = strings.TrimSpace(requestcontext.RequestID(ctx))
	}
	return actor, operationID
}

func formatTime(v time.Time) int64 {
	if v.IsZero() {
		return 0
	}
	return v.UTC().UnixMilli()
}
func parseTime(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v).UTC()
}
func parseOptionalTime(v sql.NullInt64) time.Time {
	if !v.Valid {
		return time.Time{}
	}
	return parseTime(v.Int64)
}
func isUnique(err error) bool {
	if err == nil {
		return false
	}
	v := strings.ToLower(err.Error())
	return strings.Contains(v, "unique") || strings.Contains(v, "duplicate") || strings.Contains(v, "constraint")
}

var _ modulehost.RunStore = (*Store)(nil)
