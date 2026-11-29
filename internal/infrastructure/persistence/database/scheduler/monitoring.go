package scheduler

import (
	"context"
	"database/sql"
	"time"

	"github.com/domainry/domainry-orm/query"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
)

func (s *Store) SchedulerMonitoringSnapshot(ctx context.Context, now time.Time) (monitoringmodel.PersistenceSnapshot, error) {
	now = now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMillis := formatTime(now)
	windowStart := formatTime(now.Add(-monitoringmodel.ObservationWindow))
	pending := query.In("status", "leased", "retrying")
	liveLeased := query.And(query.Equal("status", "leased"), query.GreaterThan("lease_expires_at", nowMillis))
	localLiveLeased := query.And(liveLeased, query.Equal("lease_owner", s.workerID))
	expiredLeased := query.And(query.Equal("status", "leased"), query.LessThanOrEqual("lease_expires_at", nowMillis))
	retrying := query.Equal("status", "retrying")
	retryDue := query.And(retrying, query.LessThanOrEqual("next_retry_at", nowMillis))
	openDeadLetters := query.And(query.Equal("status", "dead_letter"), query.IsNull("dead_letter_resolved_at"))
	actionable := query.Or(expiredLeased, retrying, openDeadLetters)
	arrived := query.GreaterThanOrEqual("created_at", windowStart)
	succeeded := query.And(query.Equal("status", "succeeded"), query.GreaterThanOrEqual("updated_at", windowStart))
	failed := query.GreaterThanOrEqual("failed_at", windowStart)
	one := int64(1)
	zero := int64(0)
	count := func(predicate query.Predicate) query.Expression {
		return query.Coalesce(query.Sum(query.CaseWhen(predicate, one).Else(zero)), query.Value(zero))
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_scheduler_runs").Projections(
		query.Project(count(pending)),
		query.Project(count(liveLeased)),
		query.Project(count(localLiveLeased)),
		query.Project(count(expiredLeased)),
		query.Project(count(retrying)),
		query.Project(count(retryDue)),
		query.Project(count(openDeadLetters)),
		query.Project(query.Min(query.CaseWhen(pending, query.Column("created_at")))),
		query.Project(query.Min(query.CaseWhen(actionable, query.Column("created_at")))),
		query.Project(count(arrived)),
		query.Project(count(succeeded)),
		query.Project(count(failed)),
	).Where(query.Equal("runtime_id", s.runtimeID)).Build()
	if err != nil {
		return monitoringmodel.PersistenceSnapshot{}, err
	}
	var out monitoringmodel.PersistenceSnapshot
	var oldestPending, oldestActionable sql.NullInt64
	if err = s.db.QueryRowContext(ctx, statement, args...).Scan(
		&out.Pending,
		&out.LiveLeased,
		&out.LocalLiveLeased,
		&out.ExpiredLeased,
		&out.Retrying,
		&out.RetryDue,
		&out.OpenDeadLetters,
		&oldestPending,
		&oldestActionable,
		&out.Arrivals,
		&out.CompletionGood,
		&out.CompletionBad,
	); err != nil {
		return monitoringmodel.PersistenceSnapshot{}, err
	}
	out.ObservedAt = now
	out.PendingLimit = int64(s.triggerBacklogLimit())
	out.OldestPendingAt = parseOptionalTime(oldestPending)
	out.OldestActionableAt = parseOptionalTime(oldestActionable)
	out.Completions = out.CompletionGood + out.CompletionBad
	out.CompletionTotal = out.Completions
	return out, nil
}
