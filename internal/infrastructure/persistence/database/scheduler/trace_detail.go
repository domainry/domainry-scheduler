package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/domainry/domainry-foundation/secrets"
	"github.com/domainry/domainry-foundation/telemetry"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	"github.com/domainry/domainry-scheduler/internal/monitoringmodel"
)

const (
	schedulerTraceDetailOwner     = "scheduler"
	schedulerTraceDetailSpanKind  = "scheduler"
	schedulerTraceDetailOperation = "scheduler.run.dispatch"
)

// SchedulerTraceDetail resolves one opaque Tempo selector against this
// Store's runtime-scoped run table. The Store never exposes its database or a
// generic lookup port to Monitoring; only a redacted bounded presentation
// crosses the Owner boundary.
func (s *Store) SchedulerTraceDetail(ctx context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	if s == nil || s.db == nil {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, nil)
	}
	if err := request.Validate(); err != nil || request.Owner != schedulerTraceDetailOwner || request.SpanKind != schedulerTraceDetailSpanKind || request.OperationKey != schedulerTraceDetailOperation || strings.TrimSpace(request.OwnerExecutionID) == "" || request.Attempt == nil {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorInvalid, err)
	}
	if err := principal.Validate(); err != nil {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorDenied, err)
	}
	if request.ContentReference != monitoringmodel.ContentReference("run", request.OwnerExecutionID) {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}
	run, err := s.get(ctx, request.OwnerExecutionID)
	if err == sql.ErrNoRows {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}
	if err != nil {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	if *request.Attempt < 1 || *request.Attempt > run.Trigger.Attempt {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}

	metadata := schedulerTraceApplicationMetadata(run.Trigger.Metadata)
	trigger, err := schedulerTraceDetailSection("trigger", "Trigger", map[string]any{
		"definition_key": run.Trigger.DefinitionKey, "definition_revision": run.Trigger.DefinitionRev,
		"scheduled_for": run.Trigger.ScheduledFor, "window_key": run.Trigger.WindowKey,
		"target": run.Trigger.Target, "metadata": metadata,
	})
	if err != nil {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	state, err := schedulerTraceDetailSection("state", "Current durable state", map[string]any{
		"status": run.Status, "requested_attempt": *request.Attempt, "current_attempt": run.Trigger.Attempt,
		"downstream_receipt": run.DownstreamReceipt, "last_error": run.LastError,
		"created_at": run.CreatedAt, "updated_at": run.UpdatedAt,
	})
	if err != nil {
		return monitoringcontract.TraceDetail{}, schedulerTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	return monitoringcontract.TraceDetail{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           request.Owner, OwnerExecutionID: request.OwnerExecutionID, ContentReference: request.ContentReference,
		SpanKind: request.SpanKind, Title: "Scheduler run", Sections: []monitoringcontract.TraceDetailSection{trigger, state},
		Redacted: true, RetrievedAt: time.Now().UTC(),
	}, nil
}

func schedulerTraceApplicationMetadata(raw json.RawMessage) any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var payload map[string]any
	if json.Unmarshal(raw, &payload) != nil {
		return secrets.RedactText(string(raw))
	}
	application, _ := telemetry.ConsumeAsyncPayload(payload)
	return application
}

func schedulerTraceDetailSection(key, label string, value any) (monitoringcontract.TraceDetailSection, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	var decoded any
	if err = json.Unmarshal(raw, &decoded); err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	payload, err := json.Marshal(redactSchedulerTraceValue(decoded))
	if err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	originalBytes, truncated := int64(len(payload)), false
	if len(payload) > monitoringcontract.TraceDetailMaxSectionBytes {
		digest := sha256.Sum256(payload)
		payload, err = json.Marshal(map[string]any{
			"truncated": true, "original_bytes": originalBytes, "content_sha256": hex.EncodeToString(digest[:]),
		})
		if err != nil {
			return monitoringcontract.TraceDetailSection{}, err
		}
		truncated = true
	}
	digest := sha256.Sum256(payload)
	return monitoringcontract.TraceDetailSection{
		Key: key, Label: label, MediaType: monitoringcontract.TraceDetailMediaTypeJSON, Content: payload,
		PayloadSHA256: hex.EncodeToString(digest[:]), OriginalBytes: originalBytes, Truncated: truncated,
		RedactionLabels: []string{"credential", "runtime_trace_context", "lease"},
	}, nil
}

func redactSchedulerTraceValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			normalized := strings.ToLower(strings.TrimSpace(key))
			if secrets.IsSensitiveKey(key) || normalized == "lease" || normalized == "lease_owner" || normalized == "fencing_token" || normalized == "traceparent" || normalized == "tracestate" || normalized == "request_id" || normalized == telemetry.AsyncPayloadKey {
				out[key] = secrets.Redacted
				continue
			}
			out[key] = redactSchedulerTraceValue(item)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for index, item := range typed {
			out[index] = redactSchedulerTraceValue(item)
		}
		return out
	case string:
		return secrets.RedactText(typed)
	default:
		return value
	}
}

func schedulerTraceDetailError(code monitoringcontract.TraceDetailErrorCode, err error) error {
	return monitoringcontract.NewTraceDetailError(code, err)
}
