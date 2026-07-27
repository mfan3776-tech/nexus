package workflow

import (
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func marshalMap(value map[string]any) string {
	if value == nil {
		value = map[string]any{}
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(payload)
}

func marshalStringSlice(value []string) string {
	if value == nil {
		value = []string{}
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return "[]"
	}
	return string(payload)
}

func parseMap(raw string) map[string]any {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var result map[string]any
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return nil
	}
	return result
}

func parseStringSlice(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var result []string
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return nil
	}
	return result
}

func marshalExecutionSnapshot(value *protocol.WorkflowRunExecutionSnapshot) string {
	if value == nil || value.Version <= 0 {
		return "{}"
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(payload)
}

func parseExecutionSnapshot(raw string) *protocol.WorkflowRunExecutionSnapshot {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "{}" || raw == "null" {
		return nil
	}
	var result protocol.WorkflowRunExecutionSnapshot
	if err := json.Unmarshal([]byte(raw), &result); err != nil || result.Version <= 0 {
		return nil
	}
	result.UpdatedAt = result.UpdatedAt.UTC()
	if result.Script.StateCaptured && result.Script.State == nil {
		result.Script.State = map[string]any{}
	}
	if result.Script.Failure != nil {
		result.Script.Failure.FailedAt = result.Script.Failure.FailedAt.UTC()
		if result.Script.Failure.StateCaptured && result.Script.Failure.State == nil {
			result.Script.Failure.State = map[string]any{}
		}
	}
	if result.FinalResult != nil {
		result.FinalResult.CompletedAt = result.FinalResult.CompletedAt.UTC()
	}
	if result.Terminal != nil {
		result.Terminal.OccurredAt = result.Terminal.OccurredAt.UTC()
	}
	return &result
}

func workflowStoreString(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	default:
		return ""
	}
}

func nullString(value string) any {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	return trimmed
}

func nullStringValue(value sql.NullString) string {
	if !value.Valid {
		return ""
	}
	return strings.TrimSpace(value.String)
}

func nullTimePointer(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	result := value.Time.UTC()
	return &result
}

func nullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.UTC()
}
