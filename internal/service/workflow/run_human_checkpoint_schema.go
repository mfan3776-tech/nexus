package workflow

import (
	"encoding/json"
	"math"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func workflowValidateHumanCheckpointResponseSchema(run protocol.WorkflowRun, resume *workflowResumeEvent) error {
	if resume == nil {
		return nil
	}
	checkpointKey, checkpoint := workflowWaitingHumanCheckpoint(run, strings.TrimSpace(resume.CheckpointKey))
	if checkpointKey == "" || len(checkpoint) == 0 {
		return nil
	}
	schema, ok := workflowMap(checkpoint["schema"])
	if !ok || len(schema) == 0 {
		return nil
	}
	response := workflowHumanResumeResponse(resume)
	issues := workflowValidateHumanCheckpointSchemaValue(response, schema, "response")
	if len(issues) == 0 {
		return nil
	}
	return newInvalidInputError("human checkpoint response 不符合 schema: " + strings.Join(issues, ", "))
}

func workflowWaitingHumanCheckpoint(run protocol.WorkflowRun, requestedKey string) (string, map[string]any) {
	checkpointKey := workflowLatestWaitingHumanCheckpointKey(run, strings.TrimSpace(requestedKey))
	if checkpointKey == "" {
		return "", nil
	}
	for index := len(run.Events) - 1; index >= 0; index-- {
		event := run.Events[index]
		if event.EventType != "script_waiting_for_human" {
			continue
		}
		for _, call := range workflowHumanCallSummaryMaps(event.Payload["human_calls"]) {
			if workflowString(call["key"]) != checkpointKey {
				continue
			}
			result := cloneMap(call)
			if result == nil {
				result = map[string]any{}
			}
			result["key"] = checkpointKey
			return checkpointKey, result
		}
	}
	state := workflowScriptState(run)
	checkpoints, _ := workflowMap(state["__human_checkpoints"])
	current, _ := workflowMap(checkpoints[checkpointKey])
	result := cloneMap(current)
	if result == nil {
		result = map[string]any{}
	}
	result["key"] = checkpointKey
	return checkpointKey, result
}

func workflowValidateHumanCheckpointSchemaValue(value any, schema map[string]any, path string) []string {
	if len(schema) == 0 {
		return nil
	}
	if workflowHumanCheckpointSchemaAllowsNull(schema) && value == nil {
		return nil
	}
	if !workflowHumanCheckpointSchemaEnumAllows(schema, value) {
		return []string{path + " enum"}
	}
	valueType := workflowHumanCheckpointSchemaType(schema)
	if valueType == "" && workflowHumanCheckpointSchemaProperties(schema) != nil {
		valueType = "object"
	}
	switch valueType {
	case "":
		return nil
	case "object":
		record, ok := workflowMap(value)
		if !ok {
			return []string{path + " object"}
		}
		return workflowValidateHumanCheckpointObjectSchema(record, schema, path)
	case "string":
		if _, ok := value.(string); !ok {
			return []string{path + " string"}
		}
	case "boolean":
		if _, ok := value.(bool); !ok {
			return []string{path + " boolean"}
		}
	case "number":
		if _, ok := workflowHumanCheckpointNumber(value); !ok {
			return []string{path + " number"}
		}
	case "integer":
		number, ok := workflowHumanCheckpointNumber(value)
		if !ok || math.Trunc(number) != number {
			return []string{path + " integer"}
		}
	default:
		return nil
	}
	return nil
}

func workflowValidateHumanCheckpointObjectSchema(record map[string]any, schema map[string]any, path string) []string {
	issues := []string{}
	properties := workflowHumanCheckpointSchemaProperties(schema)
	for _, key := range workflowHumanCheckpointRequiredKeys(schema) {
		if workflowHumanCheckpointValueMissing(record[key]) {
			issues = append(issues, path+"."+key+" required")
		}
	}
	for key, rawProperty := range properties {
		property, ok := workflowMap(rawProperty)
		if !ok || workflowHumanCheckpointValueMissing(record[key]) {
			continue
		}
		issues = append(issues, workflowValidateHumanCheckpointSchemaValue(record[key], property, path+"."+key)...)
	}
	return issues
}

func workflowHumanCheckpointSchemaType(schema map[string]any) string {
	value := schema["type"]
	if text := strings.TrimSpace(workflowString(value)); text != "" {
		return strings.ToLower(text)
	}
	items, ok := value.([]any)
	if !ok {
		return ""
	}
	for _, item := range items {
		text := strings.TrimSpace(workflowString(item))
		if text != "" && !strings.EqualFold(text, "null") {
			return strings.ToLower(text)
		}
	}
	return ""
}

func workflowHumanCheckpointSchemaAllowsNull(schema map[string]any) bool {
	value := schema["type"]
	if strings.EqualFold(strings.TrimSpace(workflowString(value)), "null") {
		return true
	}
	items, ok := value.([]any)
	if !ok {
		return false
	}
	for _, item := range items {
		if strings.EqualFold(strings.TrimSpace(workflowString(item)), "null") {
			return true
		}
	}
	return false
}

func workflowHumanCheckpointSchemaProperties(schema map[string]any) map[string]any {
	properties, ok := workflowMap(schema["properties"])
	if !ok {
		return nil
	}
	return properties
}

func workflowHumanCheckpointRequiredKeys(schema map[string]any) []string {
	items, ok := schema["required"].([]any)
	if !ok {
		return nil
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		key := strings.TrimSpace(workflowString(item))
		if key != "" {
			result = append(result, key)
		}
	}
	return result
}

func workflowHumanCheckpointSchemaEnumAllows(schema map[string]any, value any) bool {
	items, ok := schema["enum"].([]any)
	if !ok || len(items) == 0 {
		return true
	}
	for _, item := range items {
		if workflowHumanCheckpointScalarEqual(item, value) {
			return true
		}
	}
	return false
}

func workflowHumanCheckpointScalarEqual(left any, right any) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	if leftNumber, leftOK := workflowHumanCheckpointNumber(left); leftOK {
		if rightNumber, rightOK := workflowHumanCheckpointNumber(right); rightOK {
			return leftNumber == rightNumber
		}
	}
	return workflowString(left) == workflowString(right)
}

func workflowHumanCheckpointNumber(value any) (float64, bool) {
	switch typed := value.(type) {
	case float64:
		return typed, !math.IsNaN(typed) && !math.IsInf(typed, 0)
	case float32:
		number := float64(typed)
		return number, !math.IsNaN(number) && !math.IsInf(number, 0)
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case int32:
		return float64(typed), true
	case json.Number:
		number, err := typed.Float64()
		return number, err == nil && !math.IsNaN(number) && !math.IsInf(number, 0)
	default:
		return 0, false
	}
}

func workflowHumanCheckpointValueMissing(value any) bool {
	if value == nil {
		return true
	}
	text, ok := value.(string)
	return ok && strings.TrimSpace(text) == ""
}
