package workflow

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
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

func workflowHumanCheckpointResponseSchema(value any) map[string]any {
	schema, ok := workflowMap(value)
	if !ok || len(schema) == 0 {
		return nil
	}
	return cloneMap(schema)
}

func workflowHumanCheckpointResponseFields(schema map[string]any) []protocol.WorkflowRunSuggestedResponseField {
	if len(schema) == 0 {
		return nil
	}
	properties := workflowHumanCheckpointSchemaProperties(schema)
	if len(properties) == 0 {
		field := workflowHumanCheckpointResponseField("response", schema, false)
		if workflowHumanCheckpointResponseFieldEmpty(field) {
			return nil
		}
		return []protocol.WorkflowRunSuggestedResponseField{field}
	}
	required := workflowHumanCheckpointRequiredKeySet(schema)
	keys := make([]string, 0, len(properties))
	for key := range properties {
		if key = strings.TrimSpace(key); key != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	result := make([]protocol.WorkflowRunSuggestedResponseField, 0, len(keys))
	for _, key := range keys {
		property, ok := workflowMap(properties[key])
		if !ok || len(property) == 0 {
			continue
		}
		_, isRequired := required[key]
		field := workflowHumanCheckpointResponseField(key, property, isRequired)
		if workflowHumanCheckpointResponseFieldEmpty(field) {
			continue
		}
		result = append(result, field)
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowHumanCheckpointRequiredKeySet(schema map[string]any) map[string]struct{} {
	result := map[string]struct{}{}
	for _, key := range workflowHumanCheckpointRequiredKeys(schema) {
		result[key] = struct{}{}
	}
	return result
}

func workflowHumanCheckpointResponseField(
	key string,
	schema map[string]any,
	required bool,
) protocol.WorkflowRunSuggestedResponseField {
	fieldType := workflowHumanCheckpointSchemaType(schema)
	enumValues := workflowHumanCheckpointResponseFieldEnum(schema)
	if fieldType == "" && len(enumValues) > 0 {
		fieldType = "string"
	}
	return protocol.WorkflowRunSuggestedResponseField{
		Key:         strings.TrimSpace(key),
		Type:        fieldType,
		Required:    required,
		Title:       workflowString(schema["title"]),
		Description: workflowString(schema["description"]),
		Enum:        enumValues,
	}
}

func workflowHumanCheckpointResponseFieldEnum(schema map[string]any) []string {
	values, ok := schema["enum"].([]any)
	if !ok || len(values) == 0 {
		return nil
	}
	result := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		item := strings.TrimSpace(workflowString(value))
		if item == "" {
			continue
		}
		if _, exists := seen[item]; exists {
			continue
		}
		seen[item] = struct{}{}
		result = append(result, item)
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowHumanCheckpointResponseFieldEmpty(field protocol.WorkflowRunSuggestedResponseField) bool {
	return field.Key == "" &&
		field.Type == "" &&
		field.Title == "" &&
		field.Description == "" &&
		len(field.Enum) == 0
}

func workflowWaitingHumanCheckpoint(run protocol.WorkflowRun, requestedKey string) (string, map[string]any) {
	checkpointKey := workflowLatestWaitingHumanCheckpointKey(run, strings.TrimSpace(requestedKey))
	if checkpointKey == "" {
		return "", nil
	}
	if run.Execution != nil && run.Execution.Version > 0 {
		for _, checkpoint := range run.Execution.WaitingHumanCheckpoints {
			if strings.TrimSpace(checkpoint.Key) != checkpointKey {
				continue
			}
			result := cloneWorkflowExecutionMap(checkpoint.Details)
			if result == nil {
				result = map[string]any{}
			}
			result["key"] = checkpointKey
			return checkpointKey, result
		}
	}
	events := workflowExecutionEvents(run)
	for index := len(events) - 1; index >= 0; index-- {
		event := events[index]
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
	case "array":
		items, ok := value.([]any)
		if !ok {
			return []string{path + " array"}
		}
		itemSchema, ok := workflowMap(schema["items"])
		if !ok || len(itemSchema) == 0 {
			return nil
		}
		issues := []string{}
		for index, item := range items {
			issues = append(issues, workflowValidateHumanCheckpointSchemaValue(item, itemSchema, path+"["+strconv.Itoa(index)+"]")...)
		}
		return issues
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
