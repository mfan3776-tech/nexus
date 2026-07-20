package workflow

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func workflowDefinitionCommandAlias(definition protocol.WorkflowDefinition, commandName string) (workflowCommandAlias, bool) {
	commandName = normalizeCommandName(commandName)
	if commandName == "" {
		return workflowCommandAlias{}, false
	}
	for _, alias := range workflowDefinitionCommandAliases(definition) {
		if normalizeCommandName(alias.CommandName) == commandName {
			return alias, true
		}
	}
	return workflowCommandAlias{}, false
}

func workflowDefinitionCommandAliases(definition protocol.WorkflowDefinition) []workflowCommandAlias {
	raw := definition.Metadata["command_aliases"]
	switch typed := raw.(type) {
	case []map[string]any:
		aliases := make([]workflowCommandAlias, 0, len(typed))
		for _, item := range typed {
			if alias, ok := workflowCommandAliasFromMap(item); ok {
				aliases = append(aliases, alias)
			}
		}
		return aliases
	case []any:
		aliases := make([]workflowCommandAlias, 0, len(typed))
		for _, item := range typed {
			values, ok := workflowMap(item)
			if !ok {
				continue
			}
			if alias, ok := workflowCommandAliasFromMap(values); ok {
				aliases = append(aliases, alias)
			}
		}
		return aliases
	default:
		return nil
	}
}

func workflowCommandAliasFromMap(item map[string]any) (workflowCommandAlias, bool) {
	commandName := normalizeCommandName(workflowString(item["command_name"]))
	if commandName == "" || reservedWorkflowCommandName(commandName) {
		return workflowCommandAlias{}, false
	}
	alias := workflowCommandAlias{
		CommandName:     commandName,
		Description:     workflowString(item["description"]),
		ArgumentHint:    workflowString(item["argument_hint"]),
		CommandFilePath: workflowString(item["command_file_path"]),
		CommandBody:     workflowString(item["command_body"]),
		ArgsTemplate:    workflowCommandAliasArgsTemplate(item["args_template"]),
	}
	return alias, true
}

func workflowCommandAliasNeedsOrchestration(input map[string]any, alias workflowCommandAlias) bool {
	if alias.CommandName == "" || alias.CommandBody == "" {
		return false
	}
	if !workflowCommandAliasRequiresOrchestration(alias) {
		return false
	}
	if _, ok := input["args"].(map[string]any); ok {
		return false
	}
	if _, ok := input["args"].([]any); ok {
		return false
	}
	return true
}

func workflowCommandAliasRequiresOrchestration(alias workflowCommandAlias) bool {
	if alias.CommandName == "" || alias.CommandBody == "" {
		return false
	}
	if len(alias.ArgsTemplate) > 0 {
		return false
	}
	return len(workflowCommandWorkflowBlocks(alias.CommandBody)) > 0
}

func workflowCommandAliasOrchestrationScript(definition protocol.WorkflowDefinition, alias workflowCommandAlias, input map[string]any) string {
	prompt := workflowCommandAliasOrchestrationPrompt(definition, alias, input)
	return "return await agent(" +
		workflowJSStringLiteral(prompt) +
		", { label: " +
		workflowJSStringLiteral("command:"+alias.CommandName) +
		", checkpoint: " +
		workflowJSStringLiteral("command:"+alias.CommandName) +
		", phase: \"Command orchestration\", metadata: { workflow_command_alias: " +
		workflowJSStringLiteral(alias.CommandName) +
		", target_workflow_id: " +
		workflowJSStringLiteral(definition.WorkflowID) +
		", target_workflow_name: " +
		workflowJSStringLiteral(definition.Name) +
		" } })"
}

func workflowCommandAliasOrchestrationPrompt(definition protocol.WorkflowDefinition, alias workflowCommandAlias, input map[string]any) string {
	var builder strings.Builder
	builder.WriteString("Execute this Claude slash command in the current Room.\n\n")
	builder.WriteString("Command: /")
	builder.WriteString(alias.CommandName)
	builder.WriteString("\n")
	if alias.Description != "" {
		builder.WriteString("Description: ")
		builder.WriteString(alias.Description)
		builder.WriteString("\n")
	}
	if alias.ArgumentHint != "" {
		builder.WriteString("Argument hint: ")
		builder.WriteString(alias.ArgumentHint)
		builder.WriteString("\n")
	}
	builder.WriteString("Raw invocation args: ")
	builder.WriteString(workflowString(input["args"]))
	builder.WriteString("\n")
	builder.WriteString("Referenced JS workflow: ")
	builder.WriteString(definition.Name)
	builder.WriteString(" (")
	builder.WriteString(definition.WorkflowID)
	builder.WriteString(")\n\n")
	builder.WriteString("Follow the command markdown below. If it asks for prerequisite work before invoking Workflow, do that first. When the required structured args are ready, start the referenced JS workflow by Workflow name or ID with those args. Do not invoke this slash command alias again.\n\n")
	if alias.CommandBody != "" {
		builder.WriteString("Command markdown:\n````markdown\n")
		builder.WriteString(alias.CommandBody)
		builder.WriteString("\n````")
	}
	return builder.String()
}

func workflowJSStringLiteral(value string) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		return `""`
	}
	return string(encoded)
}

func workflowCommandAliasArgsTemplate(raw any) map[string]any {
	values, ok := workflowMap(raw)
	if !ok || len(values) == 0 {
		return nil
	}
	template := map[string]any{}
	for key, value := range values {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if raw, ok := value.(string); ok && strings.TrimSpace(raw) != "" {
			template[key] = strings.TrimSpace(raw)
		}
	}
	if len(template) == 0 {
		return nil
	}
	return template
}

func applyWorkflowCommandAliasArgs(input map[string]any, alias workflowCommandAlias) map[string]any {
	next := cloneMap(input)
	next = applyWorkflowCommandAliasContext(next, alias)
	if len(alias.ArgsTemplate) == 0 {
		return next
	}
	if _, ok := input["args"].(map[string]any); ok {
		return next
	}
	if _, ok := input["args"].([]any); ok {
		return next
	}
	rawArgs := workflowString(input["args"])
	rendered := renderWorkflowCommandAliasArgs(alias.ArgsTemplate, rawArgs)
	if len(rendered) == 0 {
		return next
	}
	next["args"] = rendered
	if rawArgs != "" {
		next["command_args_raw"] = rawArgs
	}
	return next
}

func applyWorkflowCommandAliasContext(input map[string]any, alias workflowCommandAlias) map[string]any {
	if alias.CommandName == "" {
		return input
	}
	if input == nil {
		input = map[string]any{}
	}
	context := map[string]any{
		"command_name": alias.CommandName,
	}
	if alias.Description != "" {
		context["description"] = alias.Description
	}
	if alias.ArgumentHint != "" {
		context["argument_hint"] = alias.ArgumentHint
	}
	if alias.CommandFilePath != "" {
		context["command_file_path"] = alias.CommandFilePath
	}
	if alias.CommandBody != "" {
		context["command_body"] = alias.CommandBody
	}
	if len(alias.ArgsTemplate) > 0 {
		context["args_template"] = cloneMap(alias.ArgsTemplate)
	}
	input["command_context"] = context
	return input
}

func renderWorkflowCommandAliasArgs(template map[string]any, rawArgs string) map[string]any {
	tokens := workflowCommandPositionalArgs(rawArgs)
	rendered := map[string]any{}
	for key, value := range template {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		raw, ok := value.(string)
		if !ok {
			continue
		}
		item, include := renderWorkflowCommandAliasArg(raw, tokens, rawArgs)
		if include {
			rendered[key] = item
		}
	}
	return rendered
}

func renderWorkflowCommandAliasArg(template string, tokens []string, rawArgs string) (string, bool) {
	template = strings.TrimSpace(template)
	if template == "" {
		return "", false
	}
	if template == "$ARGUMENTS" {
		return strings.TrimSpace(rawArgs), strings.TrimSpace(rawArgs) != ""
	}
	if strings.HasPrefix(template, "$") {
		index, err := strconv.Atoi(strings.TrimPrefix(template, "$"))
		if err != nil || index <= 0 || index > len(tokens) {
			return "", false
		}
		return tokens[index-1], strings.TrimSpace(tokens[index-1]) != ""
	}
	return template, true
}

func workflowCommandPositionalArgs(raw string) []string {
	tokens := workflowCommandArgTokens(raw)
	result := make([]string, 0, len(tokens))
	for _, token := range tokens {
		token = strings.TrimSpace(token)
		if token == "" || strings.HasPrefix(token, "-") {
			continue
		}
		result = append(result, token)
	}
	return result
}

func workflowCommandArgTokens(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	tokens := []string{}
	var builder strings.Builder
	var quote rune
	escaped := false
	flush := func() {
		if builder.Len() == 0 {
			return
		}
		tokens = append(tokens, builder.String())
		builder.Reset()
	}
	for _, item := range raw {
		if escaped {
			builder.WriteRune(item)
			escaped = false
			continue
		}
		if item == '\\' {
			escaped = true
			continue
		}
		if quote != 0 {
			if item == quote {
				quote = 0
				continue
			}
			builder.WriteRune(item)
			continue
		}
		if item == '\'' || item == '"' {
			quote = item
			continue
		}
		if unicode.IsSpace(item) {
			flush()
			continue
		}
		builder.WriteRune(item)
	}
	if escaped {
		builder.WriteRune('\\')
	}
	flush()
	return tokens
}
