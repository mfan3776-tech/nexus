package workflow

import (
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

var commandNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,63}$`)

var reservedWorkflowCommandNames = map[string]struct{}{
	"workflows": {},
}

func normalizeDefinitionName(name string, title string) (string, string, error) {
	normalizedName := normalizeSlug(name)
	normalizedTitle := strings.TrimSpace(title)
	if normalizedName == "" {
		normalizedName = normalizeSlug(normalizedTitle)
	}
	if normalizedName == "" {
		return "", "", newInvalidInputError("workflow name 不能为空")
	}
	if normalizedTitle == "" {
		normalizedTitle = normalizedName
	}
	return normalizedName, normalizedTitle, nil
}

func normalizeScope(scope string, roomID string) string {
	switch strings.TrimSpace(scope) {
	case "room", "project", "user", "system":
		return strings.TrimSpace(scope)
	default:
		if strings.TrimSpace(roomID) != "" {
			return "room"
		}
		return "user"
	}
}

func normalizeCommandName(value string) string {
	value = strings.TrimSpace(value)
	value = strings.TrimPrefix(value, "/")
	return normalizeSlug(value)
}

func normalizeSlug(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var builder strings.Builder
	lastDash := false
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			builder.WriteRune(r)
			lastDash = false
		case r == '_' || r == '-':
			if !lastDash && builder.Len() > 0 {
				builder.WriteRune('-')
				lastDash = true
			}
		case unicode.IsSpace(r):
			if !lastDash && builder.Len() > 0 {
				builder.WriteRune('-')
				lastDash = true
			}
		}
	}
	return strings.Trim(builder.String(), "-")
}

func validCommandName(value string) bool {
	return commandNamePattern.MatchString(strings.TrimSpace(value))
}

func reservedWorkflowCommandName(value string) bool {
	_, exists := reservedWorkflowCommandNames[normalizeCommandName(value)]
	return exists
}

func (s *Service) buildNodes(
	workflowID string,
	input []protocol.CreateWorkflowNodeRequest,
	now time.Time,
) []protocol.WorkflowNode {
	if len(input) == 0 {
		input = defaultWorkflowNodes()
	}
	nodes := make([]protocol.WorkflowNode, 0, len(input))
	seen := map[string]struct{}{}
	for index, raw := range input {
		nodeKey := normalizeSlug(raw.NodeKey)
		if nodeKey == "" {
			nodeKey = normalizeSlug(raw.Title)
		}
		if nodeKey == "" {
			nodeKey = "node"
		}
		if _, exists := seen[nodeKey]; exists {
			nodeKey = nodeKey + "-" + string(rune('a'+index))
		}
		seen[nodeKey] = struct{}{}
		executorType := raw.ExecutorType
		if executorType == "" {
			executorType = protocol.WorkflowExecutorTypeAgent
		}
		title := strings.TrimSpace(raw.Title)
		if title == "" {
			title = nodeKey
		}
		nodes = append(nodes, protocol.WorkflowNode{
			NodeID:       s.idFactory("wfn"),
			WorkflowID:   workflowID,
			NodeKey:      nodeKey,
			Title:        title,
			Description:  strings.TrimSpace(raw.Description),
			ExecutorType: executorType,
			ExecutorRef:  strings.TrimSpace(raw.ExecutorRef),
			DependsOn:    normalizeDependsOn(raw.DependsOn),
			InputSchema:  cloneMap(raw.InputSchema),
			OutputSchema: cloneMap(raw.OutputSchema),
			Position:     cloneMap(raw.Position),
			CreatedAt:    now,
			UpdatedAt:    now,
		})
	}
	return nodes
}

func defaultWorkflowNodes() []protocol.CreateWorkflowNodeRequest {
	return []protocol.CreateWorkflowNodeRequest{
		{
			NodeKey:      "discovery",
			Title:        "Discovery",
			Description:  "Clarify objective, constraints, and evidence before launching parallel work.",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
			Position:     map[string]any{"x": 80, "y": 80},
		},
		{
			NodeKey:      "parallel-work",
			Title:        "Parallel work",
			Description:  "Fan out independent tasks to subagents or room members.",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
			DependsOn:    []string{"discovery"},
			Position:     map[string]any{"x": 320, "y": 80},
		},
		{
			NodeKey:      "synthesis",
			Title:        "Synthesis",
			Description:  "Merge outputs back into the room goal and decide the next action.",
			ExecutorType: protocol.WorkflowExecutorTypeRoom,
			DependsOn:    []string{"parallel-work"},
			Position:     map[string]any{"x": 560, "y": 80},
		},
	}
}

func normalizeDependsOn(values []string) []string {
	result := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		normalized := normalizeSlug(value)
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		result = append(result, normalized)
	}
	return result
}

func cloneMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	result := make(map[string]any, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}
