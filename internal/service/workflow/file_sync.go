package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

var workflowMetaStringPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?m)\b(name|description|whenToUse)\s*:\s*'([^']*)'`),
	regexp.MustCompile(`(?m)\b(name|description|whenToUse)\s*:\s*"([^"]*)"`),
}

var workflowPhasesPattern = regexp.MustCompile(`(?m)\bphases\s*:`)

// DefaultWorkflowFileDirs returns Claude-compatible workflow file locations.
func DefaultWorkflowFileDirs(workspacePath string, extra []string) []string {
	dirs := append([]string(nil), extra...)
	if workspacePath != "" {
		dirs = append(dirs, filepath.Join(workspacePath, ".claude", "workflows"))
	}
	if cwd, err := os.Getwd(); err == nil {
		dirs = append(dirs, filepath.Join(cwd, ".claude", "workflows"))
	}
	if home, err := os.UserHomeDir(); err == nil {
		dirs = append(dirs, filepath.Join(home, ".claude", "workflows"))
		dirs = append(dirs, filepath.Join(home, ".claude", "projects", "*", "*", "workflows", "scripts"))
		dirs = append(dirs, filepath.Join(home, ".claude", "plugins", "marketplaces", "*", "plugins", "*", "workflows"))
		dirs = append(dirs, filepath.Join(home, ".claude", "plugins", "marketplaces", "*", "external_plugins", "*", "workflows"))
		dirs = append(dirs, filepath.Join(home, ".claude", "plugins", "cache", "*", "*", "*", "workflows"))
	}
	return compactWorkflowDirs(expandWorkflowDirGlobs(dirs))
}

// SetWorkflowFileDirs enables Claude-style file workflow discovery.
func (s *Service) SetWorkflowFileDirs(dirs []string) {
	if s == nil {
		return
	}
	s.workflowFileDirs = compactWorkflowDirs(expandWorkflowDirGlobs(dirs))
}

func (s *Service) syncFileDefinitions(ctx context.Context, ownerUserID string) (map[string]struct{}, error) {
	ownerUserID = strings.TrimSpace(ownerUserID)
	if s == nil || s.repo == nil || ownerUserID == "" || len(s.workflowFileDirs) == 0 {
		return nil, nil
	}
	seen := map[string]struct{}{}
	for _, dir := range s.workflowFileDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) || os.IsPermission(err) {
				continue
			}
			return seen, err
		}
		for _, entry := range entries {
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".js" {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			seen[path] = struct{}{}
			definition, err := s.definitionFromWorkflowFile(path, ownerUserID)
			if err != nil {
				return seen, err
			}
			if _, err := s.repo.UpsertFileDefinition(ctx, definition); err != nil {
				return seen, err
			}
		}
	}
	return seen, nil
}

func (s *Service) definitionFromWorkflowFile(path string, ownerUserID string) (protocol.WorkflowDefinition, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return protocol.WorkflowDefinition{}, err
	}
	meta := workflowFileMeta(string(body))
	name := normalizeSlug(workflowFirstNonEmpty(meta["name"], strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))))
	title := workflowFirstNonEmpty(meta["name"], name)
	description := workflowFirstNonEmpty(meta["description"], meta["whenToUse"])
	now := s.nowFn()
	metadata := map[string]any{
		"source":    "file",
		"file_path": path,
	}
	if whenToUse := strings.TrimSpace(meta["whenToUse"]); whenToUse != "" {
		metadata["when_to_use"] = whenToUse
	}
	if phases := workflowFilePhases(string(body)); phases != nil {
		metadata["phases"] = phases
	}
	commandEnabled := !reservedWorkflowCommandName(name)
	commandName := name
	if !commandEnabled {
		commandName = ""
	}
	return protocol.WorkflowDefinition{
		WorkflowID:     workflowFileID(path),
		OwnerUserID:    strings.TrimSpace(ownerUserID),
		Scope:          "user",
		Name:           name,
		Title:          title,
		Description:    description,
		CommandName:    commandName,
		CommandEnabled: commandEnabled,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         string(body),
		Metadata:       metadata,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}

func workflowFileMeta(script string) map[string]string {
	result := map[string]string{}
	for _, pattern := range workflowMetaStringPatterns {
		for _, match := range pattern.FindAllStringSubmatch(script, -1) {
			if len(match) == 3 {
				result[match[1]] = strings.TrimSpace(match[2])
			}
		}
	}
	return result
}

func workflowFilePhases(script string) any {
	raw := workflowFilePhasesRaw(script)
	if raw == "" {
		return nil
	}
	var phases []map[string]any
	if err := json.Unmarshal([]byte(raw), &phases); err == nil {
		return phases
	}
	return raw
}

func workflowFilePhasesRaw(script string) string {
	match := workflowPhasesPattern.FindStringIndex(script)
	if match == nil {
		return ""
	}
	start := match[1]
	for start < len(script) && strings.ContainsRune(" \n\r\t", rune(script[start])) {
		start++
	}
	if start >= len(script) || script[start] != '[' {
		return ""
	}
	depth := 0
	var quote byte
	escaped := false
	for index := start; index < len(script); index++ {
		character := script[index]
		if quote != 0 {
			if escaped {
				escaped = false
				continue
			}
			if character == '\\' {
				escaped = true
				continue
			}
			if character == quote {
				quote = 0
			}
			continue
		}
		switch character {
		case '\'', '"', '`':
			quote = character
		case '[':
			depth++
		case ']':
			depth--
			if depth == 0 {
				return strings.TrimSpace(script[start : index+1])
			}
		}
	}
	return ""
}

func workflowFileID(path string) string {
	sum := sha256.Sum256([]byte(filepath.Clean(path)))
	return "wf_file_" + hex.EncodeToString(sum[:])[:24]
}

func expandWorkflowDirGlobs(dirs []string) []string {
	result := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		expanded := strings.TrimSpace(os.ExpandEnv(dir))
		if expanded == "" {
			continue
		}
		if !strings.ContainsAny(expanded, "*?[") {
			result = append(result, expanded)
			continue
		}
		matches, err := filepath.Glob(expanded)
		if err != nil {
			continue
		}
		for _, match := range matches {
			if info, err := os.Stat(match); err == nil && info.IsDir() {
				result = append(result, match)
			}
		}
	}
	return result
}

func compactWorkflowDirs(dirs []string) []string {
	result := make([]string, 0, len(dirs))
	seen := map[string]struct{}{}
	for _, dir := range dirs {
		dir = strings.TrimSpace(os.ExpandEnv(dir))
		if dir == "" {
			continue
		}
		if expanded, err := filepath.Abs(dir); err == nil {
			dir = expanded
		}
		if _, exists := seen[dir]; exists {
			continue
		}
		seen[dir] = struct{}{}
		result = append(result, dir)
	}
	return result
}

func filterVisibleFileDefinitions(items []protocol.WorkflowDefinition, seen map[string]struct{}) []protocol.WorkflowDefinition {
	if seen == nil {
		return items
	}
	result := items[:0]
	for _, item := range items {
		if workflowString(item.Metadata["source"]) == "file" {
			if _, exists := seen[workflowString(item.Metadata["file_path"])]; !exists {
				continue
			}
		}
		result = append(result, item)
	}
	return result
}
