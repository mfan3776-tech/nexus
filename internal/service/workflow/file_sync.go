package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

var workflowMetaPattern = regexp.MustCompile(`(?m)\bmeta\s*=`)
var workflowPhasesPattern = regexp.MustCompile(`(?m)\bphases\s*:`)
var workflowCommandArgsPattern = regexp.MustCompile(`(?m)\bargs\s*:`)

const workflowFileSyncRequestTimeout = 1500 * time.Millisecond

type workflowCommandAlias struct {
	CommandName     string
	Description     string
	ArgumentHint    string
	CommandFilePath string
	CommandBody     string
	ArgsTemplate    map[string]any
}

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
		dirs = append(dirs, filepath.Join(home, ".claude", "projects", "*", "*", "workflows"))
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

func (s *Service) syncFileDefinitionsForRequest(ctx context.Context, ownerUserID string) (map[string]struct{}, error) {
	timeout := s.fileSyncTimeout
	if timeout <= 0 {
		timeout = workflowFileSyncRequestTimeout
	}
	syncCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	seen, err := s.syncFileDefinitions(syncCtx, ownerUserID)
	if err == nil {
		return seen, nil
	}
	if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return nil, nil
	}
	return seen, err
}

func (s *Service) syncFileDefinitions(ctx context.Context, ownerUserID string) (map[string]struct{}, error) {
	ownerUserID = strings.TrimSpace(ownerUserID)
	if s == nil || s.repo == nil || ownerUserID == "" || len(s.workflowFileDirs) == 0 {
		return nil, nil
	}
	seen := map[string]struct{}{}
	for _, dir := range s.workflowFileDirs {
		if err := ctx.Err(); err != nil {
			return seen, err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) || os.IsPermission(err) {
				continue
			}
			return seen, err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			if err := ctx.Err(); err != nil {
				return seen, err
			}
			path := filepath.Join(dir, entry.Name())
			var definition protocol.WorkflowDefinition
			switch filepath.Ext(entry.Name()) {
			case ".js":
				definition, err = s.definitionFromWorkflowFile(path, ownerUserID)
				if err != nil {
					return seen, err
				}
			case ".json":
				var ok bool
				definition, ok, err = s.definitionFromClaudeWorkflowTraceFile(path, ownerUserID)
				if err != nil {
					return seen, err
				}
				if !ok {
					continue
				}
			default:
				continue
			}
			seenWorkflowDefinitionSourcePaths(seen, definition, path)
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
	if aliases := workflowFileCommandAliases(path, commandName); len(aliases) > 0 {
		metadata["command_aliases"] = workflowCommandAliasesMetadata(aliases)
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

// ResolveDefinitionFromScriptPath resolves a Claude Workflow({scriptPath}) target
// against the synced workflow file allow-list.
func (s *Service) ResolveDefinitionFromScriptPath(ctx context.Context, ownerUserID string, scriptPath string) (*protocol.WorkflowDefinition, error) {
	ownerUserID = strings.TrimSpace(ownerUserID)
	scriptPath = strings.TrimSpace(scriptPath)
	if s == nil || s.repo == nil || ownerUserID == "" || scriptPath == "" {
		return nil, ErrDefinitionNotFound
	}
	seenFiles, err := s.syncFileDefinitionsForRequest(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}
	definitions, err := s.repo.ListDefinitions(ctx, ownerUserID, "")
	if err != nil {
		return nil, err
	}
	definitions = filterVisibleFileDefinitions(definitions, seenFiles)
	candidates := workflowScriptPathCandidates(scriptPath)
	suffixes := workflowScriptPathSuffixes(scriptPath)
	var suffixMatch *protocol.WorkflowDefinition
	for _, definition := range definitions {
		if workflowString(definition.Metadata["source"]) != "file" {
			continue
		}
		if workflowDefinitionMatchesScriptPath(definition, candidates, nil) {
			definition = workflowDefinitionWithTraceSummary(definition)
			return &definition, nil
		}
		if len(suffixes) == 0 || !workflowDefinitionMatchesScriptPath(definition, nil, suffixes) {
			continue
		}
		if suffixMatch != nil && suffixMatch.WorkflowID != definition.WorkflowID {
			return nil, newInvalidInputError("script_path 匹配多个 workflow 文件")
		}
		match := definition
		suffixMatch = &match
	}
	if suffixMatch != nil {
		*suffixMatch = workflowDefinitionWithTraceSummary(*suffixMatch)
		return suffixMatch, nil
	}
	return nil, ErrDefinitionNotFound
}

func workflowDefinitionMatchesScriptPath(definition protocol.WorkflowDefinition, candidates []string, suffixes []string) bool {
	for _, path := range workflowDefinitionScriptPaths(definition) {
		cleanPath := workflowCleanScriptPath(path)
		for _, candidate := range candidates {
			if cleanPath != "" && cleanPath == candidate {
				return true
			}
		}
		slashPath := filepath.ToSlash(cleanPath)
		for _, suffix := range suffixes {
			if slashPath != "" && suffix != "" && strings.HasSuffix(slashPath, suffix) {
				return true
			}
		}
	}
	return false
}

func workflowDefinitionScriptPaths(definition protocol.WorkflowDefinition) []string {
	paths := []string{
		workflowString(definition.Metadata["file_path"]),
		workflowString(definition.Metadata["source_script_path"]),
		workflowString(definition.Metadata["trace_path"]),
	}
	if definition.ClaudeTrace != nil {
		paths = append(paths, definition.ClaudeTrace.ScriptPath)
	}
	return paths
}

func workflowScriptPathCandidates(raw string) []string {
	values := []string{strings.TrimSpace(raw)}
	if expanded := workflowExpandEnvPreserve(raw); expanded != "" {
		values = append(values, expanded)
	}
	if homeExpanded := workflowExpandHome(raw); homeExpanded != "" {
		values = append(values, homeExpanded)
	}
	result := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		clean := workflowCleanScriptPath(value)
		if clean == "" {
			continue
		}
		if _, exists := seen[clean]; exists {
			continue
		}
		seen[clean] = struct{}{}
		result = append(result, clean)
	}
	return result
}

func workflowScriptPathSuffixes(raw string) []string {
	slash := filepath.ToSlash(strings.TrimSpace(workflowExpandEnvPreserve(raw)))
	if slash == "" {
		return nil
	}
	result := []string{}
	for _, marker := range []string{"/workflows/scripts/", "/workflows/"} {
		if index := strings.Index(slash, marker); index >= 0 {
			result = append(result, strings.TrimPrefix(slash[index+1:], "/"))
		}
	}
	if strings.HasPrefix(slash, "workflows/") {
		result = append(result, slash)
	}
	if base := filepath.Base(slash); base != "." && base != "/" && base != "" {
		result = append(result, base)
	}
	compact := make([]string, 0, len(result))
	seen := map[string]struct{}{}
	for _, item := range result {
		item = filepath.ToSlash(filepath.Clean(item))
		if item == "." || item == "" {
			continue
		}
		if _, exists := seen[item]; exists {
			continue
		}
		seen[item] = struct{}{}
		compact = append(compact, item)
	}
	return compact
}

func workflowCleanScriptPath(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	return filepath.Clean(value)
}

func workflowExpandEnvPreserve(value string) string {
	return os.Expand(strings.TrimSpace(value), func(key string) string {
		if env, ok := os.LookupEnv(key); ok {
			return env
		}
		return "${" + key + "}"
	})
}

func workflowExpandHome(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || value[0] != '~' {
		return ""
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	if value == "~" {
		return home
	}
	if strings.HasPrefix(value, "~/") {
		return filepath.Join(home, strings.TrimPrefix(value, "~/"))
	}
	return ""
}

func workflowFileCommandAliases(path string, primaryCommandName string) []workflowCommandAlias {
	commandDir := filepath.Join(filepath.Dir(filepath.Dir(path)), "commands")
	entries, err := os.ReadDir(commandDir)
	if err != nil {
		return nil
	}
	workflowFileName := filepath.Base(path)
	primaryCommandName = normalizeCommandName(primaryCommandName)
	aliases := make([]workflowCommandAlias, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".md" {
			continue
		}
		commandPath := filepath.Join(commandDir, entry.Name())
		body, err := os.ReadFile(commandPath)
		if err != nil {
			continue
		}
		source := string(body)
		if !workflowCommandReferencesWorkflow(source, workflowFileName) {
			continue
		}
		commandName := normalizeCommandName(strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name())))
		if commandName == "" || commandName == primaryCommandName || reservedWorkflowCommandName(commandName) {
			continue
		}
		metadata := workflowCommandMarkdownMetadata(source)
		alias := workflowCommandAlias{
			CommandName:     commandName,
			Description:     metadata["description"],
			ArgumentHint:    metadata["argument-hint"],
			CommandFilePath: commandPath,
			CommandBody:     source,
			ArgsTemplate:    workflowCommandArgsTemplate(source, workflowFileName),
		}
		aliases = append(aliases, alias)
	}
	sort.Slice(aliases, func(i int, j int) bool {
		return aliases[i].CommandName < aliases[j].CommandName
	})
	return aliases
}

func workflowCommandAliasesMetadata(aliases []workflowCommandAlias) []map[string]any {
	items := make([]map[string]any, 0, len(aliases))
	for _, alias := range aliases {
		item := map[string]any{
			"command_name":      alias.CommandName,
			"command_file_path": alias.CommandFilePath,
		}
		if alias.Description != "" {
			item["description"] = alias.Description
		}
		if alias.ArgumentHint != "" {
			item["argument_hint"] = alias.ArgumentHint
		}
		if alias.CommandBody != "" {
			item["command_body"] = alias.CommandBody
		}
		if len(alias.ArgsTemplate) > 0 {
			item["args_template"] = alias.ArgsTemplate
		}
		items = append(items, item)
	}
	return items
}

func workflowCommandReferencesWorkflow(source string, workflowFileName string) bool {
	workflowFileName = strings.TrimSpace(workflowFileName)
	return workflowFileName != "" &&
		(strings.Contains(source, "/workflows/"+workflowFileName) ||
			strings.Contains(source, "workflows/"+workflowFileName))
}

func workflowCommandMarkdownMetadata(source string) map[string]string {
	result := map[string]string{}
	trimmed := strings.TrimSpace(source)
	if !strings.HasPrefix(trimmed, "---") {
		return result
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) < 3 || strings.TrimSpace(lines[0]) != "---" {
		return result
	}
	for _, line := range lines[1:] {
		if strings.TrimSpace(line) == "---" {
			return result
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		if key != "" && value != "" {
			result[key] = value
		}
	}
	return result
}

func workflowCommandArgsTemplate(source string, workflowFileName string) map[string]any {
	for _, block := range workflowCommandWorkflowBlocks(source) {
		if !workflowCommandReferencesWorkflow(block, workflowFileName) {
			continue
		}
		raw := workflowCommandArgsRaw(block)
		if raw == "" {
			continue
		}
		fields, ok := workflowJSObjectFields(raw)
		if ok && len(fields) > 0 {
			return workflowCommandAliasArgsTemplate(fields)
		}
	}
	return nil
}

func workflowCommandWorkflowBlocks(source string) []string {
	var blocks []string
	for index := 0; index < len(source); {
		offset := strings.Index(source[index:], "Workflow(")
		if offset < 0 {
			break
		}
		start := index + offset
		open := strings.Index(source[start:], "{")
		if open < 0 {
			break
		}
		blockStart := start + open
		if raw := workflowJSBalancedValue(source, blockStart, '{', '}'); raw != "" {
			blocks = append(blocks, raw)
			index = blockStart + len(raw)
			continue
		}
		index = start + len("Workflow(")
	}
	return blocks
}

func workflowCommandArgsRaw(block string) string {
	match := workflowCommandArgsPattern.FindStringIndex(block)
	if match == nil {
		return ""
	}
	start := workflowSkipJSSpace(block, match[1])
	if start >= len(block) || block[start] != '{' {
		return ""
	}
	return workflowJSBalancedValue(block, start, '{', '}')
}

func workflowJSObjectFields(object string) (map[string]any, bool) {
	fields := map[string]any{}
	for index := 0; index < len(object); {
		index = workflowSkipJSFieldGap(object, index)
		if index >= len(object) {
			break
		}
		var name string
		if object[index] == '\'' || object[index] == '"' || object[index] == '`' {
			value, next, ok := workflowReadJSString(object, index)
			if !ok {
				return nil, false
			}
			name = value
			index = next
		} else {
			if !workflowJSIdentifierByte(object[index]) {
				return nil, false
			}
			start := index
			for index < len(object) && workflowJSIdentifierByte(object[index]) {
				index++
			}
			name = object[start:index]
		}
		index = workflowSkipJSSpace(object, index)
		if index >= len(object) || object[index] != ':' {
			return nil, false
		}
		index = workflowSkipJSSpace(object, index+1)
		value, next, ok := workflowReadJSLiteralValue(object, index)
		if !ok {
			return nil, false
		}
		if strings.TrimSpace(name) != "" {
			fields[strings.TrimSpace(name)] = value
		}
		index = workflowSkipJSFieldGap(object, next)
	}
	return fields, len(fields) > 0
}

func workflowReadJSLiteralValue(source string, start int) (any, int, bool) {
	start = workflowSkipJSSpace(source, start)
	if start >= len(source) {
		return nil, start, false
	}
	switch source[start] {
	case '\'', '"', '`':
		return workflowReadJSString(source, start)
	case '{':
		raw := workflowJSBalancedValue(source, start, '{', '}')
		if raw == "" {
			return nil, start, false
		}
		value, ok := workflowJSObjectFields(raw)
		if !ok {
			return nil, start, false
		}
		return value, start + len(raw), true
	case '[':
		return workflowReadJSArray(source, start)
	default:
		return workflowReadJSAtom(source, start)
	}
}

func workflowReadJSArray(source string, start int) ([]any, int, bool) {
	if start >= len(source) || source[start] != '[' {
		return nil, start, false
	}
	values := []any{}
	index := workflowSkipJSSpace(source, start+1)
	for {
		if index >= len(source) {
			return nil, start, false
		}
		if source[index] == ']' {
			return values, index + 1, true
		}
		value, next, ok := workflowReadJSLiteralValue(source, index)
		if !ok {
			return nil, start, false
		}
		values = append(values, value)
		index = workflowSkipJSSpace(source, next)
		if index < len(source) && source[index] == ',' {
			index = workflowSkipJSSpace(source, index+1)
			continue
		}
		if index < len(source) && source[index] == ']' {
			return values, index + 1, true
		}
		return nil, start, false
	}
}

func workflowReadJSAtom(source string, start int) (any, int, bool) {
	index := start
	for index < len(source) {
		switch source[index] {
		case ',', '}', ']':
			goto done
		default:
			if strings.ContainsRune(" \n\r\t", rune(source[index])) {
				goto done
			}
			index++
		}
	}
done:
	token := strings.TrimSpace(source[start:index])
	if token == "" {
		return nil, start, false
	}
	switch token {
	case "true":
		return true, index, true
	case "false":
		return false, index, true
	case "null":
		return nil, index, true
	}
	if integer, err := strconv.ParseInt(token, 10, 64); err == nil {
		return integer, index, true
	}
	if decimal, err := strconv.ParseFloat(token, 64); err == nil {
		return decimal, index, true
	}
	return nil, start, false
}

func workflowFileMeta(script string) map[string]string {
	result := map[string]string{}
	source := workflowFileMetaRaw(script)
	if source == "" {
		source = script
	}
	for _, key := range []string{"name", "description", "whenToUse"} {
		if value := workflowPhaseStringField(source, key); value != "" {
			result[key] = value
		}
	}
	return result
}

func workflowFileMetaRaw(script string) string {
	match := workflowMetaPattern.FindStringIndex(script)
	if match == nil {
		return ""
	}
	start := workflowSkipJSSpace(script, match[1])
	if start >= len(script) || script[start] != '{' {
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
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return strings.TrimSpace(script[start : index+1])
			}
		}
	}
	return ""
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
	if phases := workflowFileObjectLiteralPhases(raw); len(phases) > 0 {
		return phases
	}
	return raw
}

func workflowFileObjectLiteralPhases(raw string) []map[string]any {
	objects := workflowFilePhaseObjects(raw)
	if len(objects) == 0 {
		return nil
	}
	phases := make([]map[string]any, 0, len(objects))
	for _, object := range objects {
		title := workflowPhaseStringField(object, "title")
		if title == "" {
			continue
		}
		phase := map[string]any{"title": title}
		if detail := workflowPhaseStringField(object, "detail"); detail != "" {
			phase["detail"] = detail
		}
		phases = append(phases, phase)
	}
	return phases
}

func workflowFilePhaseObjects(raw string) []string {
	var objects []string
	start := -1
	depth := 0
	for index := 0; index < len(raw); index++ {
		switch raw[index] {
		case '\'', '"', '`':
			if _, next, ok := workflowReadJSString(raw, index); ok {
				index = next - 1
			}
		case '{':
			if depth == 0 {
				start = index
			}
			depth++
		case '}':
			if depth == 0 {
				continue
			}
			depth--
			if depth == 0 && start >= 0 {
				objects = append(objects, raw[start:index+1])
				start = -1
			}
		}
	}
	return objects
}

func workflowPhaseStringField(object string, key string) string {
	for index := 0; index < len(object); {
		index = workflowSkipJSFieldGap(object, index)
		if index >= len(object) {
			return ""
		}
		var name string
		if object[index] == '\'' || object[index] == '"' || object[index] == '`' {
			value, next, ok := workflowReadJSString(object, index)
			if !ok {
				return ""
			}
			name = value
			index = next
		} else {
			if !workflowJSIdentifierByte(object[index]) {
				index++
				continue
			}
			start := index
			for index < len(object) && workflowJSIdentifierByte(object[index]) {
				index++
			}
			name = object[start:index]
		}
		index = workflowSkipJSSpace(object, index)
		if index >= len(object) || object[index] != ':' {
			continue
		}
		index = workflowSkipJSSpace(object, index+1)
		if name == key {
			value, _, ok := workflowReadJSString(object, index)
			if !ok {
				return ""
			}
			return value
		}
		index = workflowSkipJSValue(object, index)
	}
	return ""
}

func workflowReadJSString(source string, start int) (string, int, bool) {
	if start >= len(source) {
		return "", start, false
	}
	quote := source[start]
	if quote != '\'' && quote != '"' && quote != '`' {
		return "", start, false
	}
	var builder strings.Builder
	escaped := false
	for index := start + 1; index < len(source); index++ {
		character := source[index]
		if escaped {
			switch character {
			case 'n':
				builder.WriteByte('\n')
			case 'r':
				builder.WriteByte('\r')
			case 't':
				builder.WriteByte('\t')
			case '\n', '\r':
			default:
				builder.WriteByte(character)
			}
			escaped = false
			continue
		}
		if character == '\\' {
			escaped = true
			continue
		}
		if character == quote {
			return strings.TrimSpace(builder.String()), index + 1, true
		}
		builder.WriteByte(character)
	}
	return "", start, false
}

func workflowSkipJSFieldGap(source string, index int) int {
	for index < len(source) {
		if source[index] != '{' && source[index] != '}' && source[index] != ',' && !strings.ContainsRune(" \n\r\t", rune(source[index])) {
			break
		}
		index++
	}
	return index
}

func workflowSkipJSSpace(source string, index int) int {
	for index < len(source) && strings.ContainsRune(" \n\r\t", rune(source[index])) {
		index++
	}
	return index
}

func workflowSkipJSValue(source string, start int) int {
	depth := 0
	for index := start; index < len(source); index++ {
		switch source[index] {
		case '\'', '"', '`':
			if _, next, ok := workflowReadJSString(source, index); ok {
				index = next - 1
			}
		case '{', '[':
			depth++
		case '}', ']':
			if depth == 0 {
				return index
			}
			depth--
		case ',':
			if depth == 0 {
				return index + 1
			}
		}
	}
	return len(source)
}

func workflowJSBalancedValue(source string, start int, open byte, close byte) string {
	if start >= len(source) || source[start] != open {
		return ""
	}
	depth := 0
	var quote byte
	escaped := false
	for index := start; index < len(source); index++ {
		character := source[index]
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
		case open:
			depth++
		case close:
			depth--
			if depth == 0 {
				return strings.TrimSpace(source[start : index+1])
			}
		}
	}
	return ""
}

func workflowJSIdentifierByte(character byte) bool {
	return character == '_' || character == '$' ||
		character >= 'a' && character <= 'z' ||
		character >= 'A' && character <= 'Z' ||
		character >= '0' && character <= '9'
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

func workflowFirstNonNil(values ...any) any {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func seenWorkflowDefinitionSourcePaths(seen map[string]struct{}, definition protocol.WorkflowDefinition, fallback string) {
	if seen == nil {
		return
	}
	for _, path := range []string{
		workflowString(definition.Metadata["file_path"]),
		workflowString(definition.Metadata["trace_path"]),
		workflowString(definition.Metadata["source_script_path"]),
		fallback,
	} {
		if path == "" {
			continue
		}
		seen[path] = struct{}{}
	}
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
