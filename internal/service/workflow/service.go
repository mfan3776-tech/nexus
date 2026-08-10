// INPUT: Workflow repositories, Room runtime adapters, tool runners, lifecycle hooks, and change observers.
// OUTPUT: Cohesive Workflow service API for definitions, runs, commands, recovery, and runtime wiring.
// POS: Workflow service composition root below app/server and above storage, Room, Goal, and runtime adapters.
package workflow

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/infra/logx"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

// Service 提供 workflow 定义、命令入口和运行记录能力。
type Service struct {
	repo             *workflowstore.Repository
	room             roomRunner
	toolRunner       ToolRunner
	taskStopper      workflowTaskStopper
	roundStopper     workflowRoundStopper
	notifier         workflowChangeNotifier
	logger           *slog.Logger
	nowFn            func() time.Time
	idFactory        func(string) string
	scriptExecutor   workflowScriptExecutor
	workflowFileDirs []string
	fileSyncTimeout  time.Duration
	dispatchOwner    string
	runLocks         workflowRunLockSet
}

// NewService 创建 workflow 服务。
func NewService(repo *workflowstore.Repository) *Service {
	return &Service{
		repo:            repo,
		logger:          logx.NewDiscardLogger(),
		nowFn:           func() time.Time { return time.Now().UTC() },
		idFactory:       newID,
		scriptExecutor:  executeWorkflowScriptWithNode,
		fileSyncTimeout: workflowFileSyncRequestTimeout,
		dispatchOwner:   newID("workflow_dispatcher"),
	}
}

// SetLogger 注入 Workflow 业务日志实例。
func (s *Service) SetLogger(logger *slog.Logger) {
	if s == nil {
		return
	}
	if logger == nil {
		s.logger = logx.NewDiscardLogger()
		return
	}
	s.logger = logger
}

// ToolRequest 描述 workflow tool() 节点要调用的内建 MCP 工具。
type ToolRequest struct {
	OwnerUserID        string
	CurrentAgentID     string
	SessionKey         string
	RoomID             string
	ConversationID     string
	SourceContextType  string
	SourceContextID    string
	SourceContextLabel string
	GoalID             string
	GoalTaskID         string
	WorkflowID         string
	RunID              string
	NodeRunID          string
	NodeKey            string
	Server             string
	Name               string
	Arguments          map[string]any
	Metadata           map[string]any
}

// ToolResponse 是 workflow tool() 节点持久化并返回给 JS 脚本的工具结果。
type ToolResponse struct {
	Server            string
	Name              string
	Content           []map[string]any
	StructuredContent map[string]any
	Meta              map[string]any
	IsError           bool
}

// ToolRunner 执行 workflow tool() 节点。
type ToolRunner func(context.Context, ToolRequest) (ToolResponse, error)

// SetRoomRunner 注入 Room runtime，用于把 workflow run 派发到 Room 主执行链。
func (s *Service) SetRoomRunner(room roomRunner) {
	if s == nil {
		return
	}
	s.room = room
}

// SetToolRunner 注入内建 MCP 工具执行器，用于 workflow JS tool() 节点。
func (s *Service) SetToolRunner(runner ToolRunner) {
	if s == nil {
		return
	}
	s.toolRunner = runner
}

// SetTaskStopper 注入 runtime task 停止能力，用于取消 workflow 时停止已派发节点。
func (s *Service) SetTaskStopper(stopper workflowTaskStopper) {
	if s == nil {
		return
	}
	s.taskStopper = stopper
}

// SetRoundStopper 注入 Room root round 停止能力，用于尚未产生 task ID 的 active replacement。
func (s *Service) SetRoundStopper(stopper workflowRoundStopper) {
	if s == nil {
		return
	}
	s.roundStopper = stopper
}

// SetChangeNotifier 注入 workflow 变更广播器。
func (s *Service) SetChangeNotifier(notifier workflowChangeNotifier) {
	if s == nil {
		return
	}
	s.notifier = notifier
}

func (s *Service) validateDefinitionIdentity(ctx context.Context, ownerUserID string, workflowID string, name string, commandName string, commandEnabled bool) error {
	exists, err := s.repo.DefinitionNameExists(ctx, ownerUserID, name, workflowID)
	if err != nil {
		return err
	}
	if exists {
		return newInvalidInputError("workflow name 已存在")
	}
	if !commandEnabled {
		return nil
	}
	exists, err = s.repo.DefinitionCommandExists(ctx, ownerUserID, commandName, workflowID)
	if err != nil {
		return err
	}
	if exists {
		return newInvalidInputError("workflow command_name 已存在")
	}
	return nil
}

// ListDefinitions 返回当前 owner 可见的 workflow 定义。
func (s *Service) ListDefinitions(ctx context.Context, ownerUserID string, roomID string) (protocol.WorkflowDefinitionList, error) {
	if s == nil || s.repo == nil {
		return protocol.WorkflowDefinitionList{}, nil
	}
	seenFiles, err := s.syncFileDefinitionsForRequest(ctx, ownerUserID)
	if err != nil {
		return protocol.WorkflowDefinitionList{}, err
	}
	items, err := s.repo.ListDefinitions(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(roomID))
	if err != nil {
		return protocol.WorkflowDefinitionList{}, err
	}
	items = filterVisibleFileDefinitions(items, seenFiles)
	items = workflowDefinitionsWithTraceSummary(items)
	return protocol.WorkflowDefinitionList{Items: items}, nil
}

// GetDefinition 返回一个 workflow 定义。
func (s *Service) GetDefinition(ctx context.Context, ownerUserID string, workflowID string) (*protocol.WorkflowDefinition, error) {
	if s == nil || s.repo == nil {
		return nil, ErrDefinitionNotFound
	}
	seenFiles, err := s.syncFileDefinitionsForRequest(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}
	item, err := s.repo.GetDefinition(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(workflowID))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, ErrDefinitionNotFound
	}
	if workflowString(item.Metadata["source"]) == "file" {
		if _, exists := seenFiles[workflowString(item.Metadata["file_path"])]; seenFiles != nil && !exists {
			return nil, ErrDefinitionNotFound
		}
	}
	*item = workflowDefinitionWithTraceSummary(*item)
	return item, nil
}

// CreateDefinition 保存一个可复用 workflow。
func (s *Service) CreateDefinition(ctx context.Context, request protocol.CreateWorkflowDefinitionRequest) (*protocol.WorkflowDefinition, error) {
	if s == nil || s.repo == nil {
		return nil, ErrDefinitionNotFound
	}
	ownerUserID := strings.TrimSpace(request.OwnerUserID)
	name, title, err := normalizeDefinitionName(request.Name, request.Title)
	if err != nil {
		return nil, err
	}
	scope := normalizeScope(request.Scope, request.RoomID)
	commandEnabled := true
	if request.CommandEnabled != nil {
		commandEnabled = *request.CommandEnabled
	}
	commandName := normalizeCommandName(request.CommandName)
	if commandEnabled && commandName == "" {
		commandName = name
	}
	if !commandEnabled {
		commandName = ""
	} else {
		if !validCommandName(commandName) {
			return nil, newInvalidInputError("workflow command_name 不正确")
		}
		if reservedWorkflowCommandName(commandName) {
			return nil, newInvalidInputError("workflow command_name 已被系统保留")
		}
	}
	if err := s.validateDefinitionIdentity(ctx, ownerUserID, "", name, commandName, commandEnabled); err != nil {
		return nil, err
	}
	templateID := normalizeWorkflowTemplateID(request.TemplateID)
	templateSpec := workflowTemplateByID(templateID)
	if templateID != "" && templateSpec.TemplateID == "" {
		return nil, newInvalidInputError("workflow template_id 不存在")
	}
	script := strings.TrimSpace(request.Script)
	if script == "" {
		if templateSpec.TemplateID == "" {
			templateSpec = workflowTemplateByID(defaultWorkflowTemplateID)
		}
		script = DefaultScriptForTemplate(templateSpec.TemplateID, name, request.Description)
	}
	metadata := cloneMap(request.Metadata)
	if templateSpec.TemplateID != "" {
		metadata = workflowTemplateMetadata(metadata, templateSpec)
	}

	now := s.nowFn()
	item := protocol.WorkflowDefinition{
		WorkflowID:     s.idFactory("wf"),
		OwnerUserID:    ownerUserID,
		Scope:          scope,
		RoomID:         strings.TrimSpace(request.RoomID),
		Name:           name,
		Title:          title,
		Description:    strings.TrimSpace(request.Description),
		CommandName:    commandName,
		CommandEnabled: commandEnabled,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         script,
		Metadata:       metadata,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	item.Nodes = s.buildNodes(item.WorkflowID, request.Nodes, now)
	created, err := s.repo.CreateDefinition(ctx, item)
	if created != nil {
		*created = workflowDefinitionWithTraceSummary(*created)
		s.notifyWorkflowDefinitionChanged(ctx, "definition_created", *created)
	}
	return created, err
}

// UpdateDefinition 更新可复用 workflow 的数据库定义。
func (s *Service) UpdateDefinition(ctx context.Context, workflowID string, request protocol.UpdateWorkflowDefinitionRequest) (*protocol.WorkflowDefinition, error) {
	existing, err := s.GetDefinition(ctx, request.OwnerUserID, workflowID)
	if err != nil {
		return nil, err
	}
	if workflowString(existing.Metadata["source"]) == "file" {
		return nil, newInvalidInputError("file workflow 请修改源文件")
	}
	next := *existing
	if request.Title != nil {
		next.Title = strings.TrimSpace(*request.Title)
		if next.Title == "" {
			next.Title = next.Name
		}
	}
	if request.Description != nil {
		next.Description = strings.TrimSpace(*request.Description)
	}
	if request.CommandEnabled != nil {
		next.CommandEnabled = *request.CommandEnabled
	}
	if request.CommandName != nil {
		next.CommandName = normalizeCommandName(*request.CommandName)
	}
	if next.CommandEnabled && next.CommandName == "" {
		next.CommandName = next.Name
	}
	if !next.CommandEnabled {
		next.CommandName = ""
	} else {
		if !validCommandName(next.CommandName) {
			return nil, newInvalidInputError("workflow command_name 不正确")
		}
		if reservedWorkflowCommandName(next.CommandName) {
			return nil, newInvalidInputError("workflow command_name 已被系统保留")
		}
	}
	if request.Status != nil {
		next.Status = *request.Status
	}
	switch next.Status {
	case protocol.WorkflowDefinitionStatusDraft, protocol.WorkflowDefinitionStatusActive, protocol.WorkflowDefinitionStatusArchived:
	default:
		return nil, newInvalidInputError("workflow status 不正确")
	}
	if request.Script != nil {
		next.Script = strings.TrimSpace(*request.Script)
		if next.Script == "" {
			return nil, newInvalidInputError("workflow script 不能为空")
		}
	}
	if request.Metadata != nil {
		next.Metadata = cloneMap(request.Metadata)
	}
	if err := s.validateDefinitionIdentity(ctx, next.OwnerUserID, next.WorkflowID, next.Name, next.CommandName, next.CommandEnabled); err != nil {
		return nil, err
	}
	next.UpdatedAt = s.nowFn()
	updated, err := s.repo.UpdateDefinition(ctx, next)
	if err != nil {
		return nil, err
	}
	if updated == nil {
		return nil, ErrDefinitionNotFound
	}
	*updated = workflowDefinitionWithTraceSummary(*updated)
	s.notifyWorkflowDefinitionChanged(ctx, "definition_updated", *updated)
	return updated, nil
}

// ListRuns 返回 workflow run 列表。
func (s *Service) ListRuns(ctx context.Context, ownerUserID string, filter workflowstore.RunFilter) (protocol.WorkflowRunList, error) {
	if s == nil || s.repo == nil {
		return protocol.WorkflowRunList{}, nil
	}
	filter.OwnerUserID = strings.TrimSpace(ownerUserID)
	items, err := s.repo.ListRuns(ctx, filter)
	if err != nil {
		return protocol.WorkflowRunList{}, err
	}
	items = workflowRunsWithRecovery(items)
	return protocol.WorkflowRunList{Items: items}, nil
}

// ListRoomRuns 返回指定 Room conversation 下的 workflow runs。
func (s *Service) ListRoomRuns(ctx context.Context, ownerUserID string, roomID string, conversationID string, goalID string, limit int) (protocol.WorkflowRunList, error) {
	return s.ListScopedRoomRuns(ctx, ownerUserID, roomID, conversationID, goalID, "", limit)
}

// ListScopedRoomRuns 返回指定 Room conversation 和 Goal scope 下的 workflow runs。
func (s *Service) ListScopedRoomRuns(ctx context.Context, ownerUserID string, roomID string, conversationID string, goalID string, goalScope protocol.WorkflowRunGoalScope, limit int) (protocol.WorkflowRunList, error) {
	filter := workflowstore.RunFilter{
		RoomID:         strings.TrimSpace(roomID),
		ConversationID: strings.TrimSpace(conversationID),
		Limit:          limit,
	}
	if err := applyWorkflowRunGoalScope(&filter, goalID, goalScope); err != nil {
		return protocol.WorkflowRunList{}, err
	}
	return s.ListRuns(ctx, ownerUserID, filter)
}

// GetRun 返回单个 workflow run。
func (s *Service) GetRun(ctx context.Context, ownerUserID string, runID string) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	item, err := s.repo.GetRun(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(runID))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, ErrRunNotFound
	}
	*item = workflowRunWithRecovery(*item)
	return item, nil
}

// CreateRun 创建 workflow run，并由 JS workflow runtime 产出节点派发计划。
func (s *Service) CreateRun(ctx context.Context, workflowID string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	definition, err := s.GetDefinition(ctx, request.OwnerUserID, workflowID)
	if err != nil {
		return nil, err
	}
	if err := validateCreateRunScriptPath(*definition, request.ScriptPath); err != nil {
		return nil, err
	}
	if strings.TrimSpace(request.ResumeFromRunID) != "" {
		return s.resumeRunFromCreateRequest(ctx, *definition, request)
	}
	return s.createRunWithDefinition(ctx, *definition, request)
}

func (s *Service) createRunWithDefinition(ctx context.Context, definition protocol.WorkflowDefinition, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	if definition.Status != protocol.WorkflowDefinitionStatusActive {
		return nil, newInvalidInputError("workflow 未启用")
	}
	now := s.nowFn()
	run := protocol.WorkflowRun{
		RunID:          s.idFactory("wfr"),
		WorkflowID:     definition.WorkflowID,
		OwnerUserID:    strings.TrimSpace(request.OwnerUserID),
		RoomID:         strings.TrimSpace(request.RoomID),
		ConversationID: strings.TrimSpace(request.ConversationID),
		SessionKey:     strings.TrimSpace(request.SessionKey),
		GoalID:         strings.TrimSpace(request.GoalID),
		GoalTaskID:     strings.TrimSpace(request.GoalTaskID),
		Status:         protocol.WorkflowRunStatusQueued,
		Input:          workflowRunInputWithScriptPath(request.Input, request.ScriptPath),
		Decision:       workflowRunDecisionWithDefinitionSnapshot(request.Decision, definition),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	run.Execution = newWorkflowRunExecutionSnapshot(now)
	if run.SessionKey == "" && run.ConversationID != "" {
		run.SessionKey = protocol.BuildRoomSharedSessionKey(run.ConversationID)
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "run_created",
		Message:   "Workflow run queued for orchestration.",
		Payload: map[string]any{
			"workflow_id": definition.WorkflowID,
			"name":        definition.Name,
			"title":       definition.Title,
		},
		CreatedAt: now,
	}
	nodeRuns := s.buildInitialNodeRuns(definition.Nodes, run, now)
	createdRun, err := s.repo.CreateRun(ctx, run, event, nodeRuns)
	if err != nil {
		return nil, err
	}
	updatedRun, err := s.dispatchCreatedRun(ctx, definition, createdRun)
	if updatedRun != nil {
		*updatedRun = workflowRunWithRecovery(*updatedRun)
		s.notifyWorkflowRunChanged(ctx, "run_created", *updatedRun)
	}
	return updatedRun, err
}

// CreateRunFromCommand 通过 workflow slash command 创建 run。
func (s *Service) CreateRunFromCommand(ctx context.Context, commandName string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	definition, err := s.definitionForCommand(ctx, request.OwnerUserID, request.RoomID, commandName)
	if err != nil {
		return nil, err
	}
	if err := validateCreateRunScriptPath(*definition, request.ScriptPath); err != nil {
		return nil, err
	}
	if strings.TrimSpace(request.ResumeFromRunID) != "" {
		return s.resumeRunFromCreateRequest(ctx, *definition, request)
	}
	request.Input = normalizeWorkflowCommandRunInput(request.Input)
	if normalizeCommandName(definition.CommandName) != normalizeCommandName(commandName) {
		if alias, ok := workflowDefinitionCommandAlias(*definition, commandName); ok {
			request.Input = applyWorkflowCommandAliasArgs(request.Input, alias)
			if workflowCommandAliasNeedsOrchestration(request.Input, alias) {
				orchestrationDefinition := *definition
				orchestrationDefinition.Script = workflowCommandAliasOrchestrationScript(*definition, alias, request.Input)
				return s.createRunWithDefinition(ctx, orchestrationDefinition, request)
			}
		}
	}
	return s.createRunWithDefinition(ctx, *definition, request)
}

// CreateRunFromScriptPath creates or resumes a run from a Claude Workflow({scriptPath}) target.
func (s *Service) CreateRunFromScriptPath(ctx context.Context, scriptPath string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	definition, err := s.ResolveDefinitionFromScriptPath(ctx, request.OwnerUserID, scriptPath)
	if err != nil {
		return nil, err
	}
	request.ScriptPath = strings.TrimSpace(scriptPath)
	if strings.TrimSpace(request.ResumeFromRunID) != "" {
		return s.resumeRunFromCreateRequest(ctx, *definition, request)
	}
	return s.createRunWithDefinition(ctx, *definition, request)
}

func (s *Service) resumeRunFromCreateRequest(ctx context.Context, definition protocol.WorkflowDefinition, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	runID := strings.TrimSpace(request.ResumeFromRunID)
	if runID == "" {
		return nil, newInvalidInputError("resume_from_run_id 不能为空")
	}
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	run, err := s.repo.GetRun(ctx, strings.TrimSpace(request.OwnerUserID), runID)
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, ErrRunNotFound
	}
	if strings.TrimSpace(run.WorkflowID) != strings.TrimSpace(definition.WorkflowID) {
		return nil, newInvalidInputError("resume_from_run_id 不属于当前 workflow")
	}
	if err := validateResumeRunCreateScope(*run, request); err != nil {
		return nil, err
	}
	resumed, err := s.resumeWorkflowRun(ctx, request.OwnerUserID, runID, workflowResumeOptions{
		IncludePaused: true,
		Dispatch: workflowDispatchOptions{
			RedispatchMissingTasks: true,
		},
		ResumeEvent: &workflowResumeEvent{
			Reason: "resumeFromRunId launch request.",
			Source: "resume_from_run_id",
		},
	})
	if resumed != nil {
		*resumed = workflowRunWithRecovery(*resumed)
	}
	return resumed, err
}

func validateResumeRunCreateScope(run protocol.WorkflowRun, request protocol.CreateWorkflowRunRequest) error {
	if expected := strings.TrimSpace(request.RoomID); expected != "" && strings.TrimSpace(run.RoomID) != expected {
		return newInvalidInputError("resume_from_run_id 不属于当前 Room")
	}
	if expected := strings.TrimSpace(request.ConversationID); expected != "" && strings.TrimSpace(run.ConversationID) != expected {
		return newInvalidInputError("resume_from_run_id 不属于当前会话")
	}
	if expected := strings.TrimSpace(request.GoalID); expected != "" && strings.TrimSpace(run.GoalID) != "" && strings.TrimSpace(run.GoalID) != expected {
		return newInvalidInputError("resume_from_run_id 不属于当前 Goal")
	}
	return nil
}

func validateCreateRunScriptPath(definition protocol.WorkflowDefinition, scriptPath string) error {
	scriptPath = strings.TrimSpace(scriptPath)
	if scriptPath == "" {
		return nil
	}
	if !workflowDefinitionMatchesScriptPath(definition, workflowScriptPathCandidates(scriptPath), workflowScriptPathSuffixes(scriptPath)) {
		return newInvalidInputError("script_path 不属于当前 workflow")
	}
	return nil
}

func workflowRunInputWithScriptPath(input map[string]any, scriptPath string) map[string]any {
	next := cloneMap(input)
	if scriptPath = strings.TrimSpace(scriptPath); scriptPath != "" {
		if next == nil {
			next = map[string]any{}
		}
		next["script_path"] = scriptPath
	}
	return next
}

func normalizeWorkflowCommandRunInput(input map[string]any) map[string]any {
	next := cloneMap(input)
	rawArgs, ok := next["args"].(string)
	if !ok {
		return next
	}
	decoded, ok := decodeWorkflowCommandJSONArgs(rawArgs)
	if ok {
		next["args"] = decoded
	}
	return next
}

func decodeWorkflowCommandJSONArgs(raw string) (any, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil, false
	}
	var decoded any
	if err := json.Unmarshal([]byte(trimmed), &decoded); err != nil {
		return nil, false
	}
	switch decoded.(type) {
	case map[string]any, []any:
		return decoded, true
	default:
		return nil, false
	}
}

func (s *Service) buildInitialNodeRuns(nodes []protocol.WorkflowNode, run protocol.WorkflowRun, now time.Time) []protocol.WorkflowNodeRun {
	if len(nodes) == 0 {
		return nil
	}
	items := make([]protocol.WorkflowNodeRun, 0, len(nodes))
	for _, node := range nodes {
		input := map[string]any{
			"run_input":  cloneMap(run.Input),
			"depends_on": append([]string(nil), node.DependsOn...),
		}
		items = append(items, protocol.WorkflowNodeRun{
			NodeRunID:    s.idFactory("wfnr"),
			RunID:        run.RunID,
			NodeID:       node.NodeID,
			NodeKey:      node.NodeKey,
			Attempt:      1,
			Status:       protocol.WorkflowNodeRunStatusPending,
			ExecutorType: node.ExecutorType,
			ExecutorRef:  node.ExecutorRef,
			Input:        input,
			CreatedAt:    now,
			UpdatedAt:    now,
		})
	}
	return items
}

// ListCommands 返回 workflow slash command catalog。
func (s *Service) ListCommands(ctx context.Context, ownerUserID string, roomID string) (protocol.WorkflowCommandList, error) {
	if s == nil || s.repo == nil {
		return protocol.WorkflowCommandList{}, nil
	}
	seenFiles, err := s.syncFileDefinitionsForRequest(ctx, ownerUserID)
	if err != nil {
		return protocol.WorkflowCommandList{}, err
	}
	definitions, err := s.repo.ListCommandDefinitions(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(roomID))
	if err != nil {
		return protocol.WorkflowCommandList{}, err
	}
	definitions = filterVisibleFileDefinitions(definitions, seenFiles)
	items := []protocol.WorkflowCommand{
		{
			CommandName: "workflows",
			Title:       "Workflows",
			Description: "Open the reusable workflow workbench.",
			Source:      "system",
			Enabled:     true,
		},
	}
	seenCommands := map[string]struct{}{"workflows": {}}
	for _, definition := range definitions {
		items = appendWorkflowCommandItem(items, seenCommands, definition, workflowCommandAlias{})
		for _, alias := range workflowDefinitionCommandAliases(definition) {
			items = appendWorkflowCommandItem(items, seenCommands, definition, alias)
		}
	}
	return protocol.WorkflowCommandList{Items: items}, nil
}

func appendWorkflowCommandItem(items []protocol.WorkflowCommand, seen map[string]struct{}, definition protocol.WorkflowDefinition, alias workflowCommandAlias) []protocol.WorkflowCommand {
	commandName := normalizeCommandName(definition.CommandName)
	title := definition.Title
	description := workflowCommandDescription(definition)
	argumentHint := ""
	requiresCommandOrchestration := false
	if alias.CommandName != "" {
		commandName = normalizeCommandName(alias.CommandName)
		title = alias.CommandName
		description = workflowFirstNonEmpty(alias.Description, description)
		argumentHint = alias.ArgumentHint
		requiresCommandOrchestration = workflowCommandAliasRequiresOrchestration(alias)
	}
	if commandName == "" {
		return items
	}
	if _, exists := seen[commandName]; exists {
		return items
	}
	seen[commandName] = struct{}{}
	return append(items, protocol.WorkflowCommand{
		CommandName:                  commandName,
		Title:                        title,
		Description:                  description,
		WhenToUse:                    workflowString(definition.Metadata["when_to_use"]),
		ArgumentHint:                 argumentHint,
		RequiresCommandOrchestration: requiresCommandOrchestration,
		DefinitionSource:             workflowString(definition.Metadata["source"]),
		TemplateID:                   workflowString(definition.Metadata["template_id"]),
		TemplateTitle:                workflowString(definition.Metadata["template_title"]),
		Capabilities:                 workflowCommandCapabilities(definition.Metadata["capabilities"]),
		FilePath:                     workflowString(definition.Metadata["file_path"]),
		CommandFilePath:              alias.CommandFilePath,
		ArgsTemplate:                 cloneMap(alias.ArgsTemplate),
		Phases:                       workflowCommandPhaseSummaries(definition.Metadata["phases"]),
		RuntimeHelpers:               workflowCommandRuntimeHelpers(definition.Metadata["runtime_helpers"]),
		RecoveryRules:                workflowCommandRecoveryRules(definition.Metadata["recovery_rules"]),
		ClaudeTrace:                  workflowClaudeTraceSummary(definition.Metadata),
		Source:                       "workflow",
		WorkflowID:                   definition.WorkflowID,
		Enabled:                      definition.CommandEnabled,
	})
}

func workflowCommandDescription(definition protocol.WorkflowDefinition) string {
	return workflowFirstNonEmpty(
		workflowString(definition.Metadata["when_to_use"]),
		definition.Description,
	)
}

func workflowCommandCapabilities(value any) []string {
	switch typed := value.(type) {
	case []string:
		return compactWorkflowStrings(typed)
	case []any:
		items := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := strings.TrimSpace(workflowString(item)); text != "" {
				items = append(items, text)
			}
		}
		return compactWorkflowStrings(items)
	case string:
		return compactWorkflowStrings(strings.Split(typed, ","))
	default:
		return nil
	}
}

func compactWorkflowStrings(values []string) []string {
	result := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func workflowCommandPhaseSummaries(value any) []protocol.WorkflowCommandPhase {
	switch typed := value.(type) {
	case []protocol.WorkflowCommandPhase:
		return compactWorkflowCommandPhases(typed)
	case []map[string]any:
		phases := make([]protocol.WorkflowCommandPhase, 0, len(typed))
		for _, item := range typed {
			phases = append(phases, workflowCommandPhaseFromMap(item))
		}
		return compactWorkflowCommandPhases(phases)
	case []any:
		phases := make([]protocol.WorkflowCommandPhase, 0, len(typed))
		for _, item := range typed {
			switch phase := item.(type) {
			case string:
				phases = append(phases, protocol.WorkflowCommandPhase{Title: strings.TrimSpace(phase)})
			case map[string]any:
				phases = append(phases, workflowCommandPhaseFromMap(phase))
			}
		}
		return compactWorkflowCommandPhases(phases)
	case []string:
		phases := make([]protocol.WorkflowCommandPhase, 0, len(typed))
		for _, item := range typed {
			phases = append(phases, protocol.WorkflowCommandPhase{Title: strings.TrimSpace(item)})
		}
		return compactWorkflowCommandPhases(phases)
	default:
		return nil
	}
}

func workflowCommandPhaseFromMap(item map[string]any) protocol.WorkflowCommandPhase {
	return protocol.WorkflowCommandPhase{
		Title:  strings.TrimSpace(workflowString(item["title"])),
		Detail: strings.TrimSpace(workflowString(item["detail"])),
	}
}

func compactWorkflowCommandPhases(input []protocol.WorkflowCommandPhase) []protocol.WorkflowCommandPhase {
	result := make([]protocol.WorkflowCommandPhase, 0, len(input))
	for _, item := range input {
		item.Title = strings.TrimSpace(item.Title)
		item.Detail = strings.TrimSpace(item.Detail)
		if item.Title == "" {
			continue
		}
		result = append(result, item)
	}
	return result
}

func workflowCommandRuntimeHelpers(value any) []protocol.WorkflowTemplateRuntimeHelper {
	switch typed := value.(type) {
	case []protocol.WorkflowTemplateRuntimeHelper:
		return compactWorkflowRuntimeHelpers(typed)
	case []map[string]any:
		helpers := make([]protocol.WorkflowTemplateRuntimeHelper, 0, len(typed))
		for _, item := range typed {
			helpers = append(helpers, workflowCommandRuntimeHelperFromMap(item))
		}
		return compactWorkflowRuntimeHelpers(helpers)
	case []any:
		helpers := make([]protocol.WorkflowTemplateRuntimeHelper, 0, len(typed))
		for _, item := range typed {
			switch helper := item.(type) {
			case string:
				helpers = append(helpers, protocol.WorkflowTemplateRuntimeHelper{Name: strings.TrimSpace(helper)})
			case map[string]any:
				helpers = append(helpers, workflowCommandRuntimeHelperFromMap(helper))
			}
		}
		return compactWorkflowRuntimeHelpers(helpers)
	case []string:
		helpers := make([]protocol.WorkflowTemplateRuntimeHelper, 0, len(typed))
		for _, item := range typed {
			helpers = append(helpers, protocol.WorkflowTemplateRuntimeHelper{Name: strings.TrimSpace(item)})
		}
		return compactWorkflowRuntimeHelpers(helpers)
	default:
		return nil
	}
}

func workflowCommandRuntimeHelperFromMap(item map[string]any) protocol.WorkflowTemplateRuntimeHelper {
	return protocol.WorkflowTemplateRuntimeHelper{
		Name:             strings.TrimSpace(workflowString(item["name"])),
		Signature:        strings.TrimSpace(workflowString(item["signature"])),
		Description:      strings.TrimSpace(workflowString(item["description"])),
		RecoveryBehavior: strings.TrimSpace(workflowString(item["recovery_behavior"])),
	}
}

func compactWorkflowRuntimeHelpers(input []protocol.WorkflowTemplateRuntimeHelper) []protocol.WorkflowTemplateRuntimeHelper {
	result := make([]protocol.WorkflowTemplateRuntimeHelper, 0, len(input))
	for _, item := range input {
		item.Name = strings.TrimSpace(item.Name)
		item.Signature = strings.TrimSpace(item.Signature)
		item.Description = strings.TrimSpace(item.Description)
		item.RecoveryBehavior = strings.TrimSpace(item.RecoveryBehavior)
		if item.Name == "" {
			continue
		}
		result = append(result, item)
	}
	return result
}

func workflowCommandRecoveryRules(value any) []protocol.WorkflowTemplateRecoveryRule {
	switch typed := value.(type) {
	case []protocol.WorkflowTemplateRecoveryRule:
		return compactWorkflowRecoveryRules(typed)
	case []map[string]any:
		rules := make([]protocol.WorkflowTemplateRecoveryRule, 0, len(typed))
		for _, item := range typed {
			rules = append(rules, workflowCommandRecoveryRuleFromMap(item))
		}
		return compactWorkflowRecoveryRules(rules)
	case []any:
		rules := make([]protocol.WorkflowTemplateRecoveryRule, 0, len(typed))
		for _, item := range typed {
			switch rule := item.(type) {
			case string:
				rules = append(rules, protocol.WorkflowTemplateRecoveryRule{Title: strings.TrimSpace(rule)})
			case map[string]any:
				rules = append(rules, workflowCommandRecoveryRuleFromMap(rule))
			}
		}
		return compactWorkflowRecoveryRules(rules)
	case []string:
		rules := make([]protocol.WorkflowTemplateRecoveryRule, 0, len(typed))
		for _, item := range typed {
			rules = append(rules, protocol.WorkflowTemplateRecoveryRule{Title: strings.TrimSpace(item)})
		}
		return compactWorkflowRecoveryRules(rules)
	default:
		return nil
	}
}

func workflowCommandRecoveryRuleFromMap(item map[string]any) protocol.WorkflowTemplateRecoveryRule {
	return protocol.WorkflowTemplateRecoveryRule{
		Title:  strings.TrimSpace(workflowString(item["title"])),
		Detail: strings.TrimSpace(workflowString(item["detail"])),
	}
}

func compactWorkflowRecoveryRules(input []protocol.WorkflowTemplateRecoveryRule) []protocol.WorkflowTemplateRecoveryRule {
	result := make([]protocol.WorkflowTemplateRecoveryRule, 0, len(input))
	for _, item := range input {
		item.Title = strings.TrimSpace(item.Title)
		item.Detail = strings.TrimSpace(item.Detail)
		if item.Title == "" {
			continue
		}
		result = append(result, item)
	}
	return result
}

func (s *Service) definitionForCommand(ctx context.Context, ownerUserID string, roomID string, commandName string) (*protocol.WorkflowDefinition, error) {
	if s == nil || s.repo == nil {
		return nil, ErrDefinitionNotFound
	}
	commandName = normalizeCommandName(commandName)
	if commandName == "" || reservedWorkflowCommandName(commandName) {
		return nil, ErrDefinitionNotFound
	}
	seenFiles, err := s.syncFileDefinitionsForRequest(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}
	definitions, err := s.repo.ListCommandDefinitions(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(roomID))
	if err != nil {
		return nil, err
	}
	for _, definition := range filterVisibleFileDefinitions(definitions, seenFiles) {
		if normalizeCommandName(definition.CommandName) == commandName {
			return &definition, nil
		}
	}
	for _, definition := range filterVisibleFileDefinitions(definitions, seenFiles) {
		for _, alias := range workflowDefinitionCommandAliases(definition) {
			if normalizeCommandName(alias.CommandName) == commandName {
				return &definition, nil
			}
		}
	}
	return nil, ErrDefinitionNotFound
}
