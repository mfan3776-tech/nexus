// INPUT: Agent 配置、workspace managed skills 与运行时能力。
// OUTPUT: Agent system prompt 及 Goal/Workflow 工具使用约束。
// POS: Agent 服务的运行时 prompt 装配入口。
package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	"github.com/nexus-research-lab/nexus/internal/infra/confinedfs"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

var defaultWorkspacePromptFiles = []string{
	"AGENTS.md",
	"USER.md",
	"SOUL.md",
	"TOOLS.md",
}

var mainAgentWorkspacePromptFiles = []string{
	"USER.md",
}

type promptBuilder struct {
	config config.Config
}

type promptBuildScope struct {
	isMainAgent   bool
	workspacePath string
	skillNames    []string
}

func newPromptBuilder(cfg config.Config) *promptBuilder {
	return &promptBuilder{config: cfg}
}

// Build 构建运行时附加系统提示词。
func (b *promptBuilder) Build(ctx context.Context, agentValue *protocol.Agent) (string, error) {
	if agentValue == nil {
		return "", nil
	}

	scope := b.newBuildScope(agentValue)
	sections := make([]string, 0, 8)
	sections = appendPromptSection(sections, b.loadStaticPrompt(scope))
	sections = appendPromptSection(sections, buildRuntimeScopeSection(ctx))
	for _, section := range buildAgentProfileSections(agentValue, scope) {
		sections = appendPromptSection(sections, section)
	}
	sections = appendPromptSection(sections, buildManagedWorkflowUsageSection())
	sections = appendPromptSection(sections, buildManagedSkillUsageSection(scope))

	fileSections, err := loadWorkspacePromptSections(scope)
	if err != nil {
		return "", err
	}
	for _, section := range fileSections {
		sections = appendPromptSection(sections, section)
	}
	if len(sections) == 0 {
		return "", nil
	}
	return strings.Join(sections, "\n\n---\n\n"), nil
}

func (b *promptBuilder) newBuildScope(agentValue *protocol.Agent) promptBuildScope {
	workspacePath := strings.TrimSpace(agentValue.WorkspacePath)
	if workspacePath == "" {
		workspacePath = ResolveWorkspacePath(b.config, agentValue.OwnerUserID, agentValue.AgentID)
	}
	skillNames := make([]string, 0, len(agentValue.Options.SkillIDs))
	for _, reference := range agentValue.Options.SkillIDs {
		name := strings.TrimSpace(reference)
		if externalName, ok := protocol.ParseExternalSkillReference(name); ok {
			name = externalName
		}
		if name != "" {
			skillNames = append(skillNames, name)
		}
	}
	return promptBuildScope{
		isMainAgent:   isMainAgentPrompt(agentValue, b.config.DefaultAgentID),
		workspacePath: workspacePath,
		skillNames:    skillNames,
	}
}

func (b *promptBuilder) loadStaticPrompt(scope promptBuildScope) string {
	if scope.isMainAgent {
		return firstNonEmptyPrompt(b.config.MainAgentSystemPrompt, defaultMainAgentSystemPrompt)
	}
	return firstNonEmptyPrompt(b.config.BaseSystemPrompt, defaultBaseSystemPrompt)
}

func (scope promptBuildScope) workspacePromptFiles() []string {
	if scope.isMainAgent {
		return mainAgentWorkspacePromptFiles
	}
	return defaultWorkspacePromptFiles
}

func appendPromptSection(sections []string, section string) []string {
	section = strings.TrimSpace(section)
	if section == "" {
		return sections
	}
	return append(sections, section)
}

func buildManagedSkillUsageSection(scope promptBuildScope) string {
	sections := []string{}
	if hasSelectedSkill(scope, "goal-manager") {
		sections = append(sections, strings.Join([]string{
			"## Goal Skill 使用要求",
			"- 用户明确要求启动、设定、继续或纠正当前会话 Goal 时，必须先使用 Skill 工具加载 goal-manager，再调用当前工具列表中可见的 Goal MCP 工具。",
			"- Nexus 中 Goal MCP 工具通常显示为 mcp__nexus_goal__get_goal、mcp__nexus_goal__create_goal、mcp__nexus_goal__retarget_goal、mcp__nexus_goal__update_goal；如果运行时只暴露裸名 get_goal/create_goal/retarget_goal/update_goal，它们是同一组能力。",
			"- 不要使用 /goal 文本命令；Goal 的模型入口是 goal-manager + mcp__nexus_goal__* 工具，用户入口是界面的启动 Goal 按钮。",
			"- 只有用户或系统/开发者明确要求 Goal 时才创建；普通一次性请求、提醒和定时任务不要自动创建 Goal。",
			"- 只有用户明确纠正当前 active Goal 的 objective 时才调用 retarget_goal；必须保留同一 Goal，绝不能先完成旧 Goal 再创建新 Goal。",
			"- token_budget 只有用户明确给出预算时才传；暂停、恢复、清理、预算限制和用量限制由用户或系统控制。",
			"- 完成目标前必须确认没有剩余必要工作；同一阻塞条件连续出现且无法推进时，才可标记 blocked。",
		}, "\n"))
	}
	if len(sections) == 0 {
		return ""
	}
	return strings.Join(sections, "\n\n")
}

func buildManagedWorkflowUsageSection() string {
	return strings.Join([]string{
		"## Workflow Tool 使用要求",
		"- 只有当前工具列表真实暴露 mcp__nexus_workflow__* 时，才可以启动或管理 Workflow；DM/单 Agent runtime 如果没有这些工具，不要伪造 /command、nexusctl、文件或普通文本来模拟 Workflow。",
		"- 当前可见 mcp__nexus_workflow__* 时，说明当前 Room runtime 支持模型主动启动和管理可复用 Workflow。",
		"- 对可复用、多步骤、长时间运行、需要断点恢复、需要派发/协调多个子 agent 的任务，优先判断是否应该调用 Workflow 工具，而不是只靠文本计划继续推进。",
		"- 如果用户明确输入或要求执行某个 Workflow slash command，调用 mcp__nexus_workflow__start_workflow；不要把 /command 当普通聊天文本发送。",
		"- 不确定该不该使用 Workflow 或该选哪个现有 workflow 时，先调用 mcp__nexus_workflow__recommend_workflows；只需要完整目录时再调用 mcp__nexus_workflow__list_workflows。",
		"- 启动前需要确认脚本、阶段、DAG 节点、参数或 command alias 行为时，调用 mcp__nexus_workflow__get_workflow_definition；启动时把自然语言或结构化参数放入 args，Room runtime 会自动绑定当前 Room、conversation、session 和 active Goal。",
		"- active Goal 中启动新的长流程前，先调用 mcp__nexus_workflow__list_workflow_runs 并使用 goal_scope=current_goal，避免重复启动已有可等待、可恢复或可重试的 Workflow run。",
		"- 需要查看长流程状态时调用 mcp__nexus_workflow__list_workflow_runs 或 mcp__nexus_workflow__get_workflow_run，并优先按返回的 recovery.suggested_actions 选择 wait、resume、retry、redispatch、pause 或 cancel。",
		"- 需要增量审计完整 Workflow 事件时调用 mcp__nexus_workflow__list_workflow_run_events，并用 next_after_sequence 翻页；如果返回 history_gap 或 cursor_ahead，先调用 get_workflow_run 重读 canonical snapshot，不要跳过缺口推断恢复状态。",
		"- 需要停住自动推进时用 mcp__nexus_workflow__pause_workflow，需要终止错误流程时用 mcp__nexus_workflow__cancel_workflow，暂停后继续用 mcp__nexus_workflow__resume_workflow；失败、取消或跳过的节点用 mcp__nexus_workflow__retry_workflow_node。",
		"- 普通一次性回答、简单文件编辑和不需要复用编排的任务不要启动 Workflow。",
	}, "\n")
}

func hasSelectedSkill(scope promptBuildScope, skillName string) bool {
	for _, selected := range scope.skillNames {
		if strings.EqualFold(strings.TrimSpace(selected), skillName) {
			return true
		}
	}
	// 兼容旧 Agent：迁移完成前仍允许从 workspace 文件判断已部署状态。
	if strings.TrimSpace(scope.workspacePath) == "" {
		return false
	}
	root, err := confinedfs.Open(scope.workspacePath)
	if err != nil {
		return false
	}
	defer root.Close()
	_, err = root.Stat(filepath.ToSlash(filepath.Join(".agents", "skills", skillName, "SKILL.md")))
	return err == nil
}

func firstNonEmptyPrompt(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func isMainAgentPrompt(agentValue *protocol.Agent, defaultAgentID string) bool {
	if agentValue == nil {
		return false
	}
	return agentValue.IsMain || strings.TrimSpace(agentValue.AgentID) == strings.TrimSpace(defaultAgentID)
}

func buildRuntimeScopeSection(ctx context.Context) string {
	principal := authctx.PrincipalFromContext(ctx)
	state, hasState := authctx.StateFromContext(ctx)
	userID, hasUserID := authctx.CurrentUserID(ctx)

	lines := []string{"## Runtime Scope"}
	switch {
	case hasUserID:
		lines = append(lines,
			"Mode: multi-user user scope",
			"Current user_id: "+userID,
		)
		if principal != nil && strings.TrimSpace(principal.Username) != "" {
			lines = append(lines, "Current username: "+strings.TrimSpace(principal.Username))
		}
		lines = append(lines, "Scope: this user only.")
	case hasState && state.AuthRequired:
		lines = append(lines, "Mode: authenticated system scope")
	default:
		lines = append(lines,
			"Mode: single-user system scope",
			"Current principal: "+authctx.SystemUserID,
		)
	}
	return strings.Join(lines, "\n")
}

func buildAgentProfileSections(agentValue *protocol.Agent, scope promptBuildScope) []string {
	if agentValue == nil {
		return nil
	}
	agentID := strings.TrimSpace(agentValue.AgentID)
	identityName := strings.TrimSpace(agentValue.Name)
	if identityName == "" {
		identityName = agentID
	}

	lines := []string{"## Agent Identity"}
	if identityName != "" || agentID != "" {
		lines = append(lines, fmt.Sprintf("Identity: %s (%s)", identityName, agentID))
	}
	if strings.TrimSpace(scope.workspacePath) != "" {
		lines = append(lines, "WORKING DIRECTORY: "+strings.TrimSpace(scope.workspacePath))
	}
	sections := []string{strings.Join(lines, "\n")}

	description := strings.TrimSpace(agentValue.Description)
	vibeTags := compactStringValues(agentValue.VibeTags)
	if description == "" && len(vibeTags) == 0 {
		return sections
	}

	lines = []string{"## Agent Profile"}
	if description != "" {
		lines = append(lines, "Description: "+description)
	}
	if len(vibeTags) > 0 {
		lines = append(lines, "Vibe Tags: "+strings.Join(vibeTags, ", "))
	}
	return append(sections, strings.Join(lines, "\n"))
}

func compactStringValues(values []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		result = append(result, value)
	}
	return result
}

func loadWorkspacePromptSections(scope promptBuildScope) ([]string, error) {
	if strings.TrimSpace(scope.workspacePath) == "" {
		return nil, nil
	}
	files := scope.workspacePromptFiles()
	sections := make([]string, 0, len(files))
	for _, fileName := range files {
		content, err := readOptionalWorkspacePromptFile(scope.workspacePath, fileName)
		if err != nil {
			return nil, err
		}
		sections = appendPromptSection(sections, formatWorkspacePromptSection(fileName, content))
	}
	return sections, nil
}

func readOptionalWorkspacePromptFile(workspacePath string, fileName string) (string, error) {
	root, err := confinedfs.Open(strings.TrimSpace(workspacePath))
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	defer root.Close()
	content, err := root.ReadFile(filepath.ToSlash(fileName))
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	return strings.TrimSpace(string(content)), nil
}

// formatWorkspacePromptSection 在运行时提示词边界注入来源文件名，避免污染用户实际模板。
func formatWorkspacePromptSection(fileName string, content string) string {
	fileName = strings.TrimSpace(fileName)
	content = strings.TrimSpace(content)
	if fileName == "" || content == "" {
		return content
	}
	heading := "# " + fileName
	if content == heading || strings.HasPrefix(content, heading+"\n") {
		return content
	}
	return heading + "\n\n" + content
}

// BuildUserMessageSuffix 构建追加到最后一条用户消息后的动态上下文。
func (b *promptBuilder) BuildUserMessageSuffix(ctx context.Context, agentValue *protocol.Agent, emotionContextID string) string {
	workspacePath := ""
	if agentValue != nil {
		scope := b.newBuildScope(agentValue)
		workspacePath = scope.workspacePath
	}
	// 时间不再由本层注入：runtime（nexus-agent-sdk-go）的基础提示已含权威时间，
	// 且秒级时间戳会污染 prompt 前缀缓存。此处只保留情绪态。
	emotionView := LoadRuntimeEmotionView(workspacePath, emotionContextID, time.Now())
	sections := make([]string, 0, 1)
	sections = appendPromptSection(sections, buildRuntimeEmotionSection(agentValue, emotionView))
	if len(sections) == 0 {
		return ""
	}
	return strings.Join([]string{
		"<nexus_runtime_context>",
		strings.Join(sections, "\n\n"),
		"</nexus_runtime_context>",
	}, "\n")
}

func buildRuntimeEmotionSection(agentValue *protocol.Agent, view RuntimeEmotionView) string {
	name := strings.TrimSpace(agentValueName(agentValue))
	if name == "" {
		name = "Nexus"
	}
	lines := []string{
		"## Emotion State",
		fmt.Sprintf("Base: %s (energy %d/10, valence %d/10) - %s", view.Base.Mood, view.Base.Energy, view.Base.Valence, view.Base.Description),
	}
	if view.Context != nil {
		lines = append(lines, fmt.Sprintf("Context: %s (valence %d/10) - %s", view.Context.Mood, view.Context.Valence, view.Context.Trigger))
	}
	lines = append(lines,
		fmt.Sprintf("Composite: %s (energy %d/10, valence %d/10) - %s", view.Composite.Mood, view.Composite.Energy, view.Composite.Valence, view.Composite.Description),
		fmt.Sprintf("Fatigue: %s (%d/100)", view.Fatigue.Status, view.Fatigue.Level),
	)
	return strings.Join(lines, "\n")
}

func agentValueName(agentValue *protocol.Agent) string {
	if agentValue == nil {
		return ""
	}
	if name := strings.TrimSpace(agentValue.Name); name != "" {
		return name
	}
	return strings.TrimSpace(agentValue.AgentID)
}
