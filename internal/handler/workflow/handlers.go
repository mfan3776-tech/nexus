package workflow

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	handlershared "github.com/nexus-research-lab/nexus/internal/handler/shared"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	authsvc "github.com/nexus-research-lab/nexus/internal/service/auth"
	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

// Handlers 封装 workflow HTTP handlers。
type Handlers struct {
	api       *handlershared.API
	workflows *workflowsvc.Service
}

// New 创建 workflow handlers。
func New(api *handlershared.API, workflows *workflowsvc.Service) *Handlers {
	return &Handlers{api: api, workflows: workflows}
}

// HandleListDefinitions 返回 workflow 定义列表。
func (h *Handlers) HandleListDefinitions(writer http.ResponseWriter, request *http.Request) {
	items, err := h.workflows.ListDefinitions(
		request.Context(),
		authsvc.OwnerUserID(request.Context()),
		request.URL.Query().Get("room_id"),
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, items)
}

// HandleListTemplates 返回 workflow 创建模板目录。
func (h *Handlers) HandleListTemplates(writer http.ResponseWriter, _ *http.Request) {
	h.api.WriteSuccess(writer, h.workflows.ListTemplates())
}

// HandleCreateDefinition 创建 workflow 定义。
func (h *Handlers) HandleCreateDefinition(writer http.ResponseWriter, request *http.Request) {
	var input protocol.CreateWorkflowDefinitionRequest
	if !h.api.BindJSON(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.CreateDefinition(request.Context(), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleGetDefinition 返回 workflow 定义详情。
func (h *Handlers) HandleGetDefinition(writer http.ResponseWriter, request *http.Request) {
	item, err := h.workflows.GetDefinition(
		request.Context(),
		authsvc.OwnerUserID(request.Context()),
		chi.URLParam(request, "workflow_id"),
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleUpdateDefinition 更新 workflow 定义。
func (h *Handlers) HandleUpdateDefinition(writer http.ResponseWriter, request *http.Request) {
	var input protocol.UpdateWorkflowDefinitionRequest
	if !h.api.BindJSON(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.UpdateDefinition(request.Context(), chi.URLParam(request, "workflow_id"), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleCreateRun 创建 workflow run。
func (h *Handlers) HandleCreateRun(writer http.ResponseWriter, request *http.Request) {
	var input protocol.CreateWorkflowRunRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.CreateRun(request.Context(), chi.URLParam(request, "workflow_id"), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleCreateRunFromCommand 通过 workflow slash command 创建 run。
func (h *Handlers) HandleCreateRunFromCommand(writer http.ResponseWriter, request *http.Request) {
	var input protocol.CreateWorkflowRunRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.CreateRunFromCommand(
		request.Context(),
		chi.URLParam(request, "command_name"),
		input,
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleListRuns 返回 workflow run 列表。
func (h *Handlers) HandleListRuns(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	goalScope := protocol.WorkflowRunGoalScope(strings.ToLower(strings.TrimSpace(query.Get("goal_scope"))))
	goalID := strings.TrimSpace(query.Get("goal_id"))
	filter := workflowstore.RunFilter{
		WorkflowID:     query.Get("workflow_id"),
		RoomID:         query.Get("room_id"),
		ConversationID: query.Get("conversation_id"),
		Limit:          queryInt(query.Get("limit")),
	}
	switch goalScope {
	case "":
		filter.GoalID = goalID
	case protocol.WorkflowRunGoalScopeRoom:
	case protocol.WorkflowRunGoalScopeCurrentGoal, protocol.WorkflowRunGoalScopeGoal:
		if goalID == "" {
			h.api.WriteFailure(writer, http.StatusBadRequest, "goal_scope requires goal_id")
			return
		}
		filter.GoalID = goalID
	case protocol.WorkflowRunGoalScopeUnbound:
		filter.GoalIDEmpty = true
	default:
		h.api.WriteFailure(writer, http.StatusBadRequest, "unsupported workflow goal_scope")
		return
	}
	items, err := h.workflows.ListRuns(
		request.Context(),
		authsvc.OwnerUserID(request.Context()),
		filter,
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, items)
}

// HandleGetRun 返回 workflow run 详情。
func (h *Handlers) HandleGetRun(writer http.ResponseWriter, request *http.Request) {
	item, err := h.workflows.GetRun(
		request.Context(),
		authsvc.OwnerUserID(request.Context()),
		chi.URLParam(request, "run_id"),
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleResumeRun 恢复 workflow run。
func (h *Handlers) HandleResumeRun(writer http.ResponseWriter, request *http.Request) {
	var input protocol.ResumeWorkflowRunRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.ResumeRun(request.Context(), chi.URLParam(request, "run_id"), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleResumeActiveRuns 恢复匹配范围内仍可推进的 workflow runs。
func (h *Handlers) HandleResumeActiveRuns(writer http.ResponseWriter, request *http.Request) {
	var input protocol.ResumeWorkflowRunsRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	items, err := h.workflows.ResumeActiveRuns(request.Context(), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, items)
}

// HandlePauseRun 暂停 workflow run。
func (h *Handlers) HandlePauseRun(writer http.ResponseWriter, request *http.Request) {
	var input protocol.PauseWorkflowRunRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.PauseRun(request.Context(), chi.URLParam(request, "run_id"), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleCancelRun 取消 workflow run。
func (h *Handlers) HandleCancelRun(writer http.ResponseWriter, request *http.Request) {
	var input protocol.CancelWorkflowRunRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.CancelRun(request.Context(), chi.URLParam(request, "run_id"), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleRetryNodeRun 重试 workflow 节点执行尝试。
func (h *Handlers) HandleRetryNodeRun(writer http.ResponseWriter, request *http.Request) {
	var input protocol.RetryWorkflowNodeRunRequest
	if !h.api.BindJSONAllowEmpty(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	item, err := h.workflows.RetryNodeRun(
		request.Context(),
		chi.URLParam(request, "run_id"),
		chi.URLParam(request, "node_run_id"),
		input,
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, item)
}

// HandleListCommands 返回 workflow slash command catalog。
func (h *Handlers) HandleListCommands(writer http.ResponseWriter, request *http.Request) {
	items, err := h.workflows.ListCommands(
		request.Context(),
		authsvc.OwnerUserID(request.Context()),
		request.URL.Query().Get("room_id"),
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, items)
}

// HandleRecommendWorkflows 返回 workflow 推荐、current Goal run preflight 和下一步建议。
func (h *Handlers) HandleRecommendWorkflows(writer http.ResponseWriter, request *http.Request) {
	var input protocol.RecommendWorkflowRequest
	if !h.api.BindJSON(writer, request, &input) {
		return
	}
	input.OwnerUserID = authsvc.OwnerUserID(request.Context())
	items, err := h.workflows.RecommendWorkflows(request.Context(), input)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, items)
}

func (h *Handlers) writeWorkflowError(writer http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, workflowsvc.ErrDefinitionNotFound), errors.Is(err, workflowsvc.ErrRunNotFound):
		h.api.WriteFailure(writer, http.StatusNotFound, "资源不存在")
	case errors.Is(err, workflowsvc.ErrRunConflict):
		h.api.WriteFailure(writer, http.StatusConflict, "Workflow run 已发生变化，请重试")
	case errors.Is(err, workflowsvc.ErrInvalidInput), handlershared.IsClientMessageError(err):
		h.api.WriteFailure(writer, http.StatusBadRequest, err.Error())
	default:
		h.api.WriteFailure(writer, http.StatusInternalServerError, err.Error())
	}
}

func queryInt(value string) int {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0
	}
	return parsed
}
