// INPUT: Authenticated GET query with run_id, after_sequence, and limit.
// OUTPUT: Stable Workflow event cursor pages or explicit 400/404 failures.
// POS: HTTP transport for the canonical durable Workflow audit cursor.
package workflow

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	authsvc "github.com/nexus-research-lab/nexus/internal/service/auth"
)

// HandleListRunEvents returns one fixed-watermark page of durable run events.
func (h *Handlers) HandleListRunEvents(writer http.ResponseWriter, request *http.Request) {
	afterSequence, err := workflowNonNegativeQueryInt64(request, "after_sequence")
	if err != nil {
		h.api.WriteFailure(writer, http.StatusBadRequest, err.Error())
		return
	}
	limit, err := workflowPositiveQueryInt(request, "limit")
	if err != nil {
		h.api.WriteFailure(writer, http.StatusBadRequest, err.Error())
		return
	}
	page, err := h.workflows.ListRunEvents(
		request.Context(),
		authsvc.OwnerUserID(request.Context()),
		chi.URLParam(request, "run_id"),
		afterSequence,
		limit,
	)
	if err != nil {
		h.writeWorkflowError(writer, err)
		return
	}
	h.api.WriteSuccess(writer, page)
}

func workflowNonNegativeQueryInt64(request *http.Request, name string) (int64, error) {
	raw := strings.TrimSpace(request.URL.Query().Get(name))
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 {
		return 0, errors.New(name + " 参数错误")
	}
	return value, nil
}

func workflowPositiveQueryInt(request *http.Request, name string) (int, error) {
	raw := strings.TrimSpace(request.URL.Query().Get(name))
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return 0, errors.New(name + " 参数错误")
	}
	return value, nil
}
