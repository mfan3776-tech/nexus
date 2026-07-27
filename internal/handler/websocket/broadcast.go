package websocket

import (
	"context"
	"strings"

	automationdomain "github.com/nexus-research-lab/nexus/internal/automation/types"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// BroadcastRoomEvent 广播共享 room 事件。
func (h *Handler) BroadcastRoomEvent(
	ctx context.Context,
	roomID string,
	eventType protocol.EventType,
	data map[string]any,
) {
	if h.roomSubs == nil || strings.TrimSpace(roomID) == "" {
		return
	}
	event := protocol.NewEvent(eventType, data)
	event.RoomID = strings.TrimSpace(roomID)
	h.roomSubs.Broadcast(ctx, event.RoomID, event)
	h.BroadcastDirectoryChanged(ctx, string(eventType), map[string]any{
		"room_id": event.RoomID,
	})
}

// BroadcastRoomResyncRequired 广播 chat resync 通知。
func (h *Handler) BroadcastRoomResyncRequired(
	ctx context.Context,
	roomID string,
	conversationID string,
	reason string,
) {
	if h.roomSubs == nil || strings.TrimSpace(roomID) == "" {
		return
	}
	data := map[string]any{
		"room_id":         strings.TrimSpace(roomID),
		"conversation_id": strings.TrimSpace(conversationID),
		"reason":          strings.TrimSpace(reason),
	}
	event := protocol.NewEvent(protocol.EventTypeRoomResyncRequired, data)
	event.RoomID = data["room_id"].(string)
	h.roomSubs.Broadcast(ctx, event.RoomID, event)
	h.BroadcastDirectoryChanged(ctx, reason, data)
}

// BroadcastDirectoryChanged 广播目录失效事件，前端收到后通过 REST 重新拉取快照。
func (h *Handler) BroadcastDirectoryChanged(ctx context.Context, reason string, data map[string]any) {
	if h.appEventSubs == nil {
		return
	}
	payload := map[string]any{}
	for key, value := range data {
		payload[key] = value
	}
	payload["reason"] = strings.TrimSpace(reason)
	h.appEventSubs.Broadcast(ctx, protocol.NewEvent(protocol.EventTypeDirectoryChanged, payload))
}

// BroadcastScheduledTaskChanged 广播定时任务失效事件，避免前端高频轮询。
func (h *Handler) BroadcastScheduledTaskChanged(ctx context.Context, event automationdomain.ScheduledTaskEvent) {
	if h.appEventSubs == nil {
		return
	}
	message := protocol.NewEvent(protocol.EventTypeScheduledTaskChanged, map[string]any{
		"event_id": event.EventID,
		"job_id":   event.JobID,
		"agent_id": event.AgentID,
		"action":   event.Action,
		"run_id":   event.RunID,
	})
	message.AgentID = strings.TrimSpace(event.AgentID)
	h.appEventSubs.Broadcast(ctx, message)
}

// BroadcastWorkflowChanged 广播 workflow 定义或运行状态变更。
func (h *Handler) BroadcastWorkflowChanged(ctx context.Context, event protocol.WorkflowChangeEvent) {
	if h.appEventSubs == nil {
		return
	}
	message := protocol.NewEvent(protocol.EventTypeWorkflowChanged, map[string]any{
		"action":                         strings.TrimSpace(event.Action),
		"workflow_id":                    strings.TrimSpace(event.WorkflowID),
		"run_id":                         strings.TrimSpace(event.RunID),
		"run_revision":                   event.RunRevision,
		"last_event_sequence":            event.LastEventSequence,
		"trigger":                        strings.TrimSpace(event.Trigger),
		"command_name":                   strings.TrimSpace(event.CommandName),
		"node_run_id":                    strings.TrimSpace(event.NodeRunID),
		"node_key":                       strings.TrimSpace(event.NodeKey),
		"attempt":                        event.Attempt,
		"phase":                          strings.TrimSpace(event.Phase),
		"agent_type":                     strings.TrimSpace(event.AgentType),
		"child_run_id":                   strings.TrimSpace(event.ChildRunID),
		"child_workflow_id":              strings.TrimSpace(event.ChildWorkflowID),
		"child_status":                   string(event.ChildStatus),
		"child_run_reused":               event.ChildRunReused,
		"child_run_reuse_reason":         strings.TrimSpace(event.ChildRunReuseReason),
		"room_id":                        strings.TrimSpace(event.RoomID),
		"conversation_id":                strings.TrimSpace(event.ConversationID),
		"goal_id":                        strings.TrimSpace(event.GoalID),
		"goal_task_id":                   strings.TrimSpace(event.GoalTaskID),
		"status":                         string(event.Status),
		"node_status":                    string(event.NodeStatus),
		"latest_phase":                   strings.TrimSpace(event.LatestPhase),
		"recovery_state":                 strings.TrimSpace(event.RecoveryState),
		"recovery_next_action":           strings.TrimSpace(event.RecoveryNextAction),
		"recovery_can_resume":            event.RecoveryCanResume,
		"recovery_can_retry":             event.RecoveryCanRetry,
		"recovery_can_redispatch_active": event.RecoveryCanRedispatchActive,
		"recovery_can_pause":             event.RecoveryCanPause,
		"recovery_can_cancel":            event.RecoveryCanCancel,
		"active_node_run_ids":            event.ActiveNodeRunIDs,
		"redispatch_active_node_run_ids": event.RedispatchActiveNodeRunIDs,
		"retryable_node_run_ids":         event.RetryableNodeRunIDs,
		"recovery_suggested_actions":     event.RecoverySuggestedActions,
		"workflow_provenance":            event.WorkflowProvenance,
		"node_count":                     event.NodeCount,
		"active_node_count":              event.ActiveNodeCount,
		"completed_node_count":           event.CompletedNodeCount,
		"failed_node_count":              event.FailedNodeCount,
		"retryable_node_count":           event.RetryableNodeCount,
		"redispatch_active_node_count":   event.RedispatchActiveNodeCount,
	})
	message.RoomID = strings.TrimSpace(event.RoomID)
	message.ConversationID = strings.TrimSpace(event.ConversationID)
	h.appEventSubs.Broadcast(ctx, message)
}

// RemoveRoom 从 chat 广播注册表中移除目标 room。
func (h *Handler) RemoveRoom(roomID string) {
	if h.roomSubs == nil {
		return
	}
	h.roomSubs.RemoveRoom(roomID)
}
