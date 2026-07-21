/**
 * INPUT: Current Room conversation identity and the ordinary message sender.
 * OUTPUT: Workflow slash-command suggestions, refresh command, and recommendation-preflight sender.
 * POS: Group Composer Workflow orchestration boundary.
 */

"use client";

import { useCallback, useEffect, useState } from "react";

import type { ComposerSlashCommandItem } from "@/features/conversation/shared/composer/composer-model";
import {
  WORKFLOW_MUTATED_EVENT,
  createWorkflowCommandRunWithCurrentGoalApi,
  listWorkflowCommandsApi,
  recommendWorkflowsWithCurrentGoalApi,
  requestWorkflowRunFocus,
} from "@/lib/api/conversation/workflow-api";
import { ApiRequestError } from "@/lib/api/core/http-error";
import { useI18n } from "@/shared/i18n/i18n-context";
import type { AgentConversationSendOptions } from "@/types/agent/agent-conversation";
import {
  parseWorkflowSlashCommand,
  workflowRecommendationAttentionRun,
  workflowRecommendationForSlashCommand,
  workflowRecommendationTask,
  workflowSlashCommandDecisionSnapshot,
} from "./room-workflow-composer-model";

interface UseRoomWorkflowComposerOptions {
  activityKey: number;
  conversationId: string | null;
  onOpenWorkflows?: () => void;
  roomId: string | null;
  sendMessage: (
    content: string,
    options?: AgentConversationSendOptions,
  ) => Promise<void>;
  sessionKey: string | null;
}

export function useRoomWorkflowComposer({
  activityKey,
  conversationId,
  onOpenWorkflows,
  roomId,
  sendMessage,
  sessionKey,
}: UseRoomWorkflowComposerOptions) {
  const { t } = useI18n();
  const [slashCommandItems, setSlashCommandItems] = useState<ComposerSlashCommandItem[]>([]);

  const refresh = useCallback(async () => {
    try {
      const commandList = await listWorkflowCommandsApi({ room_id: roomId });
      setSlashCommandItems(commandList.items
        .filter((item) => item.enabled)
        .map((item) => {
          const description = item.when_to_use?.trim() || item.description?.trim() || item.title;
          const argumentHint = item.argument_hint?.trim();
          return {
            badges: workflowCommandBadges({
              orchestrationLabel: t("room.workflow_command_orchestrated"),
              requiresOrchestration: item.requires_command_orchestration === true,
              source: item.source,
            }),
            commandName: item.command_name,
            description,
            detail: argumentHint,
            source: item.source,
            title: item.title,
          };
        }));
    } catch (error) {
      console.error("Failed to load workflow slash commands:", error);
      setSlashCommandItems([]);
    }
  }, [roomId, t]);

  useEffect(() => {
    void refresh();
  }, [activityKey, refresh]);
  useEffect(() => {
    const handleWorkflowMutated = () => void refresh();
    window.addEventListener(WORKFLOW_MUTATED_EVENT, handleWorkflowMutated);
    return () => window.removeEventListener(WORKFLOW_MUTATED_EVENT, handleWorkflowMutated);
  }, [refresh]);

  const sendMessageOrWorkflow = useCallback(async (
    content: string,
    options?: AgentConversationSendOptions,
  ) => {
    const command = parseWorkflowSlashCommand(content);
    if (!command || (options?.attachments?.length ?? 0) > 0) {
      await sendMessage(content, options);
      return;
    }
    if (command.commandName === "workflows") {
      onOpenWorkflows?.();
      return;
    }
    try {
      const recommendation = await recommendWorkflowsWithCurrentGoalApi({
        capabilities: ["workflow"],
        conversation_id: conversationId,
        limit: 5,
        room_id: roomId,
        session_key: sessionKey,
        task: workflowRecommendationTask(command, content),
      });
      const selectedRecommendation = workflowRecommendationForSlashCommand(
        recommendation,
        command.commandName,
      );
      const attentionRun = workflowRecommendationAttentionRun(selectedRecommendation);
      if (attentionRun) {
        onOpenWorkflows?.();
        requestWorkflowRunFocus({
          conversation_id: conversationId,
          goal_id: attentionRun.goal_id,
          room_id: roomId,
          run_id: attentionRun.run_id,
          source: "slash_command_preflight",
          workflow_id: attentionRun.workflow_id || selectedRecommendation?.workflow_id,
        });
        return;
      }
      await createWorkflowCommandRunWithCurrentGoalApi(command.commandName, {
        conversation_id: conversationId,
        decision: {
          workflow_recommendation: workflowSlashCommandDecisionSnapshot(
            recommendation,
            selectedRecommendation,
          ),
        },
        input: {
          args: command.prompt,
          command_name: command.commandName,
          prompt: command.prompt,
          raw: content.trim(),
          trigger: "slash_command",
        },
        room_id: roomId,
        session_key: sessionKey,
      });
      onOpenWorkflows?.();
    } catch (error) {
      if (error instanceof ApiRequestError && error.status === 404) {
        await sendMessage(content, options);
        return;
      }
      throw error;
    }
  }, [conversationId, onOpenWorkflows, roomId, sendMessage, sessionKey]);

  return {
    refresh,
    sendMessage: sendMessageOrWorkflow,
    slashCommandItems,
  };
}

function workflowCommandBadges({
  orchestrationLabel,
  requiresOrchestration,
  source,
}: {
  orchestrationLabel: string;
  requiresOrchestration: boolean;
  source?: string;
}): string[] {
  const badges: string[] = [];
  if (requiresOrchestration) {
    badges.push(orchestrationLabel);
  }
  const sourceLabel = source?.trim();
  if (sourceLabel) {
    badges.push(sourceLabel);
  }
  return badges;
}
