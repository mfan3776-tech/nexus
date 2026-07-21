/**
 * INPUT: Current Composer text and Workflow slash-command catalog.
 * OUTPUT: A shared Mention-popover model that inserts a selected slash command.
 * POS: Composer controller helper for command discovery; it does not execute commands.
 */

"use client";

import { useCallback, useMemo, useState } from "react";
import type { Dispatch, RefObject, SetStateAction } from "react";

import type { MentionTargetItem } from "@/shared/ui/mention/mention-target-model";

import type { ComposerSlashCommandItem } from "./composer-model";

const SLASH_COMMAND_INPUT_PATTERN = /^\/([A-Za-z0-9_-]*)$/;

interface UseComposerSlashCommandOptions {
  input: string;
  isGoalMode: boolean;
  items: ComposerSlashCommandItem[];
  setInput: Dispatch<SetStateAction<string>>;
  textareaRef: RefObject<HTMLTextAreaElement | null>;
}

export function useComposerSlashCommand({
  input,
  isGoalMode,
  items,
  setInput,
  textareaRef,
}: UseComposerSlashCommandOptions) {
  const [dismissedInput, setDismissedInput] = useState<string | null>(null);
  const match = slashCommandMatch(input, isGoalMode);
  const targetItems = useMemo(
    () => items.map<MentionTargetItem>((item) => ({
      badges: item.badges,
      detail: item.detail ?? null,
      id: item.commandName,
      label: `/${item.commandName}`,
      marker: "/",
      subtitle: item.description || item.title || item.source || null,
    })),
    [items],
  );
  const active = Boolean(
    match
    && targetItems.length > 0
    && dismissedInput !== input,
  );

  const close = useCallback(() => {
    setDismissedInput(input);
  }, [input]);
  const updateForInput = useCallback(() => {
    setDismissedInput(null);
  }, []);
  const isMatch = useCallback(
    (value: string) => slashCommandMatch(value, isGoalMode) !== null,
    [isGoalMode],
  );
  const select = useCallback((item: MentionTargetItem) => {
    setInput(`/${item.id} `);
    setDismissedInput(null);
    requestAnimationFrame(() => textareaRef.current?.focus());
  }, [setInput, textareaRef]);

  return {
    active,
    close,
    filter: match?.filter ?? "",
    isMatch,
    select,
    targetItems,
    updateForInput,
  };
}

function slashCommandMatch(
  value: string,
  isGoalMode: boolean,
): { filter: string } | null {
  if (isGoalMode) {
    return null;
  }
  const match = SLASH_COMMAND_INPUT_PATTERN.exec(value);
  return match ? { filter: (match[1] ?? "").toLowerCase() } : null;
}
