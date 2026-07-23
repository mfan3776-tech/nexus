"use client";

import { memo, useCallback, useEffect, useMemo, useRef } from "react";
import { createPortal } from "react-dom";

import { useResettableState } from "@/hooks/ui/use-resettable-state";
import { cn } from "@/shared/ui/class-name";

import {
  filterMentionTargets,
  getMentionKeyboardAction,
  getMentionPopoverLayout,
  type MentionKeyboardAction,
  type MentionPlacement,
  type MentionTargetItem,
} from "./mention-target-model";

interface MentionTargetPopoverProps {
  anchorRect: DOMRect | null;
  filter: string;
  items: MentionTargetItem[];
  onClose: () => void;
  onSelect: (item: MentionTargetItem) => void;
  placement?: MentionPlacement;
}

export const MentionTargetPopover = memo(function MentionTargetPopover({
  anchorRect,
  filter,
  items,
  onClose,
  onSelect,
  placement = "auto",
}: MentionTargetPopoverProps) {
  const [activeIndex, setActiveIndex] = useResettableState(0, filter);
  const listRef = useRef<HTMLDivElement>(null);
  const filteredItems = useMemo(
    () => filterMentionTargets(items, filter),
    [filter, items],
  );
  const visibleActiveIndex = Math.min(
    activeIndex,
    Math.max(filteredItems.length - 1, 0),
  );
  const activeItem = filteredItems[visibleActiveIndex];

  useEffect(() => {
    if (filteredItems.length === 0) {
      onClose();
    }
  }, [filteredItems.length, onClose]);

  const handleKeyDown = useCallback((event: KeyboardEvent) => {
    const action = getMentionKeyboardAction(event.key);
    if (!action || filteredItems.length === 0) {
      return;
    }
    const commands: Readonly<Record<MentionKeyboardAction, () => void>> = {
      next: () => setActiveIndex((current) => (current + 1) % filteredItems.length),
      previous: () => setActiveIndex((current) =>
        (current - 1 + filteredItems.length) % filteredItems.length),
      select: () => activeItem && onSelect(activeItem),
      close: onClose,
    };
    event.preventDefault();
    event.stopPropagation();
    commands[action]();
  }, [activeItem, filteredItems.length, onClose, onSelect, setActiveIndex]);

  useEffect(() => {
    document.addEventListener("keydown", handleKeyDown, true);
    return () => document.removeEventListener("keydown", handleKeyDown, true);
  }, [handleKeyDown]);

  useEffect(() => {
    const activeElement = listRef.current?.children[visibleActiveIndex] as HTMLElement | undefined;
    activeElement?.scrollIntoView({ block: "nearest" });
  }, [visibleActiveIndex]);

  if (!anchorRect || filteredItems.length === 0) {
    return null;
  }
  const layout = getMentionPopoverLayout(anchorRect, filteredItems, placement);

  return createPortal(
    <div
      className="fixed z-[9999] surface-radius-lg max-h-48 overflow-y-auto"
      style={{
        ...layout,
        background: "var(--surface-popover-background)",
        border: "1px solid var(--surface-popover-border)",
        boxShadow: "var(--surface-popover-shadow)",
      }}
    >
      <div className="py-1" ref={listRef}>
        {filteredItems.map((item, index) => (
          <button
            className={cn(
              "flex w-full items-start gap-2 px-3 py-2 text-left text-sm transition-colors duration-(--motion-duration-fast)",
              index === visibleActiveIndex
                ? "text-(--text-strong)"
                : "text-(--text-default) hover:bg-(--surface-interactive-hover-background) hover:text-(--text-strong)",
            )}
            key={item.id}
            onMouseDown={(event) => {
              event.preventDefault();
              onSelect(item);
            }}
            onMouseEnter={() => setActiveIndex(index)}
            style={index === visibleActiveIndex
              ? { background: "var(--surface-interactive-active-background)" }
              : undefined}
            title={mentionTargetTitle(item)}
            type="button"
          >
            <span
              className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full text-xs font-semibold"
              style={{
                background: "var(--surface-avatar-background)",
                boxShadow: "var(--surface-avatar-shadow)",
                color: "var(--surface-avatar-foreground)",
              }}
            >
              {item.marker}
            </span>
            <span className="min-w-0 flex-1">
              <span className="flex min-w-0 items-center gap-2">
                <span className="min-w-0 flex-1 truncate font-medium">{item.label}</span>
                <MentionTargetBadges badges={item.badges} />
              </span>
              {item.detail ? (
                <code className="mt-0.5 block truncate text-[10.5px] leading-4 text-(--text-soft)">
                  {item.detail}
                </code>
              ) : null}
              {item.subtitle ? (
                <span className="mt-0.5 block truncate text-[11px] leading-4 text-(--text-soft)">
                  {item.subtitle}
                </span>
              ) : null}
            </span>
          </button>
        ))}
      </div>
    </div>,
    document.body,
  );
});

function MentionTargetBadges({ badges }: { badges?: string[] }) {
  const visibleBadges = badges
    ?.map((badge) => badge.trim())
    .filter(Boolean) ?? [];
  if (visibleBadges.length === 0) {
    return null;
  }
  return (
    <span className="flex shrink-0 items-center gap-1">
      {visibleBadges.map((badge, index) => (
        <span
          className="rounded-[5px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-1.5 py-0.5 text-[10px] font-medium leading-none text-(--text-soft)"
          key={`${badge}-${index}`}
        >
          {badge}
        </span>
      ))}
    </span>
  );
}

function mentionTargetTitle(item: MentionTargetItem): string {
  return [
    item.label,
    item.detail,
    item.subtitle,
    ...(item.badges ?? []),
  ].filter(Boolean).join("\n");
}
