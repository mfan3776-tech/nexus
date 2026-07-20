import { Bot, FolderTree, History, Info, Workflow, type LucideIcon } from "lucide-react";

import { CONVERSATION_TOUR_ANCHORS } from "@/features/onboarding/tours/conversation-tour";
import type { I18nContextValue } from "@/shared/i18n/i18n-context";
import type { TranslationKey } from "@/shared/i18n/messages";

export type RoomSurfaceTabKey =
  | "chat"
  | "history"
  | "workspace"
  | "workflows"
  | "about"
  | "subagents";

interface RoomHeaderTab {
  anchor?: string;
  icon: LucideIcon;
  key: RoomSurfaceTabKey;
  label: string;
}

interface RoomHeaderTabDefinition extends Omit<RoomHeaderTab, "label"> {
  labelKey: TranslationKey;
}

const ROOM_HEADER_TAB_DEFINITIONS: readonly RoomHeaderTabDefinition[] = [
  {
    anchor: CONVERSATION_TOUR_ANCHORS.tab_history,
    icon: History,
    key: "history",
    labelKey: "room.history",
  },
  {
    icon: Bot,
    key: "subagents",
    labelKey: "subagents.label",
  },
  {
    anchor: CONVERSATION_TOUR_ANCHORS.tab_workspace,
    icon: FolderTree,
    key: "workspace",
    labelKey: "room.workspace",
  },
  {
    anchor: CONVERSATION_TOUR_ANCHORS.tab_about,
    icon: Info,
    key: "about",
    labelKey: "room.about",
  },
];

const WORKFLOW_HEADER_TAB: RoomHeaderTabDefinition = {
  icon: Workflow,
  key: "workflows",
  labelKey: "room.workflows",
};

export function buildRoomHeaderTabs(
  t: I18nContextValue["t"],
  options: { includeWorkflows?: boolean } = {},
): RoomHeaderTab[] {
  const definitions = options.includeWorkflows
    ? insertWorkflowTab(ROOM_HEADER_TAB_DEFINITIONS)
    : ROOM_HEADER_TAB_DEFINITIONS;
  return definitions.map(({ labelKey, ...tab }) => ({
    ...tab,
    label: t(labelKey),
  }));
}

function insertWorkflowTab(
  definitions: readonly RoomHeaderTabDefinition[],
): readonly RoomHeaderTabDefinition[] {
  const aboutIndex = definitions.findIndex((tab) => tab.key === "about");
  if (aboutIndex < 0) {
    return [...definitions, WORKFLOW_HEADER_TAB];
  }
  return [
    ...definitions.slice(0, aboutIndex),
    WORKFLOW_HEADER_TAB,
    ...definitions.slice(aboutIndex),
  ];
}
