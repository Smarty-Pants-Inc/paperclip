// Browser-free source of the saved query shape: the keys persisted-query-cache.ts
// may save or restore, its redaction/projection constants, and the version that
// must be bumped whenever any of them changes. Keep this module free of browser
// and React imports so scripts/check-persisted-query-shape.mjs can load it.

/** Stored under a saved query record; bump when any saved key or projection changes. */
export const QUERY_CACHE_SHAPE_VERSION = 1;

export const QUERY_CACHE_MAX_AGE = 24 * 60 * 60 * 1000;
export const QUERY_CACHE_MAX_ISSUES = 20;
export const MAX_LINK_PREVIEWS = 100;
export const MAX_RECORD_BYTES = 2 * 1024 * 1024;

/** Saved recent comments per task: the latest ones, enough for the first frame. */
export const SAVED_TASK_CHAT_MAX_COMMENTS = 50;
/** Saved chat bytes per task; a larger task opens through the bootstrap as before. */
export const SAVED_TASK_CHAT_MAX_TASK_BYTES = 192 * 1024;
/** Byte budget for the persisted comments slice within a task's saved chat budget. */
export const SAVED_TASK_CHAT_MAX_COMMENTS_BYTES = 144 * 1024;
/** Saved chat bytes per user across companies, newest tasks first. Keeps room for the rest of the cache. */
export const SAVED_TASK_CHAT_MAX_BYTES = 1024 * 1024;

/** Rows kept from the legacy compact inbox list. */
export const LEGACY_INBOX_DISPLAY_LIMIT = 100;
/** Pages kept from an infinite query payload (first page only). */
export const PERSISTED_INFINITE_PAGE_LIMIT = 1;

export const PERSISTED_EXCLUDED_FIELDS = [
  "planDocument", "legacyPlanDocument", "documentSummaries", "documents", "comments",
  "workProducts", "browsers", "pairingCode", "viewerUrl", "accessToken", "refreshToken",
  "sessionToken", "token", "password", "apiKey", "privateKey", "authorization",
  "access_token", "refresh_token", "id_token", "clientSecret", "client_secret", "api_key",
  "private_key", "credentials", "env",
].map(key => key.toLowerCase());

// A saved task's chat keeps its comments (the owner approved saving recent
// comments on 2026-11-14); every other exclusion still applies.
export const CHAT_EXCLUDED_FIELDS = PERSISTED_EXCLUDED_FIELDS.filter(key => key !== "comments");

export const ADAPTER_CONFIG_DISPLAY_FIELDS = [
  "provider", "model", "agent", "acpxAgent", "effort", "modelReasoningEffort",
  "reasoningEffort", "piRpcThinkingLevel", "thinking", "variant",
];

export const ADAPTER_CONFIG_DISPLAY_BOOLEANS = ["fastMode"];

export type SavedKeyTemplateScope = "task-chat" | "none" | "issue-detail" | "company";
export type SavedKeyToken = string | number;

export type SavedKeyTemplate = {
  id: string;
  scope: SavedKeyTemplateScope;
  tokens: readonly SavedKeyToken[];
};

// Every key persisted-query-cache.ts saves. Tokens: literal strings/numbers
// match exactly; ":company" is a company id; ":user" is the viewer's user id;
// ":ref" is a non-empty task ref; ":string" is any string; ":array" is an
// array; ":any" matches anything. The runtime matcher and the manifest checker
// both read this list, so adding, removing or reshaping a saved key is a shape
// change caught by scripts/check-persisted-query-shape.mjs.
export const SAVED_KEY_TEMPLATES: readonly SavedKeyTemplate[] = [
  { id: "issues.comments.recent", scope: "task-chat", tokens: ["issues", "comments", ":ref", "recent"] },
  { id: "issues.activity.recent", scope: "task-chat", tokens: ["issues", "activity", ":ref", "recent"] },
  { id: "issues.comment-inputs.batch-ids", scope: "task-chat", tokens: ["issues", "comment-inputs", ":ref", "batch-ids"] },
  { id: "issues.comment-inputs.batch", scope: "task-chat", tokens: ["issues", "comment-inputs", ":ref", "batch", ":array"] },
  { id: "issues.runs.recent-window", scope: "task-chat", tokens: ["issues", "runs", ":ref", "recent-window"] },
  { id: "issues.documents.plan", scope: "task-chat", tokens: ["issues", "documents", ":ref", "plan"] },
  { id: "issues.interactions", scope: "task-chat", tokens: ["issues", "interactions", ":ref"] },
  { id: "issues.attachments", scope: "task-chat", tokens: ["issues", "attachments", ":ref"] },
  { id: "issues.live-runs", scope: "task-chat", tokens: ["issues", "live-runs", ":ref"] },
  { id: "issues.active-run", scope: "task-chat", tokens: ["issues", "active-run", ":ref"] },
  { id: "issues.work-products", scope: "task-chat", tokens: ["issues", "work-products", ":ref"] },
  { id: "issues.tree-control-state", scope: "task-chat", tokens: ["issues", "tree-control-state", ":ref"] },

  { id: "auth.session", scope: "none", tokens: ["auth", "session"] },
  { id: "health", scope: "none", tokens: ["health"] },
  { id: "companies.list", scope: "none", tokens: ["companies", "list", ":user"] },
  { id: "access.current-board-access", scope: "none", tokens: ["access", "current-board-access", ":user"] },
  { id: "instance.experimental-settings", scope: "none", tokens: ["instance", "experimental-settings"] },
  { id: "instance.general-settings", scope: "none", tokens: ["instance", "general-settings"] },
  { id: "workspace-preferences.mine", scope: "none", tokens: ["workspace-preferences", ":user"] },
  { id: "sidebar-preferences.company-order", scope: "none", tokens: ["sidebar-preferences", "company-order", ":user"] },
  { id: "plugins.ui-contributions", scope: "none", tokens: ["plugins", "ui-contributions"] },

  { id: "issues.detail", scope: "issue-detail", tokens: ["issues", "detail", ":any"] },
  { id: "issues.detail.core", scope: "issue-detail", tokens: ["issues", "detail", ":any", "core"] },

  { id: "issues.legacy-compact", scope: "company", tokens: ["issues", ":company", "compact", "with-routine-executions", "live-descendant-summary", 500] },
  { id: "issues.legacy-compact.mine", scope: "company", tokens: ["issues", ":company", "mine-by-me", "compact", "with-routine-executions", "live-descendant-summary", 500] },
  { id: "issues.legacy-compact.touched", scope: "company", tokens: ["issues", ":company", "touched-by-me", "compact", "with-routine-executions", "live-descendant-summary", 500] },
  { id: "sidebar-badges", scope: "company", tokens: ["sidebar-badges", ":company"] },
  { id: "sidebar-badges.joins", scope: "company", tokens: ["sidebar-badges", ":company", "joins"] },
  { id: "agents", scope: "company", tokens: ["agents", ":company"] },
  { id: "built-in-agents", scope: "company", tokens: ["built-in-agents", ":company"] },
  { id: "projects.all", scope: "company", tokens: ["projects", ":company"] },
  { id: "projects.list", scope: "company", tokens: ["projects", ":company", ":any"] },
  { id: "agent-chats.list", scope: "company", tokens: ["agent-chats", ":company", ":user"] },
  { id: "agent-chat.detail", scope: "company", tokens: ["agent-chat", ":company", ":user", ":ref"] },
  { id: "primary-agent.mine", scope: "company", tokens: ["primary-agent", ":company", ":user"] },
  { id: "issues.mine-context", scope: "company", tokens: ["issues", ":company", "mine-context", ":user"] },
  { id: "inbox.mine-reveal-sources", scope: "company", tokens: ["inbox", ":company", "mine-reveal-sources", ":user"] },
  { id: "issues.mine-by-me.index", scope: "company", tokens: ["issues", ":company", "mine-by-me", "index", "with-routine-executions", "live-descendant-summary", 100, ":user"] },
  { id: "issues.touched-by-me.index", scope: "company", tokens: ["issues", ":company", "touched-by-me", "index", "with-routine-executions", "live-descendant-summary", 100] },
  { id: "link-preview", scope: "company", tokens: ["link-preview", ":company", ":user", ":string"] },
];

function tokenMatches(token: SavedKeyToken, value: unknown, userId: string | undefined): boolean {
  if (typeof token === "number") return value === token;
  switch (token) {
    case ":company": return typeof value === "string";
    case ":user": return typeof userId === "string" && value === userId;
    case ":ref": return typeof value === "string" && value.length > 0;
    case ":string": return typeof value === "string";
    case ":array": return Array.isArray(value);
    case ":any": return true;
    default: return value === token;
  }
}

export function matchesSavedKeyTemplate(key: readonly unknown[], template: SavedKeyTemplate, userId?: string): boolean {
  return key.length === template.tokens.length
    && template.tokens.every((token, index) => tokenMatches(token, key[index], userId));
}

export function matchSavedKeyTemplate(key: readonly unknown[], userId?: string): SavedKeyTemplate | null {
  for (const template of SAVED_KEY_TEMPLATES) {
    if (matchesSavedKeyTemplate(key, template, userId)) return template;
  }
  return null;
}

// Payload types from the saved-shape map that the TypeScript payload walker
// still needs to cover. Until then this guard hashes the saved key templates
// and projection constants only.
export const PERSISTED_PAYLOAD_ROOTS_PENDING = [
  { keyTemplate: "auth.session", typeName: "AuthSession", source: "packages/shared/src/validators/access.ts" },
  { keyTemplate: "health", typeName: "HealthStatus", source: "ui/src/api/health.ts" },
  { keyTemplate: "companies.list", typeName: "CompanyListResult and Company[]", source: "ui/src/api/companies-query.ts" },
  { keyTemplate: "access.current-board-access", typeName: "BoardAccessCacheValue", source: "ui/src/api/board-access-query.ts" },
  { keyTemplate: "instance.experimental-settings", typeName: "InstanceExperimentalSettings", source: "packages/shared/src/types/instance.ts" },
  { keyTemplate: "instance.general-settings", typeName: "InstanceGeneralSettings", source: "packages/shared/src/types/instance.ts" },
  { keyTemplate: "workspace-preferences.mine", typeName: "WorkspacePreference", source: "packages/shared/src/workspace-preferences.ts" },
  { keyTemplate: "sidebar-preferences.company-order", typeName: "SidebarOrderPreference", source: "packages/shared/src/types/sidebar-preferences.ts" },
  { keyTemplate: "plugins.ui-contributions", typeName: "PluginUiContribution[]", source: "ui/src/api/plugins.ts" },
  { keyTemplate: "link-preview", typeName: "LinkPreviewResult", source: "packages/shared/src/link-preview.ts" },
  { keyTemplate: "sidebar-badges", typeName: "SidebarBadges", source: "packages/shared/src/types/sidebar-badges.ts" },
  { keyTemplate: "sidebar-badges.joins", typeName: "CompanyJoinRequest[]", source: "ui/src/api/sidebarBadges.ts" },
  { keyTemplate: "agents", typeName: "Agent[]", source: "packages/shared/src/types/agent.ts" },
  { keyTemplate: "built-in-agents", typeName: "BuiltInAgentState[]", source: "ui/src/api/builtInAgents.ts" },
  { keyTemplate: "projects.all", typeName: "Project[]", source: "packages/shared/src/types/project.ts" },
  { keyTemplate: "projects.list", typeName: "Project[]", source: "packages/shared/src/types/project.ts" },
  { keyTemplate: "agent-chats.list", typeName: "Issue[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "agent-chat.detail", typeName: "Issue | null", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "primary-agent.mine", typeName: "PrimaryAgentPreference", source: "packages/shared/src/primary-agent.ts" },
  { keyTemplate: "issues.legacy-compact", typeName: "CompactIssue[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.legacy-compact.mine", typeName: "CompactIssue[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.legacy-compact.touched", typeName: "CompactIssue[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.mine-context", typeName: "InboxMineSnapshot", source: "packages/shared/src/types/inbox-mine.ts" },
  { keyTemplate: "inbox.mine-reveal-sources", typeName: "MineRevealSources", source: "ui/src/lib/inbox-mine-reveal-sources.ts" },
  { keyTemplate: "issues.mine-by-me.index", typeName: "CompactIssue[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.touched-by-me.index", typeName: "CompactIssue[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.detail", typeName: "Issue", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.detail.core", typeName: "Issue", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.comments.recent", typeName: "IssueRecentComments", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.activity.recent", typeName: "ActivityEvent[]", source: "packages/shared/src/types/activity.ts" },
  { keyTemplate: "issues.comment-inputs.batch-ids", typeName: "Record<string, IssueCommentInputFacts>", source: "ui/src/api/activity.ts" },
  { keyTemplate: "issues.comment-inputs.batch", typeName: "Record<string, IssueCommentInputFacts>", source: "ui/src/api/activity.ts" },
  { keyTemplate: "issues.runs.recent-window", typeName: "RecentIssueRunWindow", source: "ui/src/lib/issue-chat-history-queries.ts" },
  { keyTemplate: "issues.documents.plan", typeName: "IssueDocument", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.interactions", typeName: "IssueThreadInteraction[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.attachments", typeName: "IssueAttachment[]", source: "packages/shared/src/types/issue.ts" },
  { keyTemplate: "issues.live-runs", typeName: "LiveRunForIssue[]", source: "ui/src/api/heartbeats.ts" },
  { keyTemplate: "issues.active-run", typeName: "ActiveRunForIssue | null", source: "ui/src/api/heartbeats.ts" },
  { keyTemplate: "issues.work-products", typeName: "IssueWorkProduct[]", source: "packages/shared/src/types/work-product.ts" },
  { keyTemplate: "issues.tree-control-state", typeName: "TreeControlState", source: "ui/src/api/issues.ts" },
];
