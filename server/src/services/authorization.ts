import { actsForThePerson, withRunLinkThread, dashboardConversationCondition, dashboardConversationConditionForBoard, dashboardConversationReadable, ownerRuleCoversTask, ownerRuleCoversTaskCondition } from "./responsibility-privacy.js";
import { isCloudSupportSession } from "./cloud-support-session.js";
import {
  readOncePerAuthorizationCheck,
  readOncePerRequest,
  readSeededActorAgent,
  readSeededActorRunPolicy,
  readSeededActorRunRow,
} from "./authorization-read-scope.js";
import {
  readCachedActiveMembership,
  readCachedInstanceAdmin,
  readCachedPermissionGrant,
} from "./membership-read-cache.js";
import { and, eq, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agentIsRestricted, INBOX_READ_PERMISSION, parseInboxReadScope } from "./inbox-read-grant-scope.js";
import { requestFromPersonMessage, type PersonMessageRequestActor } from "./person-message-origin.js";
import { preparedStatement, preparedStatements } from "./prepared-statements.js";
import { agentInteractionDenial, type AgentInteractionDenial, type AgentInteractionOperation } from "./agent-interaction-policy.js";
import { currentPluginInteractionOrigin } from "./plugin-interaction-context.js";
import { withHumanDirectedWork } from "./human-directed-work.js";
import { hasOwnerChatInstructionAuthority } from "./owner-chat-instruction-authority.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import {
  agents,
  approvals,
  issueApprovals,
  authUsers,
  channelAccessMembers,
  channels,
  companyMemberships,
  chatConversations,
  chatDeliveries,
  chatIdentityLinks,
  heartbeatRuns,
  executionWorkspaces,
  instanceUserRoles,
  issueComments,
  issueAccessGrants,
  issues,
  principalPermissionGrants,
  projectAccessMembers,
  projects,
  userCompanyPreferences,
  userInboxAgentPolicies,
} from "@paperclipai/db";
import type {
  AgentApiKeyScope,
  InboxAgentPolicyMode,
  PermissionKey,
  PrincipalType,
  SkillTestAgentKeyScope,
  TaskBridgeAgentKeyScope,
} from "@paperclipai/shared";
import {
  LOW_TRUST_REVIEW_PRESET,
  isAgentStatusInvokable,
  extractAgentMentionIds,
  trustPresetSchema,
  lowTrustBoundarySchema,
  lowTrustReviewPresetPolicySchema,
  type LowTrustBoundary,
  type SourceTrustMetadata,
} from "@paperclipai/shared";
import { isLowTrustQuarantined } from "./source-trust.js";
import {
  LOW_TRUST_ISSUE_ANCESTRY_MAX_DEPTH,
  isIssueWithinLowTrustBoundary,
  isProjectWithinLowTrustBoundary,
  agentPermissionsAreLowTrust,
  resolveCoreTrustPreset,
  type TrustPresetResolution,
} from "./trust-preset-resolver.js";
import { logger } from "../middleware/logger.js";
import { normalizeAgentPermissions } from "../lib/agent-permissions.js";
import { grantsForHumanRole, normalizeHumanRole } from "./company-member-roles.js";
import { isRunPhaseActive, measureRunPhase, type ExecutionPhase } from "./execution-preparation-timing.js";

function measureWorkspaceAuthorization<T>(phase: Extract<ExecutionPhase, `authorization.${string}`>, work: () => T | Promise<T>): T | Promise<T> {
  return isRunPhaseActive("workspace.access.task_authorization") || isRunPhaseActive("workspace.access.authorization")
    ? measureRunPhase(phase, work) : work();
}
import {
  CONNECTION_MANAGEMENT_PERMISSIONS, isConnectionManagementAction,
  type ConnectionManagementAction, type ConnectionManagementResource,
} from "./connection-management-policy.js";

export type AuthorizationActor =
  {
    type: "board" | "agent" | "none";
    userId?: string | null;
    sessionId?: string | null;
    companyIds?: string[];
    memberships?: Array<{ companyId: string; membershipRole?: string | null; status?: string }>;
    onBehalfOfMemberships?: Array<{ companyId: string; membershipRole?: string | null; status?: string }>;
    isInstanceAdmin?: boolean;
    ignoreInstanceAdmin?: boolean;
    /** Fork: who really asks, when an agent reads a person's inbox as that person. It only narrows: a link thread needs both to be its readers. */
    inboxDelegate?: AuthorizationActor;
    /** A destructive request must pass the original privacy checks without owner-primary reach. */
    ignoreOwnerPrimary?: boolean;
    agentId?: string | null;
    companyId?: string | null;
    keyId?: string | null;
    keyScope?: AgentApiKeyScope | null;
    runId?: string | null;
    /**
     * Fork: for a call of an agent, the link thread its run works on, or null when that run works on something else or there is none.
     * A link thread opens to its agent only in a run on that very thread: what a run reads stands in its own record, which every
     * reader of the run's task may open. Left out, the stored run (`runId`) is asked; without a run the thread stays closed.
     */
    linkThreadId?: string | null;
    onBehalfOfUserId?: string | null;
    /** A Paperclip support session in a customer's workspace. */
    supportSession?: boolean;
    /** Pinned, server-derived external authorizer; never an agent-selected principal. */
    authorizingUserId?: string | null;
    source?:
      | "local_implicit"
      | "session"
      | "board_key"
      | "agent_key"
      | "agent_jwt"
      | "mcp_oauth"
      | "cloud_tenant"
      | "cloud_control"
      /** An act over a primary agent link: the local primary agent, for the half's person, with no run. */
      | "primary_agent_link"
      | "none";
  };

export type AuthorizationAction =
  | PermissionKey
  | ConnectionManagementAction
  | "agent_config:read"
  | "agent_config:update"
  | "agent_instructions:update"
  | "skill_config:update"
  | "agent:read"
  | "attention:route"
  | "company:archive"
  | "company:delete"
  | "agent:wake"
  | "company_scope:read"
  | "decision_queue:manage"
  | "decision_queue:read"
  | "decision_triage:manage"
  | "issue:comment"
  | "issue:mutate"
  | "issue:read"
  | "project:read"
  | "project:write_workspace"
  | "runtime:manage"
  | "runtime:confirm_owner_stop"
  | "secrets:read"
  | "secrets:propose";

export type AuthorizationResource =
  | ConnectionManagementResource
  | { type: "company"; companyId: string }
  | { type: "agent"; companyId: string; agentId?: string | null }
  | { type: "project"; companyId: string; projectId?: string | null }
  | {
      type: "issue";
      companyId: string;
      issueId?: string | null;
      projectId?: string | null;
      parentIssueId?: string | null;
      assigneeAgentId?: string | null;
      assigneeUserId?: string | null;
      originKind?: string | null;
      originId?: string | null;
      responsibleUserId?: string | null;
      status?: string | null;
    };

/** Only task creation and reassignment supply this, never a caller's permission scope. */
export type TaskHandoff = "new" | Pick<typeof issues.$inferSelect,
  "companyId" | "responsibleUserId" | "originKind" | "conversationAgentId">;

export type AuthorizationDecision = {
  allowed: boolean;
  action: AuthorizationAction;
  explanation: string;
  inboxPolicyMode?: InboxAgentPolicyMode | "grant_override";
  code?: "RESPONSIBLE_USER_UNAUTHORIZED" | "RESPONSIBLE_USER_UNAVAILABLE" | "agent_interaction_denied";
  interactionDenial?: AgentInteractionDenial;
  reason:
    | "allow_low_trust_boundary"
    | "allow_local_board"
    | "allow_instance_admin"
    | "allow_explicit_grant"
    | "allow_role_default"
    | "allow_primary_peer_management"
    | "allow_user_inbox_policy"
    | "allow_owner_switch"
    | "allow_direct_change"
    | "allow_consented_change"
    | "allow_legacy_agent_creator"
    | "allow_issue_mention_grant"
    | "allow_direct_parent_report"
    | "allow_visible_issue_write"
    | "allow_self"
    | "allow_company_agent"
    | "allow_company_member"
    | "allow_simple_company_member"
    | "allow_manager_chain"
    | "inbox_target_user_unresolved"
    | "inbox_management_disabled"
    | "inbox_agent_not_allowed"
    | "deny_unauthenticated"
    | "deny_company_boundary"
    | "deny_missing_membership"
    | "deny_missing_grant"
    | "deny_missing_consent"
    | "deny_no_grant"
    | "deny_policy_restricted"
    | "deny_agent_interaction"
    | "deny_low_trust_boundary"
    | "deny_low_trust_quarantined"
    | "deny_issue_private"
    | "deny_dashboard_conversation_private"
    | "deny_project_private"
    | "deny_primary_agent_owner"
    | "deny_primary_agent_choice"
    | "deny_primary_agent_assignment"
    | "deny_scope"
    | "deny_unsupported_action";
  grant?: {
    principalType: PrincipalType;
    principalId: string;
    permissionKey: PermissionKey;
    scope: Record<string, unknown> | null;
  };
};

type PrincipalGrantDecision = AuthorizationDecision & {
  grant?: NonNullable<AuthorizationDecision["grant"]>;
};

function companyIdForResource(resource: AuthorizationResource) {
  return resource.companyId;
}

function plainAuthorizationActionPhrase(action: AuthorizationAction): string {
  switch (action) {
    case "tasks:assign": return "assign this task";
    case "issue:mutate": return "change this task";
    case "issue:comment": return "comment on this task";
    case "issue:read": return "view this task";
    case "agent:wake": return "wake this agent";
    case "agent_config:read": return "view this agent's settings";
    case "agent_config:update": return "change this agent's settings";
    case "agent_instructions:update": return "change this agent's instructions";
    case "skill_config:update": return "change skills";
    case "secrets:read": return "read secrets";
    case "secrets:propose": return "propose secrets";
    case "project:read": return "view this project";
    case "project:write_workspace": return "change this project's workspace";
    default: return "do this";
  }
}

const lowerFirst = (text: string) => `${text.charAt(0).toLowerCase()}${text.slice(1)}`;

type AuthorizationDenialReason = Exclude<AuthorizationDecision["reason"], `allow_${string}`>;

const PLAIN_DELEGATED_USER_DENIALS: Record<AuthorizationDenialReason, (subject: string, action: string) => string> = {
  deny_missing_membership: (subject) => `${subject} is no longer an active member of this company.`,
  deny_company_boundary: (subject) => `${subject} cannot act in this company.`,
  deny_unauthenticated: (subject) => `Paperclip could not confirm who ${lowerFirst(subject)} is.`,
  deny_missing_grant: (subject, action) => `${subject} does not have permission to ${action}.`,
  deny_no_grant: (subject, action) => `${subject} does not have permission to ${action}.`,
  deny_scope: (subject, action) => `${subject} does not have permission to ${action}.`,
  deny_unsupported_action: (subject, action) => `${subject} does not have permission to ${action}.`,
  deny_missing_consent: (subject) => `${subject} can propose this change, but it needs approval before it is applied.`,
  deny_policy_restricted: (subject, action) => `This company's access policy does not let ${lowerFirst(subject)} ${action}.`,
  deny_low_trust_boundary: (subject, action) => `This company's limits for this agent do not let ${lowerFirst(subject)} ${action}.`,
  deny_low_trust_quarantined: (subject) => `${subject} cannot see this quarantined low-trust task until a human promotes it.`,
  deny_agent_interaction: (_subject, action) => `Agents are not allowed to ${action} in this company; a person who manages permissions can change this.`,
  deny_issue_private: (subject) => `${subject} cannot see this private task.`,
  deny_dashboard_conversation_private: (subject) => `${subject} cannot see this personal dashboard conversation.`,
  deny_project_private: (subject) => `${subject} cannot see this private project.`,
  deny_primary_agent_owner: (subject, action) => `${subject} cannot ${action}: the target is another person's main agent.`,
  deny_primary_agent_choice: (subject) => `${subject} cannot choose this primary agent: a person picks only an agent they created, and only while they have none; after that only an instance admin sets one.`,
  deny_primary_agent_assignment: (subject) => `${subject} cannot set another person's primary agent: only an instance admin can.`,
  inbox_target_user_unresolved: () => "Paperclip could not tell whose inbox this is.",
  inbox_management_disabled: () => "This person has turned off agent management of their inbox.",
  inbox_agent_not_allowed: () => "This agent is not on the list of agents this person allows to manage their inbox.",
};

export function plainDelegatedUserDenial(subject: string, decision: Pick<AuthorizationDecision, "reason">, action: AuthorizationAction): string {
  const phrase = plainAuthorizationActionPhrase(action);
  const explain = decision.reason.startsWith("allow_") ? null : PLAIN_DELEGATED_USER_DENIALS[decision.reason as AuthorizationDenialReason];
  return explain ? explain(subject, phrase) : `${subject} does not have permission to ${phrase}.`;
}

function permissionForAction(action: AuthorizationAction): PermissionKey | null {
  if (isConnectionManagementAction(action)) return CONNECTION_MANAGEMENT_PERMISSIONS[action];
  if (action === "project:write_workspace") return "tasks:assign";
  if (action === "agent_config:read" || action === "agent_config:update" || action === "agent_instructions:update" || action === "skill_config:update") {
    return null;
  }
  if (
    action === "attention:route" ||
    action === "company:archive" ||
    action === "company:delete" ||
    action === "agent:read" ||
    action === "agent:wake" ||
    action === "company_scope:read" ||
    action === "decision_queue:manage" ||
    action === "decision_queue:read" ||
    action === "decision_triage:manage" ||
    action === "issue:read" ||
    action === "project:read" ||
    action === "runtime:manage" ||
    action === "runtime:confirm_owner_stop" ||
    action === "secrets:read" ||
    action === "secrets:propose"
  ) {
    return null;
  }
  if (action === "issue:comment" || action === "issue:mutate") return null;
  return action;
}

function canCreateAgentsLegacy(agent: { role: string; permissions: unknown }) {
  // An explicit canCreateAgents value is the saved access policy, including
  // for CEOs: the board can turn hiring off on any agent's permissions page,
  // and the CEO title must not override that denial. The CEO role only fills
  // in hiring authority for rows that never saved an explicit value. Raw rows
  // may predate permission normalization; apply the same defaults the agent
  // service applies on read so enforcement matches what the API reports.
  return normalizeAgentPermissions(agent.permissions, { role: agent.role }).canCreateAgents;
}

function scopeValueList(value: unknown): string[] {
  if (typeof value === "string" && value.trim()) return [value.trim()];
  if (!Array.isArray(value)) return [];
  return value
    .filter((entry): entry is string => typeof entry === "string" && entry.trim().length > 0)
    .map((entry) => entry.trim());
}

function prefixedScopeValues(grantScope: Record<string, unknown>, prefix: string) {
  return scopeValueList(grantScope.allow)
    .filter((rule) => rule.startsWith(prefix))
    .map((rule) => rule.slice(prefix.length))
    .filter((value) => value.length > 0);
}

function scopeValuesForKeys(grantScope: Record<string, unknown>, keys: string[]) {
  return keys.flatMap((key) => scopeValueList(grantScope[key]));
}

function scopeIncludesId(ids: string[], id: string | null | undefined) {
  return Boolean(id && ids.includes(id));
}

function isSimpleAssignableAgentStatus(status: string | null | undefined) {
  return status !== "pending_approval" && status !== "terminated";
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function objectIsEmpty(value: Record<string, unknown>) {
  return Object.keys(value).length === 0;
}

function readPolicyObject(container: unknown, key: string): Record<string, unknown> | null {
  if (!isPlainRecord(container)) return null;
  const value = container[key];
  return isPlainRecord(value) ? value : null;
}

function readString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function readBoolean(value: unknown): boolean | null {
  return typeof value === "boolean" ? value : null;
}

type AssignmentPolicyEffect =
  | { kind: "none" }
  | { kind: "restricted"; explanation: string }
  | { kind: "blocked"; explanation: string }
  | { kind: "unknown"; explanation: string };

type AgentHierarchyRow = { id: string; reportsTo: string | null };
type LowTrustBoundaryWithCompany = LowTrustBoundary & { companyId: string };
type AgentAuthorizationRow = {
  id: string;
  companyId: string;
  role: string;
  status: string;
  reportsTo: string | null;
  permissions: Record<string, unknown> | null | undefined;
};
type ProjectAuthorizationRow = {
  id: string;
  companyId: string;
  executionWorkspacePolicy: unknown;
};
type IssueAuthorizationRow = {
  id: string;
  companyId: string;
  projectId?: string | null;
  parentId: string | null;
  assigneeAgentId: string | null;
  assigneeUserId: string | null;
  createdByAgentId?: string | null;
  conversationAgentId: string | null;
  conversationUserId: string | null;
  checkoutRunId: string | null;
  executionRunId?: string | null;
  status: string;
  executionPolicy: unknown;
  sourceTrust?: SourceTrustMetadata | null;
  originKind: string | null;
  originId: string | null;
};

export function evaluateAuthorizationPolicyForAssignment(
  policy: Record<string, unknown> | null | undefined,
  label: string,
): AssignmentPolicyEffect {
  if (!policy || objectIsEmpty(policy)) return { kind: "none" };

  const agentVisibility = readPolicyObject(policy, "agentVisibility");
  const assignmentPolicy = readPolicyObject(policy, "assignmentPolicy");
  const protectedAgent = readPolicyObject(policy, "protectedAgent");
  // Core containment policy is understood independently of assignment policy.
  // Recognizing it must not hide malformed values or unknown extension rules.
  const trustSections = [
    ["trustPreset", trustPresetSchema],
    ["trustBoundary", lowTrustBoundarySchema],
    ["reviewPreset", lowTrustReviewPresetPolicySchema],
  ] as const;
  const hasTrustPolicy = trustSections.some(([key]) => policy[key] !== undefined);
  const hasInvalidTrustPolicy = trustSections.some(([key, schema]) =>
    policy[key] !== undefined && !schema.safeParse(policy[key]).success,
  );
  const knownTopLevelKeys = new Set([
    "agentVisibility",
    "assignmentPolicy",
    "protectedAgent",
    "managedBy",
    ...trustSections.map(([key]) => key),
  ]);
  const hasUnknownTopLevelKey = Object.keys(policy).some((key) => !knownTopLevelKeys.has(key));
  const hasKnownPolicySection = Boolean(agentVisibility || assignmentPolicy || protectedAgent || hasTrustPolicy);
  if (hasUnknownTopLevelKey || hasInvalidTrustPolicy || !hasKnownPolicySection) {
    return {
      kind: "unknown",
      explanation: `${label} has authorization policy data that core cannot evaluate for task assignment.`,
    };
  }

  const visibilityMode = readString(agentVisibility?.mode);
  if (visibilityMode && visibilityMode !== "discoverable" && visibilityMode !== "private") {
    return {
      kind: "unknown",
      explanation: `${label} has an unsupported agent visibility policy mode.`,
    };
  }

  const assignmentMode = readString(assignmentPolicy?.mode);
  if (assignmentMode && assignmentMode !== "company_default" && assignmentMode !== "protected") {
    return {
      kind: "unknown",
      explanation: `${label} has an unsupported assignment policy mode.`,
    };
  }

  // `requiresApproval` and `protectedAgentRequiresApproval` are legacy aliases.
  // They never had an approval workflow behind them, so preserve their hard-block
  // behavior without continuing to promise an approval step that does not exist.
  const blockAssignment =
    readBoolean(protectedAgent?.blockAssignment) === true ||
    readBoolean(protectedAgent?.requiresApproval) === true ||
    readBoolean(assignmentPolicy?.protectedAgentRequiresApproval) === true;
  if (blockAssignment) {
    return {
      kind: "blocked",
      explanation:
        `${label} assignment is blocked by protected-agent policy. ` +
        "A company administrator can remove the assignment block, then retry.",
    };
  }

  if (
    visibilityMode === "private" ||
    readBoolean(agentVisibility?.hiddenFromDefaultDirectory) === true
  ) {
    return {
      kind: "restricted",
      explanation: `${label} is private and cannot use simple company-wide task assignment.`,
    };
  }

  if (assignmentMode === "protected") {
    return {
      kind: "restricted",
      explanation: `${label} is protected and requires an explicit assignment grant.`,
    };
  }

  return { kind: "none" };
}

function agentIsInSubtree(
  agentsById: Map<string, AgentHierarchyRow>,
  rootAgentId: string,
  targetAgentId: string,
) {
  if (rootAgentId === targetAgentId) return true;

  let cursor: string | null = targetAgentId;
  for (let depth = 0; cursor && depth < 50; depth += 1) {
    const current = agentsById.get(cursor);
    if (!current) return false;
    if (current.reportsTo === rootAgentId) return true;
    cursor = current.reportsTo;
  }
  return false;
}

async function loadCompanyAgentHierarchy(db: Db | DbTransaction, companyId: string) {
  const rows = await db
    .select({ id: agents.id, reportsTo: agents.reportsTo })
    .from(agents)
    .where(eq(agents.companyId, companyId));
  return new Map(rows.map((agent) => [agent.id, agent]));
}

async function isAgentInSubtree(
  db: Db | DbTransaction,
  companyId: string,
  rootAgentId: string,
  targetAgentId: string,
) {
  return agentIsInSubtree(
    await loadCompanyAgentHierarchy(db, companyId),
    rootAgentId,
    targetAgentId,
  );
}

async function scopeAllows(
  db: Db | DbTransaction,
  companyId: string,
  grantScope: Record<string, unknown> | null,
  requestedScope: Record<string, unknown> | null | undefined,
  options: { requireStructuredScope?: boolean } = {},
) {
  if (!grantScope || Object.keys(grantScope).length === 0) return !options.requireStructuredScope;
  if (!requestedScope) return false;

  const targetAssigneeAgentId =
    typeof requestedScope.assigneeAgentId === "string"
      ? requestedScope.assigneeAgentId
      : typeof requestedScope.targetAgentId === "string"
        ? requestedScope.targetAgentId
        : null;
  const requestedProjectId = typeof requestedScope.projectId === "string" ? requestedScope.projectId : null;
  const requestedUserId = typeof requestedScope.userId === "string" ? requestedScope.userId : null;
  let constrained = false;

  for (const key of ["connection", "profile", "gateway", "provider", "purpose", "operation"] as const) {
    const idKey = ["connection", "profile", "gateway"].includes(key) ? `${key}Id` : key;
    const values = scopeValuesForKeys(grantScope, [idKey, `${idKey}s`]);
    if (values.length === 0) {
      if (Object.hasOwn(grantScope, idKey) || Object.hasOwn(grantScope, `${idKey}s`)) return false;
      continue;
    }
    constrained = true;
    const requested = requestedScope[idKey];
    if (!scopeIncludesId(values, typeof requested === "string" ? requested : null)) return false;
  }

  const projectIds = [
    ...scopeValueList(grantScope.projectId),
    ...scopeValueList(grantScope.projectIds),
    ...prefixedScopeValues(grantScope, "project:"),
  ];
  if (projectIds.length > 0) {
    constrained = true;
    if (!scopeIncludesId(projectIds, requestedProjectId)) return false;
  }

  const targetAgentIds = [
    ...scopeValuesForKeys(grantScope, [
      "agentId",
      "agentIds",
      "assigneeAgentId",
      "assigneeAgentIds",
      "targetAgentId",
      "targetAgentIds",
    ]),
    ...prefixedScopeValues(grantScope, "agent:"),
  ];
  if (targetAgentIds.length > 0) {
    constrained = true;
    if (!scopeIncludesId(targetAgentIds, targetAssigneeAgentId)) return false;
  }

  const targetUserIds = scopeValuesForKeys(grantScope, ["userId", "userIds"]);
  if (targetUserIds.length > 0) {
    constrained = true;
    if (!scopeIncludesId(targetUserIds, requestedUserId)) return false;
  }

  const subtreeRootAgentIds = [
    ...scopeValuesForKeys(grantScope, [
      "managerAgentId",
      "managerAgentIds",
      "managedSubtreeAgentId",
      "managedSubtreeAgentIds",
      "subtreeAgentId",
      "subtreeAgentIds",
      "subtreeRootAgentId",
      "subtreeRootAgentIds",
    ]),
    ...prefixedScopeValues(grantScope, "subtree:"),
  ];
  if (subtreeRootAgentIds.length > 0) {
    constrained = true;
    if (!targetAssigneeAgentId) return false;
    const agentsById = await loadCompanyAgentHierarchy(db, companyId);
    let matchesSubtree = false;
    for (const rootAgentId of subtreeRootAgentIds) {
      if (agentIsInSubtree(agentsById, rootAgentId, targetAssigneeAgentId)) {
        matchesSubtree = true;
        break;
      }
    }
    if (!matchesSubtree) return false;
  }

  // Unknown metadata keys do not constrain the grant. Recognized constraints
  // return false above when they fail to match the requested assignment scope.
  return !constrained ? true : constrained;
}

function allow(input: Omit<AuthorizationDecision, "allowed">): AuthorizationDecision {
  return { ...input, allowed: true };
}

function deny(input: Omit<AuthorizationDecision, "allowed">): AuthorizationDecision {
  return { ...input, allowed: false };
}

type ResponsibleUserSnapshot = {
  userId: string;
  companyId: string;
  userExists: boolean;
  activeMembership: { companyId: string; membershipRole?: string | null; status?: string } | null;
};

type ResponsibleUserActorWithMemo = AuthorizationActor & {
  __responsibleUserSnapshotMemo?: Map<string, Promise<ResponsibleUserSnapshot>>;
};

const responsibleUserSnapshotCache = new Map<
  string,
  { expiresAt: number; promise: Promise<ResponsibleUserSnapshot> }
>();

export type IssuePrivacyRow = {
  id: string;
  companyId: string;
  visibility: string;
  privacyRootIssueId: string | null;
  responsibleUserId: string | null;
  createdByUserId: string | null;
  assigneeUserId: string | null;
  assigneeAgentId: string | null;
  projectId?: string | null;
};

export type ProjectPrivacyRow = {
  id: string;
  companyId: string;
  visibility: string;
};

export function issuePrivacyMode(): "off" | "shadow" | "enforce" {
  const mode = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE?.trim().toLowerCase();
  if (mode === "off" || mode === "shadow") return mode;
  return "enforce";
}

function issuePrivacyPrincipal(actor: AuthorizationActor) {
  if (actor.type === "board" && actor.userId) return { type: "user" as const, id: actor.userId };
  if (actor.type === "agent" && actor.agentId) return { type: "agent" as const, id: actor.agentId };
  return null;
}

type PrivacyPrincipalIdValue = ReturnType<typeof sql.placeholder> | string | SQL;
type PrivacyPrincipalSpec = { type: "user" | "agent"; id: PrivacyPrincipalIdValue };
type SingleActorPrivacyShape = "none" | "user" | "agent:0" | "agent:1" | "agent:2";

function privacyUuidExpr(value: PrivacyPrincipalIdValue): SQL {
  return typeof value === "string" ? sql`${value}` : sql`${value}::uuid`;
}

function privacyTextExpr(value: PrivacyPrincipalIdValue): SQL {
  return typeof value === "string" ? sql`${value}` : sql`${value}::text`;
}

function singleActorPrivacyBinding(actor: AuthorizationActor): {
  shape: SingleActorPrivacyShape;
  params: Record<string, string>;
} {
  const principal = issuePrivacyPrincipal(actor);
  if (!principal) {
    return { shape: "none", params: {} };
  }
  if (principal.type === "user") {
    return { shape: "user", params: { principalId: principal.id } };
  }
  const userIds = [
    ...new Set([actor.onBehalfOfUserId, actor.authorizingUserId].filter((id): id is string => !!id)),
  ];
  if (userIds.length === 0) {
    return { shape: "agent:0", params: { principalId: principal.id } };
  }
  if (userIds.length === 1) {
    return { shape: "agent:1", params: { principalId: principal.id, userId0: userIds[0]! } };
  }
  return {
    shape: "agent:2",
    params: { principalId: principal.id, userId0: userIds[0]!, userId1: userIds[1]! },
  };
}

function projectPrivacyPrincipalConditionForPrincipal(principal: PrivacyPrincipalSpec | null): SQL<boolean> {
  return sql<boolean>`(${projects.visibility} = 'open' or ${principal ? sql`exists (
    select 1 from ${projectAccessMembers} m where m.company_id = "projects"."company_id"
      and m.project_id = "projects"."id" and m.subject_type = ${principal.type}
      and m.subject_id = ${privacyTextExpr(principal.id)})` : sql`false`})`;
}

function projectPrivacyPrincipalCondition(actor: AuthorizationActor): SQL<boolean> {
  return projectPrivacyPrincipalConditionForPrincipal(issuePrivacyPrincipal(actor));
}

function projectPrivacyConditionForShape(shape: SingleActorPrivacyShape): SQL<boolean> {
  if (shape === "none") return projectPrivacyPrincipalConditionForPrincipal(null);
  if (shape === "user") {
    return projectPrivacyPrincipalConditionForPrincipal({ type: "user", id: sql.placeholder("principalId") });
  }
  let condition = projectPrivacyPrincipalConditionForPrincipal({ type: "agent", id: sql.placeholder("principalId") });
  const userCount = shape === "agent:2" ? 2 : shape === "agent:1" ? 1 : 0;
  for (let index = 0; index < userCount; index += 1) {
    const userPlaceholder = sql.placeholder(`userId${index}`);
    condition = sql<boolean>`(${condition}
      and ${projectPrivacyPrincipalConditionForPrincipal({ type: "user", id: userPlaceholder })}
      and exists (select 1 from ${companyMemberships} m where m.company_id = "projects"."company_id"
        and m.principal_type = 'user' and m.principal_id = ${privacyTextExpr(userPlaceholder)} and m.status = 'active'))`;
  }
  return condition;
}

function projectPrivacyCondition(actor: AuthorizationActor): SQL<boolean> {
  const own = projectPrivacyPrincipalCondition(actor);
  const userIds = actor.type === "agent"
    ? [...new Set([actor.onBehalfOfUserId, actor.authorizingUserId].filter((id): id is string => !!id))] : [];
  return userIds.reduce((condition, userId) => sql<boolean>`(${condition}
    and ${projectPrivacyPrincipalCondition({ type: "board", userId, ignoreInstanceAdmin: true })}
    and exists (select 1 from ${companyMemberships} m where m.company_id = ${projects.companyId}
      and m.principal_type = 'user' and m.principal_id = ${userId} and m.status = 'active'))`, own);
}
export async function canActorReadProjectPrivacy(db: Db | DbTransaction, actor: AuthorizationActor, project: ProjectPrivacyRow) {
  const owner = await ownerPrimaryAccess(db, actor, project.companyId);
  if (!owner && supportsPreparedStatements(db)) {
    const { shape, params } = singleActorPrivacyBinding(actor);
    return authorizationCanReadProjectPrivacyStatement(db, shape)
      .execute({ ...params, projectId: project.id, companyId: project.companyId })
      .then(rows => rows.length > 0);
  }
  return db.select({ id: projects.id }).from(projects)
    .where(and(eq(projects.id, project.id), eq(projects.companyId, project.companyId), owner ? undefined : projectPrivacyCondition(actor)))
    .limit(1).then(rows => rows.length > 0);
}

function implicitIssueOwnerCondition(
  columns: {
    responsibleUserId: SQL;
    createdByUserId: SQL;
    assigneeUserId: SQL;
    assigneeAgentId: SQL;
  },
  principal: PrivacyPrincipalSpec | null,
): SQL<boolean> {
  if (!principal) return sql<boolean>`false`;
  const match = principal.type === "agent"
    ? sql`${columns.assigneeAgentId} = ${privacyUuidExpr(principal.id)}`
    : sql`(${columns.responsibleUserId} = ${privacyTextExpr(principal.id)} or ${columns.createdByUserId} = ${privacyTextExpr(principal.id)} or ${columns.assigneeUserId} = ${privacyTextExpr(principal.id)})`;
  return sql<boolean>`coalesce(${match}, false)`;
}

function issuePrivacyPrincipalConditionForPrincipal(
  principal: PrivacyPrincipalSpec | null,
  options: { joinedProject?: boolean } = {},
): SQL<boolean> {
  const implicit = implicitIssueOwnerCondition({
    responsibleUserId: sql`n.responsible_user_id`,
    createdByUserId: sql`n.created_by_user_id`,
    assigneeUserId: sql`n.assignee_user_id`,
    assigneeAgentId: sql`n.assignee_agent_id`,
  }, principal);
  const grant = principal ? sql`exists (
    select 1 from ${issueAccessGrants} g where g.issue_id = n.id
      and g.subject_type = ${principal.type} and g.subject_id = ${privacyTextExpr(principal.id)}
      and g.revoked_at is null
  )` : sql`false`;
  const projectMember = principal ? sql`exists (
    select 1 from ${projectAccessMembers} m
    join ${projects} p on p.id = m.project_id and p.company_id = m.company_id
    where p.id = n.project_id and p.company_id = n.company_id and p.visibility = 'private'
      and m.subject_type = ${principal.type} and m.subject_id = ${privacyTextExpr(principal.id)}
  )` : sql`false`;
  const issueChannelMember = principal ? sql`exists (
    select 1 from ${channels} ch
    where ch.id = ${issues.channelId} and ch.company_id = ${issues.companyId} and ch.visibility = 'private'
      and (
        ${principal.type === "agent" ? sql`ch.created_by_agent_id = ${privacyUuidExpr(principal.id)}` : sql`ch.created_by_user_id = ${privacyTextExpr(principal.id)}`}
        or exists (
          select 1 from ${channelAccessMembers} cm
          where cm.channel_id = ch.id and cm.subject_type = ${principal.type} and cm.subject_id = ${privacyTextExpr(principal.id)}
        )
      )
  )` : sql`false`;
  const channelPrivacyGate = sql<boolean>`(${issues.channelId} is null or not exists (
    select 1 from ${channels} ch
    where ch.id = ${issues.channelId} and ch.company_id = ${issues.companyId} and ch.visibility = 'private'
  ) or ${issueChannelMember})`;
  const directImplicit = implicitIssueOwnerCondition({
    responsibleUserId: sql`${issues.responsibleUserId}`,
    createdByUserId: sql`${issues.createdByUserId}`,
    assigneeUserId: sql`${issues.assigneeUserId}`,
    assigneeAgentId: sql`${issues.assigneeAgentId}`,
  }, principal);
  const notPrivateProject = options.joinedProject
    ? sql<boolean>`(${issues.projectId} is null or ${projects.id} is null or ${projects.companyId} <> ${issues.companyId} or ${projects.visibility} <> 'private')`
    : sql<boolean>`(${issues.projectId} is null or not exists (
      select 1 from ${projects} pp
      where pp.id = ${issues.projectId} and pp.company_id = ${issues.companyId} and pp.visibility = 'private'
    ))`;
  const openUnrestricted = sql<boolean>`coalesce(${issues.visibility} = 'open'
    and ${issues.privacyParentIssueId} is null
    and ${notPrivateProject}, false)`;
  // A grant or shared project cannot open another person's link thread.
  return sql<boolean>`coalesce(${channelPrivacyGate} and (${ownerRuleCoversTaskCondition} or ${directImplicit}) and (${openUnrestricted} or ${directImplicit} or exists (
    with recursive privacy_ancestors as (
      select p.id, p.company_id, p.privacy_parent_issue_id, p.visibility, p.project_id,
        p.responsible_user_id, p.created_by_user_id, p.assignee_user_id, p.assignee_agent_id
      from issues p where p.id = "issues"."id" and p.company_id = "issues"."company_id"
      union
      (select p.id, p.company_id, p.privacy_parent_issue_id, p.visibility, p.project_id,
        p.responsible_user_id, p.created_by_user_id, p.assignee_user_id, p.assignee_agent_id
      from privacy_ancestors c
      cross join lateral (
        select p.id, p.company_id, p.privacy_parent_issue_id, p.visibility, p.project_id,
          p.responsible_user_id, p.created_by_user_id, p.assignee_user_id, p.assignee_agent_id
        from issues p where p.id = c.privacy_parent_issue_id and p.company_id = c.company_id
        limit 1
      ) p
      where c.privacy_parent_issue_id is not null
        and (p.visibility = 'private' or exists (select 1 from projects pp where pp.id = p.project_id and pp.company_id = p.company_id and pp.visibility = 'private'))
      limit 1)
    )
    select 1 from privacy_ancestors n
    where ${implicit} or ${grant} or ${projectMember}
      or (n.id = "issues"."id" and ${issueChannelMember}
        and not exists (select 1 from projects pp where pp.id = n.project_id and pp.company_id = n.company_id and pp.visibility = 'private')
        and not exists (
          select 1 from privacy_ancestors restricted
          left join projects private_project on private_project.id = restricted.project_id
            and private_project.company_id = restricted.company_id
          where restricted.id <> n.id and (restricted.visibility = 'private' or private_project.visibility = 'private')
        ))
      or not exists (
        select 1 from privacy_ancestors restricted
        left join projects private_project on private_project.id = restricted.project_id
          and private_project.company_id = restricted.company_id
        where restricted.visibility = 'private' or private_project.visibility = 'private'
      )
  )), false)`;
}

function issuePrivacyPrincipalCondition(actor: AuthorizationActor): SQL<boolean> {
  return issuePrivacyPrincipalConditionForPrincipal(issuePrivacyPrincipal(actor));
}

function issuePrivacyConditionForShape(
  shape: SingleActorPrivacyShape,
  options: { joinedProject?: boolean } = {},
): SQL<boolean> {
  if (shape === "none") return issuePrivacyPrincipalConditionForPrincipal(null, options);
  if (shape === "user") {
    return issuePrivacyPrincipalConditionForPrincipal({ type: "user", id: sql.placeholder("principalId") }, options);
  }
  let condition = issuePrivacyPrincipalConditionForPrincipal({ type: "agent", id: sql.placeholder("principalId") }, options);
  const userCount = shape === "agent:2" ? 2 : shape === "agent:1" ? 1 : 0;
  for (let index = 0; index < userCount; index += 1) {
    const userPlaceholder = sql.placeholder(`userId${index}`);
    condition = sql<boolean>`(${condition}
      and ${issuePrivacyPrincipalConditionForPrincipal({ type: "user", id: userPlaceholder }, options)}
      and exists (select 1 from ${companyMemberships} m where m.company_id = "issues"."company_id"
        and m.principal_type = 'user' and m.principal_id = ${privacyTextExpr(userPlaceholder)} and m.status = 'active'))`;
  }
  return condition;
}

function issuePrivacyCondition(actor: AuthorizationActor): SQL<boolean> {
  const own = issuePrivacyPrincipalCondition(actor);
  const userIds = actor.type === "agent"
    ? [...new Set([actor.onBehalfOfUserId, actor.authorizingUserId].filter((id): id is string => !!id))] : [];
  return userIds.reduce((condition, userId) => sql<boolean>`(${condition}
    and ${issuePrivacyPrincipalCondition({ type: "board", userId, ignoreInstanceAdmin: true })}
    and exists (select 1 from ${companyMemberships} m where m.company_id = ${issues.companyId}
      and m.principal_type = 'user' and m.principal_id = ${userId} and m.status = 'active'))`, own);
}
/** Fork: what an owner's primary agent reads: every task but another person's link thread; for that one, the ordinary rule. */
function beyondOwnerRule(actor: AuthorizationActor): SQL<boolean> {
  return sql<boolean>`(${ownerRuleCoversTaskCondition} or (${dashboardConversationCondition(actor)} and ${issuePrivacyCondition(actor)}))`;
}
export async function canActorReadIssuePrivacy(db: Db | DbTransaction, actor: AuthorizationActor, issue: IssuePrivacyRow) {
  const owner = await ownerPrimaryAccess(db, actor, issue.companyId);
  if (!owner && supportsPreparedStatements(db)) {
    const { shape, params } = singleActorPrivacyBinding(actor);
    return authorizationCanReadIssuePrivacyStatement(db, shape)
      .execute({ ...params, issueId: issue.id, companyId: issue.companyId })
      .then(rows => rows.length > 0);
  }
  return db.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId),
      owner ? beyondOwnerRule(await withRunLinkThread(db, actor)) : issuePrivacyCondition(actor)))
    .limit(1).then(rows => rows.length > 0);
}

type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type AuthorizationDb = Db | DbTransaction;

function supportsPreparedStatements(db: AuthorizationDb): boolean {
  return typeof (db as { transaction?: unknown }).transaction === "function" && "_" in db;
}

const authorizationInstanceAdminStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({ id: instanceUserRoles.id })
    .from(instanceUserRoles)
    .where(and(eq(instanceUserRoles.userId, sql.placeholder("userId")), eq(instanceUserRoles.role, "instance_admin")))
    .limit(1)
    .prepare("authorization_instance_admin"),
);

const authorizationActiveMembershipStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select()
    .from(companyMemberships)
    .where(
      and(
        eq(companyMemberships.companyId, sql.placeholder("companyId")),
        eq(companyMemberships.principalType, sql.placeholder("principalType")),
        eq(companyMemberships.principalId, sql.placeholder("principalId")),
        eq(companyMemberships.status, "active"),
      ),
    )
    .prepare("authorization_active_membership"),
);

const authorizationAuthUserStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({ id: authUsers.id })
    .from(authUsers)
    .where(eq(authUsers.id, sql.placeholder("userId")))
    .prepare("authorization_auth_user"),
);

const authorizationPrincipalGrantStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select()
    .from(principalPermissionGrants)
    .where(
      and(
        eq(principalPermissionGrants.companyId, sql.placeholder("companyId")),
        eq(principalPermissionGrants.principalType, sql.placeholder("principalType")),
        eq(principalPermissionGrants.principalId, sql.placeholder("principalId")),
        eq(principalPermissionGrants.permissionKey, sql.placeholder("permissionKey")),
      ),
    )
    .prepare("authorization_principal_grant"),
);

const agentFields = {
  id: agents.id,
  companyId: agents.companyId,
  role: agents.role,
  status: agents.status,
  reportsTo: agents.reportsTo,
  permissions: agents.permissions,
};

// A boolean lookup needs neither the owners' names nor one result per binding.
// Correlate to the agent row being authorized, never to the person running it.
const ownerPrimaryRows = sql`
  from ${userCompanyPreferences} p
  join ${companyMemberships} m on m.company_id = p.company_id and m.principal_type = 'user'
    and m.principal_id = p.user_id and m.status = 'active'
  where p.company_id = ${agents}.company_id and p.primary_agent_id = ${agents}.id
    and (m.membership_role = 'owner' or exists (
      select 1 from ${instanceUserRoles} r where r.user_id = p.user_id and r.role = 'instance_admin'
    ))`;
const ownerPrimary = sql<boolean>`exists (select 1 ${ownerPrimaryRows})`;
// A short-lived cache discriminator, not a durable version. Reassigning the same
// agent changes the preference row version even if both edits share a timestamp.
const ownerPrimaryGeneration = sql<string | null>`(
  select string_agg(p.id::text || ':' || p.xmin::text || ':' || m.xmin::text, ',' order by p.id)
  ${ownerPrimaryRows}
)`;

const authorizationLoadAgentStatement = preparedStatement((db: AuthorizationDb) =>
  db.select(agentFields).from(agents).where(eq(agents.id, sql.placeholder("agentId")))
    .prepare("authorization_load_agent"),
);

const authorizationLoadReadActorStatement = preparedStatement((db: AuthorizationDb) =>
  db.select({ ...agentFields, ownerPrimary }).from(agents).where(eq(agents.id, sql.placeholder("agentId")))
    .prepare("authorization_load_read_actor"),
);

const authorizationLoadProjectStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({
      id: projects.id,
      companyId: projects.companyId,
      executionWorkspacePolicy: projects.executionWorkspacePolicy,
    })
    .from(projects)
    .where(eq(projects.id, sql.placeholder("projectId")))
    .prepare("authorization_load_project"),
);

const authorizationLoadIssueStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({
      id: issues.id,
      companyId: issues.companyId,
      projectId: issues.projectId,
      parentId: issues.parentId,
      assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId,
      createdByAgentId: issues.createdByAgentId,
      conversationAgentId: issues.conversationAgentId,
      conversationUserId: issues.conversationUserId,
      checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
      status: issues.status,
      executionPolicy: issues.executionPolicy,
      sourceTrust: issues.sourceTrust,
      originKind: issues.originKind,
      originId: issues.originId,
    })
    .from(issues)
    .where(eq(issues.id, sql.placeholder("issueId")))
    .prepare("authorization_load_issue"),
);

const authorizationLoadRunPolicyStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('executionPolicy', ${heartbeatRuns.contextSnapshot}->'executionPolicy')`,
    })
    .from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, sql.placeholder("runId")))
    .prepare("authorization_load_run_policy"),
);

const authorizationLoadRunIssueIdStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({
      issueId: heartbeatRuns.issueId,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId', 'taskId', ${heartbeatRuns.contextSnapshot}->'taskId')`,
    })
    .from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, sql.placeholder("runId")))
    .prepare("authorization_load_run_issue_id"),
);

const authorizationCanReadProjectPrivacyStatement = preparedStatements(
  (db: AuthorizationDb, shape: SingleActorPrivacyShape) =>
    db
      .select({ id: projects.id })
      .from(projects)
      .where(
        and(
          eq(projects.id, sql.placeholder("projectId")),
          eq(projects.companyId, sql.placeholder("companyId")),
          projectPrivacyConditionForShape(shape),
        ),
      )
      .limit(1)
      .prepare(`authorization_can_read_project_privacy_${shape.replace(":", "_")}`),
);

const authorizationCanReadIssuePrivacyStatement = preparedStatements(
  (db: AuthorizationDb, shape: SingleActorPrivacyShape) =>
    db
      .select({ id: issues.id })
      .from(issues)
      .where(
        and(
          eq(issues.id, sql.placeholder("issueId")),
          eq(issues.companyId, sql.placeholder("companyId")),
          issuePrivacyConditionForShape(shape),
        ),
      )
      .limit(1)
      .prepare(`authorization_can_read_issue_privacy_${shape.replace(":", "_")}`),
);

const authorizationLoadDashboardIssueStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({
      originKind: issues.originKind,
      originId: issues.originId,
      responsibleUserId: issues.responsibleUserId,
      assigneeAgentId: issues.assigneeAgentId,
    })
    .from(issues)
    .where(and(eq(issues.id, sql.placeholder("issueId")), eq(issues.companyId, sql.placeholder("companyId"))))
    .prepare("authorization_load_dashboard_issue"),
);

const authorizationReadProjectPrivacyStatement = preparedStatements(
  (db: AuthorizationDb, shape: SingleActorPrivacyShape) =>
    db
      .select({
        id: projects.id,
        companyId: projects.companyId,
        visibility: projects.visibility,
        readable: sql<boolean>`(${projectPrivacyConditionForShape(shape)})`.mapWith((value) => value === true || value === "t"),
      })
      .from(projects)
      .where(and(eq(projects.id, sql.placeholder("projectId")), eq(projects.companyId, sql.placeholder("companyId"))))
      .prepare(`authorization_read_project_privacy_${shape.replace(":", "_")}`),
);

const authorizationReadIssuePrivacyStatement = preparedStatements(
  (db: AuthorizationDb, shape: SingleActorPrivacyShape) =>
    db
      .select({
        id: issues.id,
        companyId: issues.companyId,
        originKind: issues.originKind,
        originId: issues.originId,
        visibility: issues.visibility,
        privacyRootIssueId: issues.privacyRootIssueId,
        responsibleUserId: issues.responsibleUserId,
        createdByUserId: issues.createdByUserId,
        assigneeUserId: issues.assigneeUserId,
        assigneeAgentId: issues.assigneeAgentId,
        projectId: issues.projectId,
        readable: sql<boolean>`(${issuePrivacyConditionForShape(shape)})`.mapWith((value) => value === true || value === "t"),
      })
      .from(issues)
      .where(and(eq(issues.id, sql.placeholder("issueId")), eq(issues.companyId, sql.placeholder("companyId"))))
      .prepare(`authorization_read_issue_privacy_${shape.replace(":", "_")}`),
);

const authorizationDecideBypassIssuesStatement = preparedStatement((db: AuthorizationDb) =>
  db
    .select({
      id: issues.id, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
      assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, createdByAgentId: issues.createdByAgentId,
      conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
      checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
      status: issues.status, executionPolicy: issues.executionPolicy, sourceTrust: issues.sourceTrust, originKind: issues.originKind, originId: issues.originId,
      visibility: issues.visibility, privacyRootIssueId: issues.privacyRootIssueId,
      responsibleUserId: issues.responsibleUserId, createdByUserId: issues.createdByUserId,
    })
    .from(issues)
    .where(sql`${issues.id} = ANY(${sql.placeholder("ids")}::uuid[])`)
    .prepare("authorization_decide_bypass_issues"),
);

const authorizationDecideSingleActorIssuesStatement = preparedStatements(
  (db: AuthorizationDb, shape: SingleActorPrivacyShape) =>
    db
      .select({
        id: issues.id, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
        assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, createdByAgentId: issues.createdByAgentId,
        conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
        checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
        status: issues.status, executionPolicy: issues.executionPolicy, sourceTrust: issues.sourceTrust, originKind: issues.originKind, originId: issues.originId,
        visibility: issues.visibility, privacyRootIssueId: issues.privacyRootIssueId,
        responsibleUserId: issues.responsibleUserId, createdByUserId: issues.createdByUserId,
        readable: issuePrivacyConditionForShape(shape, { joinedProject: true }),
        projectCompanyId: projects.companyId,
        projectExecutionWorkspacePolicy: projects.executionWorkspacePolicy,
        projectVisibility: projects.visibility,
        projectReadable: sql<boolean | null>`case when ${projects.id} is null then null else (${projectPrivacyConditionForShape(shape)}) end`,
      })
      .from(issues)
      .leftJoin(projects, eq(projects.id, issues.projectId))
      .where(sql`${issues.id} = ANY(${sql.placeholder("ids")}::uuid[])`)
      .prepare(`authorization_decide_single_actor_issues_${shape.replace(":", "_")}`),
);

const authorizationDecideSingleAgentIssuesStatement = preparedStatements(
  (db: AuthorizationDb, shape: "agent:0" | "agent:1" | "agent:2") =>
    db
      .select({
        id: issues.id, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
        assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, createdByAgentId: issues.createdByAgentId,
        conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
        checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
        status: issues.status, executionPolicy: issues.executionPolicy, sourceTrust: issues.sourceTrust, originKind: issues.originKind, originId: issues.originId,
        visibility: issues.visibility, privacyRootIssueId: issues.privacyRootIssueId,
        responsibleUserId: issues.responsibleUserId, createdByUserId: issues.createdByUserId,
        readable: issuePrivacyConditionForShape(shape, { joinedProject: true }),
        projectCompanyId: projects.companyId,
        projectExecutionWorkspacePolicy: projects.executionWorkspacePolicy,
        projectVisibility: projects.visibility,
        projectReadable: sql<boolean | null>`case when ${projects.id} is null then null else (${projectPrivacyConditionForShape(shape)}) end`,
        actorAgentId: agents.id,
        actorAgentCompanyId: agents.companyId,
        actorAgentRole: agents.role,
        actorAgentStatus: agents.status,
        actorAgentReportsTo: agents.reportsTo,
        actorAgentPermissions: agents.permissions,
        actorOwnerPrimary: ownerPrimary,
        actorRunId: heartbeatRuns.id,
        actorRunCompanyId: heartbeatRuns.companyId,
        actorRunAgentId: heartbeatRuns.agentId,
        // Fork: the caller's run is the same for every task. Read its saved context (it can hold megabytes) in a subquery
        // without a reference to the task, so that PostgreSQL unpacks it once, not again for each task.
        actorRunContextSnapshot: sql<Record<string, unknown> | null>`(select jsonb_build_object('executionPolicy', actor_run.context_snapshot->'executionPolicy')
          from ${heartbeatRuns} actor_run where actor_run.id = ${sql.placeholder("actorRunId")}::uuid)`,
      })
      .from(issues)
      .leftJoin(projects, eq(projects.id, issues.projectId))
      .leftJoin(agents, sql`${agents.id} = ${sql.placeholder("principalId")}::uuid`)
      .leftJoin(heartbeatRuns, sql`${heartbeatRuns.id} = ${sql.placeholder("actorRunId")}::uuid`)
      .where(sql`${issues.id} = ANY(${sql.placeholder("ids")}::uuid[])`)
      .prepare(`authorization_decide_single_agent_issues_${shape.replace(":", "_")}`),
);

const authorizationDecideSingleActorProjectsStatement = preparedStatements(
  (db: AuthorizationDb, shape: SingleActorPrivacyShape) =>
    db
      .select({
        id: projects.id, companyId: projects.companyId,
        executionWorkspacePolicy: projects.executionWorkspacePolicy, visibility: projects.visibility,
        readable: projectPrivacyConditionForShape(shape),
      })
      .from(projects)
      .where(sql`${projects.id} = ANY(${sql.placeholder("ids")}::uuid[])`)
      .prepare(`authorization_decide_single_actor_projects_${shape.replace(":", "_")}`),
);

export const authorizationPreparedStatements = {
  loadAgent: authorizationLoadAgentStatement,
  loadRunPolicy: authorizationLoadRunPolicyStatement,
  loadIssue: authorizationLoadIssueStatement,
  activeMembership: authorizationActiveMembershipStatement,
  decideBypassIssues: authorizationDecideBypassIssuesStatement,
  decideSingleActorIssues: authorizationDecideSingleActorIssuesStatement,
  decideSingleActorProjects: authorizationDecideSingleActorProjectsStatement,
  canReadIssuePrivacy: authorizationCanReadIssuePrivacyStatement,
  canReadProjectPrivacy: authorizationCanReadProjectPrivacyStatement,
  readIssuePrivacy: authorizationReadIssuePrivacyStatement,
  readProjectPrivacy: authorizationReadProjectPrivacyStatement,
};

/** Filter every externally reachable task query with the same privacy predicate. */
export async function readInstanceAdmin(db: Db | DbTransaction, userId: string): Promise<boolean> {
  return readCachedInstanceAdmin(db, userId, () =>
    (supportsPreparedStatements(db)
      ? authorizationInstanceAdminStatement(db).execute({ userId })
      : db
        .select({ id: instanceUserRoles.id })
        .from(instanceUserRoles)
        .where(and(eq(instanceUserRoles.userId, userId), eq(instanceUserRoles.role, "instance_admin")))
        .limit(1)
    ).then((rows) => rows.length > 0));
}

const activePreferenceHolder = and(eq(companyMemberships.companyId, userCompanyPreferences.companyId),
  eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userCompanyPreferences.userId),
  eq(companyMemberships.status, "active"));

/**
 * Whether a person's own switch lets this agent read their Inbox in this request, decided at the read: the switch is on
 * in this company, the agent is the person's current primary agent here (the person's membership active), the agent is
 * not restricted, the person's inbox agent policy does not refuse it (`disabled`, or an `allowlist` that leaves the
 * agent out), and the request comes from a live run of the agent that the person's own message in their own chat with
 * it started, with nothing else joined (origin A: the same test as the answers, person-message-origin.ts). Outside such
 * a run the switch gives nothing, and the read is decided as without it.
 */
export async function ownerSwitchAllowsInboxRead(
  db: Db | DbTransaction,
  companyId: string,
  userId: string,
  agentId: string,
  agentPermissions: unknown,
  actor: PersonMessageRequestActor,
): Promise<boolean> {
  if (agentIsRestricted(companyId, agentPermissions)) return false;
  // An agent key with no run, or a run of another agent or company, is never origin A: nothing is read for it.
  if (actor.type !== "agent" || actor.agentId !== agentId || actor.companyId !== companyId || !actor.runId?.trim()) return false;
  const [preference] = await db.select({ enabled: userCompanyPreferences.primaryAgentAnswersEnabled })
    .from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId),
      eq(userCompanyPreferences.primaryAgentId, agentId)));
  if (!preference?.enabled) return false;
  if (!(await primaryAgentOwners(db, companyId, agentId)).some((owner) => owner.userId === userId)) return false;
  const [policy] = await db.select({ mode: userInboxAgentPolicies.mode, allowedAgentIds: userInboxAgentPolicies.allowedAgentIds })
    .from(userInboxAgentPolicies)
    .where(and(eq(userInboxAgentPolicies.companyId, companyId), eq(userInboxAgentPolicies.userId, userId)));
  if (policy?.mode === "disabled") return false;
  if (policy?.mode === "allowlist" && !policy.allowedAgentIds.includes(agentId)) return false;
  // The switch's read takes a message of the person's that waited behind a running turn as theirs, as the answers do.
  return requestFromPersonMessage(db as Db, { companyId, agentId, personUserId: userId, actor, promotedChatMessage: true });
}

/**
 * Whether this actor may use a primary agent link half as its sender: an agent on a live run in the half's
 * company, with a standard credential, not narrowed to anyone but the link's person, that is now the current
 * primary agent of the link's person as an active member. Never `decidePrimaryAgentControl`: a worker acting for
 * the person, another person's primary agent and an agent with no person are all refused here. The messaging
 * layer adds the run's own responsible person and its post-lock checks on top.
 */
export async function currentPrimaryAgentLinkSender(
  db: Db | DbTransaction,
  actor: AuthorizationActor,
  companyId: string,
  link: { companyId: string; userId: string },
): Promise<boolean> {
  if (actor.type !== "agent" || !actor.agentId || !actor.runId || actor.companyId !== companyId) return false;
  if (link.companyId !== companyId) return false;
  if (actor.keyScope && actor.keyScope.kind !== "standard") return false;
  if (actor.authorizingUserId && actor.authorizingUserId !== link.userId) return false;
  const owners = await primaryAgentOwners(db, companyId, actor.agentId);
  return owners.some((owner) => owner.userId === link.userId);
}

/** Resolve the agent's current primary binding, never the person who happened to start its run.
 * Management and redacted session reads additionally require the primary agent of an owner or admin. */
export async function agentPeerAccess(db: Db | DbTransaction, actor: AuthorizationActor, companyId: string,
  operation: "contact" | "session_read" | "manage") {
  if (actor.type !== "agent" || !actor.agentId || actor.companyId !== companyId) return false;
  if (operation === "contact") return (await primaryAgentOwners(db, companyId, actor.agentId)).length > 0;
  const [row] = await db.select({ ownerPrimary }).from(agents)
    .where(and(eq(agents.companyId, companyId), eq(agents.id, actor.agentId)));
  return row?.ownerPrimary === true;
}

/** Whether an agent's request that assigns this agent is a handover: it is the main agent of someone other
 * than the person the actor acts for. An agent that takes work itself hands nothing over. */
export async function isMainAgentHandover(db: Db | DbTransaction, actor: AuthorizationActor, companyId: string, agentId: string) {
  if (actor.type !== "agent" || actor.agentId === agentId) return false;
  const owners = await db.select({ userId: userCompanyPreferences.userId }).from(userCompanyPreferences)
    .innerJoin(companyMemberships, activePreferenceHolder)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId)));
  return owners.length > 0 && !owners.some((owner) => owner.userId === actor.onBehalfOfUserId?.trim());
}

const readActorKey = (agentId: string) => `read-actor:${agentId}`;

function ownerPrimaryCandidate(actor: AuthorizationActor, companyId: string) {
  return actor.type === "agent" && actor.agentId && actor.companyId === companyId && !actor.authorizingUserId
    && !actor.ignoreOwnerPrimary && (!actor.keyScope || actor.keyScope.kind === "standard") ? actor.agentId : null;
}

async function readOwnerPrimaryGeneration(db: AuthorizationDb, actor: AuthorizationActor, companyId: string) {
  const agentId = ownerPrimaryCandidate(actor, companyId);
  if (!agentId) return null;
  return readOncePerRequest(`owner-primary:${companyId}:${agentId}`, async () => {
    const [row] = await db.select({ ownerPrimaryGeneration }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    return row?.ownerPrimaryGeneration ?? null;
  });
}

/** Company-scoped authority of an owner's actual primary agent. Never infer it from a run's
 * responsible person, and never extend it to a narrower tool scope or external authorizer. */
export async function ownerPrimaryAccess(db: Db | DbTransaction, actor: AuthorizationActor, companyId: string) {
  return (await readOwnerPrimaryGeneration(db, actor, companyId)) !== null;
}

export async function canManagePrimaryPeer(db: Db | DbTransaction, actor: AuthorizationActor,
  target: { id: string; companyId: string }) {
  if (actor.agentId === target.id || !await ownerPrimaryAccess(db, actor, target.companyId)) return false;
  return (await primaryAgentOwners(db, target.companyId, target.id)).length > 0;
}

/** Only actors known to pass without a lookup. Agent access depends on a primary binding. */
export function primaryAgentRuleAlwaysAllows(actor: AuthorizationActor): boolean {
  if (actor.type === "none") return true;
  if (actor.type === "agent") return !actor.onBehalfOfUserId?.trim();
  if (actor.type !== "board") return false;
  if (actor.source === "local_implicit") return true;
  return !actor.ignoreInstanceAdmin && actor.source !== "mcp_oauth" && actor.isInstanceAdmin === true;
}

/** "Maya Chen's" for one owner with a display name (never an email address), else "another person's". */
function primaryAgentOwnerPossessive(owners: Array<{ name: string | null }>) {
  const name = owners.length === 1 ? owners[0]!.name?.trim() : null;
  return name && !name.includes("@") ? `${name}'s` : "another person's";
}

const PRIMARY_AGENT_CONTROL_ACTIONS = new Set<AuthorizationAction>([
  "agent_config:update", "agent_instructions:update", "skill_config:update", "agent:wake",
]);

/** The agent an action changes, wakes or assigns work to, when the primary-agent rule covers that action. */
function primaryAgentControlTarget(action: AuthorizationAction, resource: AuthorizationResource): string | null {
  if (resource.type === "agent" && resource.agentId && PRIMARY_AGENT_CONTROL_ACTIONS.has(action)) return resource.agentId;
  if (action === "tasks:assign" && resource.type === "issue" && resource.assigneeAgentId) return resource.assigneeAgentId;
  return null;
}

const issueNotQuarantinedCondition = sql<boolean>`not coalesce(
  ${issues.sourceTrust}->>'preset' = ${LOW_TRUST_REVIEW_PRESET}
  and ${issues.sourceTrust}->>'disposition' = 'quarantined',
  false
)`;

function isActorLowTrustFromCoreResolution(resolution: TrustPresetResolution): boolean {
  return (
    resolution.kind === "low_trust_review" ||
    resolution.sourcePresets.agent === LOW_TRUST_REVIEW_PRESET ||
    resolution.sourcePresets.run === LOW_TRUST_REVIEW_PRESET
  );
}

async function resolveQuarantineSqlFilterForActor(
  db: Db | DbTransaction,
  actor: AuthorizationActor,
): Promise<{ hideQuarantined: boolean; allowedTaskScopedIssueId: string | null }> {
  if (actor.type !== "agent" || !actor.agentId) {
    return { hideQuarantined: false, allowedTaskScopedIssueId: null };
  }
  const agentId = actor.agentId;
  const runId = actor.runId ?? null;
  return readOncePerRequest(`quarantine_higher_trust:${agentId}:${runId ?? ""}`, async () => {
    const [agent] = await (supportsPreparedStatements(db)
      ? authorizationLoadAgentStatement(db).execute({ agentId })
      : db
          .select({
            id: agents.id,
            companyId: agents.companyId,
            role: agents.role,
            status: agents.status,
            reportsTo: agents.reportsTo,
            permissions: agents.permissions,
          })
          .from(agents)
          .where(eq(agents.id, agentId)));
    if (!agent) return { hideQuarantined: true, allowedTaskScopedIssueId: null };
    const companyId = actor.companyId ?? agent.companyId;
    let run: { companyId: string; executionPolicy: unknown } | null = null;
    let boundRunIssueId: string | null = null;
    if (runId) {
      const [runRow] = await (supportsPreparedStatements(db)
        ? authorizationLoadRunIssueIdStatement(db).execute({ runId })
        : db
            .select({
              issueId: heartbeatRuns.issueId,
              companyId: heartbeatRuns.companyId,
              agentId: heartbeatRuns.agentId,
              contextSnapshot: heartbeatRuns.contextSnapshot,
            })
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, runId)));
      if (runRow && runRow.companyId === companyId && runRow.agentId === agent.id) {
        const snapshot = runRow.contextSnapshot as Record<string, unknown> | null;
        boundRunIssueId =
          runRow.issueId ??
          (typeof snapshot?.issueId === "string" ? snapshot.issueId : null) ??
          (typeof snapshot?.taskId === "string" ? snapshot.taskId : null);
      }
      const [runPolicyRow] = await (supportsPreparedStatements(db)
        ? authorizationLoadRunPolicyStatement(db).execute({ runId })
        : db
            .select({
              id: heartbeatRuns.id,
              companyId: heartbeatRuns.companyId,
              agentId: heartbeatRuns.agentId,
              contextSnapshot: heartbeatRuns.contextSnapshot,
            })
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, runId)));
      if (runPolicyRow && runPolicyRow.companyId === companyId && runPolicyRow.agentId === agent.id) {
        const snapshot = runPolicyRow.contextSnapshot as Record<string, unknown> | null;
        run = { companyId: runPolicyRow.companyId, executionPolicy: snapshot?.executionPolicy ?? null };
      }
    }
    const resolution = resolveCoreTrustPreset({
      companyId,
      agent,
      run,
    });
    if (isActorLowTrustFromCoreResolution(resolution)) {
      return { hideQuarantined: false, allowedTaskScopedIssueId: null };
    }
    if (boundRunIssueId) {
      const [boundIssue] = await (supportsPreparedStatements(db)
        ? authorizationLoadIssueStatement(db).execute({ issueId: boundRunIssueId })
        : db
            .select({
              id: issues.id,
              companyId: issues.companyId,
              assigneeAgentId: issues.assigneeAgentId,
              executionPolicy: issues.executionPolicy,
            })
            .from(issues)
            .where(eq(issues.id, boundRunIssueId)));
      if (
        boundIssue &&
        boundIssue.companyId === companyId &&
        boundIssue.assigneeAgentId === agent.id &&
        resolveCoreTrustPreset({
          companyId,
          issue: { companyId: boundIssue.companyId, executionPolicy: boundIssue.executionPolicy },
        }).kind === "low_trust_review"
      ) {
        return { hideQuarantined: true, allowedTaskScopedIssueId: boundIssue.id };
      }
    }
    return { hideQuarantined: true, allowedTaskScopedIssueId: null };
  });
}

export type BoardIssueReadShape =
  | "board:bypass"
  | "board:bypass:support"
  | "board:user"
  | "board:user:support";

export async function resolveBoardIssueReadShape(
  db: Db | DbTransaction,
  actor: AuthorizationActor,
): Promise<BoardIssueReadShape | null> {
  // Delegated reads need the full predicate, including the private link thread check.
  if (actor.type !== "board" || !actor.userId || actor.authorizingUserId || actor.inboxDelegate || actsForThePerson(actor)) return null;
  const support = isCloudSupportSession(actor);
  if (
    issuePrivacyMode() !== "enforce"
    || actor.source === "local_implicit"
    || actor.isInstanceAdmin
    || (!actor.ignoreInstanceAdmin && actor.source !== "cloud_tenant"
      && await readOncePerRequest(`admin:${actor.userId}`, () => readInstanceAdmin(db, actor.userId!)))
  ) {
    return support ? "board:bypass:support" : "board:bypass";
  }
  return support ? "board:user:support" : "board:user";
}

export function boardIssueReadConditionForShape(
  shape: BoardIssueReadShape,
  userIdPlaceholder: ReturnType<typeof sql.placeholder> = sql.placeholder("userId"),
): SQL<boolean> {
  const support = shape.endsWith(":support");
  const personal = dashboardConversationConditionForBoard(userIdPlaceholder, support);
  if (shape === "board:bypass" || shape === "board:bypass:support") {
    return personal;
  }
  return sql<boolean>`(${personal} and ${issuePrivacyPrincipalConditionForPrincipal({ type: "user", id: userIdPlaceholder })})`;
}

async function primaryAgentOwnersWithStatuses(db: Db | DbTransaction, companyId: string, agentId: string, statuses: string[]) {
  const rows = await db.select({
    userId: userCompanyPreferences.userId,
    name: authUsers.name,
    status: companyMemberships.status,
  })
    .from(userCompanyPreferences)
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, userCompanyPreferences.companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userCompanyPreferences.userId),
      inArray(companyMemberships.status, statuses)))
    .leftJoin(authUsers, eq(authUsers.id, userCompanyPreferences.userId))
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId)));
  // Only an active member's name may appear in a refusal; inactive owners keep their id for protection.
  return rows.map(({ userId, name, status }) => ({ userId, name: status === "active" ? name : null }));
}

/** The active company members whose primary agent this is (`user_company_preferences.primary_agent_id`). */
export async function primaryAgentOwners(db: Db | DbTransaction, companyId: string, agentId: string) {
  return primaryAgentOwnersWithStatuses(db, companyId, agentId, ["active"]);
}

/** The members whose membership is active, suspended or pending and whose primary agent this is. A suspended or pending owner still owns their main agent for protection; an archived owner does not. */
export async function primaryAgentProtectionOwners(db: Db | DbTransaction, companyId: string, agentId: string) {
  return primaryAgentOwnersWithStatuses(db, companyId, agentId, ["active", "suspended", "pending"]);
}

export async function issueReadSqlCondition(db: Db | DbTransaction, actor: AuthorizationActor): Promise<SQL<boolean>> {
  return (await issueListReadAccess(db, actor)).readCondition;
}

/** Check a candidate member in the current query. Never borrow the viewer's
 * instance-admin or local session privileges for a different recipient. */
export function memberIssueReadSqlCondition(userId: SQL): SQL<boolean> {
  const personal = dashboardConversationCondition({ type: "board", userId });
  if (issuePrivacyMode() !== "enforce") return personal;
  return sql<boolean>`(${personal} and ${issuePrivacyPrincipalConditionForPrincipal({ type: "user", id: userId })})`;
}

/** Recheck the booking principals against the closing issue, including grants
 * revoked since the booking. The outer query binds both issues and agents. */
export function monitorRecipientCanRead(userIds: SQL): SQL<boolean> {
  const own = issuePrivacyPrincipalConditionForPrincipal({ type: "agent", id: sql`agents.id` });
  const person = issuePrivacyPrincipalConditionForPrincipal({ type: "user", id: sql`reader.id` });
  return sql<boolean>`( (${ownerPrimary} and ${ownerRuleCoversTaskCondition}) or (
    ${dashboardConversationCondition({ type: "agent", agentId: sql`agents.id` })} and ${own}
    and not exists (select 1 from jsonb_array_elements_text(${userIds}) reader(id)
      where not (${person} and ${dashboardConversationCondition({ type: "board", userId: sql`reader.id` })}
        and exists (select 1 from company_memberships m where m.company_id = issues.company_id
          and m.principal_type = 'user' and m.principal_id = reader.id and m.status = 'active')))
  ))`;
}

/** The predicate and the key used to share its results must come from the same read. */
export async function issueListReadAccess(db: AuthorizationDb, reader: AuthorizationActor) {
  const actor = await withRunLinkThread(db, reader);
  const generation = actor.companyId ? await readOwnerPrimaryGeneration(db, actor, actor.companyId) : null;
  const access = generation !== null
    ? sql<boolean>`(${issues.companyId} = ${actor.companyId} and ${beyondOwnerRule(actor)})`
    : await ordinaryIssueReadCondition(db, actor);
  // The primary-agent rule grants task visibility, not access to quarantined output.
  const { hideQuarantined, allowedTaskScopedIssueId } = await resolveQuarantineSqlFilterForActor(db, actor);
  const quarantineFilter = hideQuarantined
    ? allowedTaskScopedIssueId
      ? sql<boolean>`(${issueNotQuarantinedCondition} or ${issues.id} = ${allowedTaskScopedIssueId})`
      : issueNotQuarantinedCondition
    : null;
  return { readCondition: quarantineFilter ? sql<boolean>`(${access} and ${quarantineFilter})` : access, generation };
}

async function ordinaryIssueReadCondition(db: AuthorizationDb, actor: AuthorizationActor): Promise<SQL<boolean>> {
  const base = dashboardConversationCondition(actor);
  if (actor.authorizingUserId) return sql<boolean>`(${base} and ${issuePrivacyCondition(actor)})`;
  if (issuePrivacyMode() !== "enforce") return base;
  if (actor.source === "local_implicit" || actor.isInstanceAdmin) return base;
  if (actor.type === "board" && !actor.ignoreInstanceAdmin && actor.source !== "cloud_tenant"
    && await readOncePerRequest(`admin:${actor.userId ?? ""}`, () => readInstanceAdmin(db, actor.userId ?? ""))) return base;
  return sql<boolean>`(${base} and ${issuePrivacyCondition(actor)})`;
}

/** SQL equivalent used for project list/search pushdown. */
export async function projectReadSqlCondition(db: Db | DbTransaction, actor: AuthorizationActor): Promise<SQL<boolean>> {
  if (actor.companyId && await ownerPrimaryAccess(db, actor, actor.companyId)) {
    return sql<boolean>`${projects.companyId} = ${actor.companyId}`;
  }
  if (actor.authorizingUserId) return projectPrivacyCondition(actor);
  if (issuePrivacyMode() !== "enforce") return sql<boolean>`true`;
  if (actor.source === "local_implicit" || actor.isInstanceAdmin) return sql<boolean>`true`;
  if (
    actor.type === "board"
    && !actor.ignoreInstanceAdmin
    && actor.source !== "cloud_tenant"
    && await readOncePerRequest(`admin:${actor.userId ?? ""}`, () => readInstanceAdmin(db, actor.userId ?? ""))
  ) return sql<boolean>`true`;
  return projectPrivacyCondition(actor);
}

function responsibleUserSnapshotTtlMs() {
  const raw = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_CACHE_TTL_MS?.trim();
  if (!raw) return 5_000;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 5_000;
}
export function responsibleUserAuthzShadowMode() {
  const mode = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE?.trim().toLowerCase();
  const shadow = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW?.trim().toLowerCase();
  return mode === "shadow" || shadow === "1" || shadow === "true" || shadow === "yes";
}

function activeActorMembership(
  memberships: Array<{ companyId: string; membershipRole?: string | null; status?: string }> | null | undefined,
  companyId: string,
) {
  return memberships?.find((membership) => membership.companyId === companyId && membership.status === "active") ?? null;
}

function activeResponsibleUserCanAuthorizeIssueAction(
  action: AuthorizationAction,
  membership: ResponsibleUserSnapshot["activeMembership"],
) {
  return Boolean(
    membership &&
    membership.status === "active" &&
    membership.membershipRole !== "viewer" &&
    (action === "issue:comment" || action === "issue:mutate")
  );
}

function activeResponsibleUserCanAuthorizeAgentGrantedSkillChange(
  action: AuthorizationAction,
  membership: ResponsibleUserSnapshot["activeMembership"],
  agentDecision: AuthorizationDecision,
  actorAgentId: string | null | undefined,
) {
  return Boolean(
    action === "skill_config:update" &&
    membership &&
    membership.status === "active" &&
    membership.membershipRole !== "viewer" &&
    agentDecision.allowed &&
    (agentDecision.reason === "allow_direct_change" || agentDecision.reason === "allow_consented_change") &&
    agentDecision.grant?.principalType === "agent" &&
    agentDecision.grant.principalId === actorAgentId &&
    (agentDecision.grant.permissionKey === "skills:create" ||
      agentDecision.grant.permissionKey === "skills:suggest-changes"),
  );
}

function scopeBoolean(scope: Record<string, unknown> | null | undefined, key: string) {
  return scope?.[key] === true;
}

export function authorizationDeniedDetails(decision: AuthorizationDecision) {
  return {
    ...decision.interactionDenial,
    ...(decision.code ? { code: decision.code } : {}),
    reason: decision.reason,
  };
}

type ReadAuthorizationSnapshot = {
  boardPermission?: RetainedAuthorizationRows["boardPermission"];
  /** `readable` is absent when the actor's privacy predicate was not evaluated; decide() then reads it. */
  issues: Map<string, IssueAuthorizationRow & IssuePrivacyRow & { readable?: boolean }>;
  projects: Map<string, ProjectAuthorizationRow & Partial<ProjectPrivacyRow> & { readable?: boolean }>;
  agents: Map<string, AgentAuthorizationRow | null>;
  runs: Map<string, { companyId: string; agentId: string; contextSnapshot: Record<string, unknown> } | null>;
  memo: Map<string, Promise<unknown>>;
  /** Whether a user row exists, read in the same request. */
  users?: Map<string, boolean>;
  /** Active user membership in a company, read in the same request. */
  responsibleUserMemberships?: Map<string, { companyId: string; membershipRole: string | null; status: string } | null>;
  /** A task privacy result evaluated in the caller's read; used only for the same task and privacy actor. */
  issuePrivacy?: { issueId: string; actorKey: string; readable: boolean };
};

/** The parts of an actor that the issue privacy predicate reads. */
function issuePrivacyActorKey(actor: AuthorizationActor): string {
  const agent = actor.type === "agent";
  return JSON.stringify([actor.type, issuePrivacyPrincipal(actor)?.id ?? null,
    agent ? actor.onBehalfOfUserId ?? null : null, agent ? actor.authorizingUserId ?? null : null]);
}

/**
 * A column that evaluates decide()'s task privacy predicate for one actor in
 * the caller's own read of an `issues` row. Only this module creates it; see
 * `issueReadPrivacySelection`.
 */
export type IssueReadPrivacySelection = {
  readonly column: SQL<boolean>;
  readonly actorKey: string;
};
const issuedPrivacySelections = new WeakSet<IssueReadPrivacySelection>();

/**
 * The task privacy column for `actor`, to select with the `issues` row (it
 * references the unaliased `issues` table), or null when decide() would not
 * use it. Pass the selection and its value as `RetainedAuthorizationRows.issuePrivacy`.
 * decide() uses the value only for the same task and an actor with the same
 * privacy identity; otherwise it reads privacy itself.
 */
export function issueReadPrivacySelection(actor: AuthorizationActor): IssueReadPrivacySelection | null {
  if (!actor.authorizingUserId && issuePrivacyMode() === "off") return null;
  const selection: IssueReadPrivacySelection = Object.freeze({
    column: sql<boolean>`(${issuePrivacyCondition(actor)})`.mapWith((value) => value === true || value === "t"),
    actorKey: issuePrivacyActorKey(actor),
  });
  issuedPrivacySelections.add(selection);
  return selection;
}

/**
 * Raw rows a caller already read in the same request (for example the native
 * runner's run/task/agent binding), so decide() does not read them again.
 * Every row must be the current row for its id; decide() applies its usual
 * company, status, policy, privacy and membership rules to them unchanged.
 */
export type RetainedAuthorizationRows = {
  boardPermission?: {
    membership: Pick<typeof companyMemberships.$inferSelect, "companyId" | "principalType" | "principalId" | "status" | "membershipRole">;
    instanceAdmin: Pick<typeof instanceUserRoles.$inferSelect, "userId" | "role"> | null;
    permissionKey: PermissionKey;
    grant: Pick<typeof principalPermissionGrants.$inferSelect, "companyId" | "principalType" | "principalId" | "permissionKey" | "scope"> | null;
  };
  agent?: AgentAuthorizationRow;
  issue?: IssueAuthorizationRow & IssuePrivacyRow;
  /** The issue's project row. Project privacy is still read when needed. */
  project?: ProjectAuthorizationRow;
  run?: { id: string; companyId: string; agentId: string; contextSnapshot: unknown };
  /** The responsible or authorizing user's id and whether its user row exists. */
  user?: { id: string; exists: boolean };
  /** The responsible user's active membership row in the company, read in the same request. */
  responsibleUserMembership?: {
    companyId: string;
    userId: string;
    membership: { companyId: string; membershipRole: string | null; status: string } | null;
  };
  /** The value of an `issueReadPrivacySelection` column read with `issue`. */
  issuePrivacy?: { selection: IssueReadPrivacySelection; readable: unknown };
};

/** An authorization service that uses rows the caller already read in this request. */
export function authorizationServiceWithRetainedRows(db: Db | DbTransaction, retained: RetainedAuthorizationRows) {
  const snapshot: ReadAuthorizationSnapshot = { issues: new Map(), projects: new Map(), agents: new Map(), runs: new Map(), memo: new Map(), users: new Map(), responsibleUserMemberships: new Map() };
  if (retained.boardPermission?.membership.principalType === "user" && retained.boardPermission.membership.status === "active") {
    snapshot.boardPermission = retained.boardPermission;
  }
  if (retained.agent) {
    const { id, companyId, role, status, reportsTo, permissions } = retained.agent;
    snapshot.agents.set(id, { id, companyId, role, status, reportsTo, permissions });
  }
  if (retained.issue) {
    // Raw rows only: a privacy verdict reaches decide() only through issuePrivacy.
    const { readable: _readable, ...issue } = retained.issue as typeof retained.issue & { readable?: unknown };
    snapshot.issues.set(issue.id, issue);
    const privacy = retained.issuePrivacy;
    if (privacy && issuedPrivacySelections.has(privacy.selection) && typeof privacy.readable === "boolean") {
      snapshot.issuePrivacy = { issueId: issue.id, actorKey: privacy.selection.actorKey, readable: privacy.readable };
    }
  }
  if (retained.project) {
    const { id, companyId, executionWorkspacePolicy } = retained.project;
    snapshot.projects.set(id, { id, companyId, executionWorkspacePolicy });
  }
  if (retained.run) {
    snapshot.runs.set(retained.run.id, { companyId: retained.run.companyId, agentId: retained.run.agentId,
      contextSnapshot: isPlainRecord(retained.run.contextSnapshot) ? retained.run.contextSnapshot : {} });
  }
  if (retained.user) snapshot.users!.set(retained.user.id, retained.user.exists);
  if (retained.responsibleUserMembership) {
    snapshot.responsibleUserMemberships!.set(
      `${retained.responsibleUserMembership.companyId}:${retained.responsibleUserMembership.userId}`,
      retained.responsibleUserMembership.membership,
    );
  }
  return createAuthorizationService(db, snapshot);
}

type ReadAuthorizationResource = Extract<AuthorizationResource, { type: "issue" | "project" | "company" }>;

/** Per-resource decisions of one batched read that run at the same time. */
export const READ_DECISION_CONCURRENCY = 8;

/** Maps in input order with bounded concurrency; stops starting work after the first failure. */
async function mapWithConcurrency<T, R>(items: readonly T[], concurrency: number, mapper: (item: T) => Promise<R>): Promise<R[]> {
  const results = new Array<R>(items.length);
  let next = 0, failed = false;
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (!failed && next < items.length) {
      const index = next++;
      try { results[index] = await mapper(items[index]!); } catch (error) { failed = true; throw error; }
    }
  }));
  return results;
}

export function authorizationService(db: Db | DbTransaction) {
  return createAuthorizationService(db);
}

function createAuthorizationService(db: Db | DbTransaction, readSnapshot?: ReadAuthorizationSnapshot) {
  function batchRead<T>(key: string, read: () => Promise<T>): Promise<T> {
    if (!readSnapshot) return read();
    let result = readSnapshot.memo.get(key);
    if (!result) { result = read(); readSnapshot.memo.set(key, result); }
    return result as Promise<T>;
  }

  async function decideReads(
    actor: AuthorizationActor,
    resources: ReadAuthorizationResource[],
    options?: {
      requireExistingIssues?: boolean;
      wrapDecision?: (
        resource: ReadAuthorizationResource,
        run: () => Promise<AuthorizationDecision>,
      ) => Promise<AuthorizationDecision>;
    },
  ): Promise<AuthorizationDecision[]> {
    return (await decideReadsForActors([actor], resources, options))[0];
  }

  async function decideReadsForActors(
    actors: AuthorizationActor[],
    resources: ReadAuthorizationResource[],
    options?: {
      requireExistingIssues?: boolean;
      wrapDecision?: (
        resource: ReadAuthorizationResource,
        run: () => Promise<AuthorizationDecision>,
      ) => Promise<AuthorizationDecision>;
    },
  ): Promise<AuthorizationDecision[][]> {
    if (!actors.length) return [];
    const memo = new Map<string, Promise<unknown>>();
    const agentRows: ReadAuthorizationSnapshot["agents"] = new Map();
    const runs: ReadAuthorizationSnapshot["runs"] = new Map();
    for (const actor of actors) {
      if (actor.type === "agent" && actor.agentId) {
        const seededAgent = readSeededActorAgent(actor, db, actor.agentId);
        if (seededAgent) agentRows.set(actor.agentId, seededAgent);
        if (actor.runId && actor.companyId) {
          const seededRun = readSeededActorRunRow(actor, db, actor.runId, actor.companyId, actor.agentId);
          if (seededRun) runs.set(actor.runId, seededRun);
        }
      }
    }
    const snapshots: ReadAuthorizationSnapshot[] = actors.map(() => ({ issues: new Map(), projects: new Map(), agents: agentRows, runs, memo }));
    const batchActors: ResponsibleUserActorWithMemo[] = actors.map(actor => ({ ...actor, __responsibleUserSnapshotMemo: undefined }));
    // Only canonical IDs take this fast path. Other inputs keep the ordinary
    // lookup behavior, including PostgreSQL's handling of invalid UUIDs.
    const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    const runIds = resources.length ? [...new Set(batchActors.flatMap(actor => actor.type === "agent" && actor.runId
      && !runs.has(actor.runId) && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(actor.runId) ? [actor.runId] : []))] : [];
    const allBypassPrivacy = batchActors.every((actor) =>
      actor.type === "board"
      && (actor.source === "local_implicit"
        || (!actor.ignoreInstanceAdmin && actor.source !== "mcp_oauth" && Boolean(actor.isInstanceAdmin))),
    );
    const privacyKey = (actor: AuthorizationActor) => JSON.stringify([actor.type, actor.agentId, actor.userId, actor.onBehalfOfUserId]);
    const privacyActors = [...new Map(batchActors.map(actor => [privacyKey(actor), actor])).values()];
    const privacyIndexes = batchActors.map(actor => privacyActors.findIndex(peer => privacyKey(peer) === privacyKey(actor)));
    const issueIds = [...new Set(resources.flatMap(resource =>
      resource.type === "issue" && resource.issueId
      && (!options?.requireExistingIssues || uuidPattern.test(resource.issueId))
        ? [resource.issueId]
        : [],
    ))];
    const usePrepared = supportsPreparedStatements(db);
    const singlePrivacyBinding = usePrepared && privacyActors.length === 1
      ? singleActorPrivacyBinding(privacyActors[0]!)
      : null;
    const singleAgentShape = singlePrivacyBinding
      && (singlePrivacyBinding.shape === "agent:0" || singlePrivacyBinding.shape === "agent:1" || singlePrivacyBinding.shape === "agent:2")
      ? singlePrivacyBinding.shape
      : null;
    const foldSingleAgentContext = Boolean(
      !allBypassPrivacy
      && singleAgentShape
      && issueIds.length > 0
      && runIds.length <= 1
      && typeof singlePrivacyBinding?.params.principalId === "string"
      && uuidPattern.test(singlePrivacyBinding.params.principalId),
    );
    if (!foldSingleAgentContext) {
      for (let offset = 0; offset < runIds.length; offset += 500) {
        const ids = runIds.slice(offset, offset + 500);
        for (const id of ids) runs.set(id, null);
        const rows = ids.length === 1 && supportsPreparedStatements(db)
          ? await authorizationLoadRunPolicyStatement(db).execute({ runId: ids[0]! })
          : await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
              contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('executionPolicy', ${heartbeatRuns.contextSnapshot}->'executionPolicy')`,
            }).from(heartbeatRuns).where(ids.length === 1 ? eq(heartbeatRuns.id, ids[0]!) : inArray(heartbeatRuns.id, ids));
        for (const row of rows) runs.set(row.id, row);
      }
    }
    const eagerProjectIds = new Set(resources.flatMap(resource =>
      resource.type === "project" && resource.projectId
        ? [resource.projectId]
        : resource.type === "issue" && resource.projectId && (!singlePrivacyBinding || !resource.issueId)
          ? [resource.projectId]
          : [],
    ));
    const issueResourceProjectIds = singlePrivacyBinding
      ? new Set(resources.flatMap(resource =>
          resource.type === "issue" && resource.issueId && resource.projectId ? [resource.projectId] : [],
        ))
      : new Set<string>();
    const loadProjectPrivacyChunks = async (idsToLoad: string[]) => {
      for (let offset = 0; offset < idsToLoad.length; offset += 500) {
        const chunkIds = idsToLoad.slice(offset, offset + 500);
        if (singlePrivacyBinding) {
          const rows = await authorizationDecideSingleActorProjectsStatement(db, singlePrivacyBinding.shape)
            .execute({ ...singlePrivacyBinding.params, ids: chunkIds });
          for (const row of rows) for (let index = 0; index < snapshots.length; index++) {
            snapshots[index].projects.set(row.id, row);
          }
          continue;
        }
        const rows = await db.select({ id: projects.id, companyId: projects.companyId,
          executionWorkspacePolicy: projects.executionWorkspacePolicy, visibility: projects.visibility,
          readable: sql<boolean[]>`ARRAY[${sql.join(privacyActors.map(actor => projectPrivacyCondition(actor)), sql`, `)}]`,
        }).from(projects).where(inArray(projects.id, chunkIds));
        for (const row of rows) for (let index = 0; index < snapshots.length; index++) {
          snapshots[index].projects.set(row.id, { ...row, readable: row.readable[privacyIndexes[index]] });
        }
      }
    };
    if (allBypassPrivacy) {
      for (let offset = 0; offset < issueIds.length; offset += 500) {
        const chunkIds = issueIds.slice(offset, offset + 500);
        const rows = usePrepared
          ? await authorizationDecideBypassIssuesStatement(db).execute({ ids: chunkIds })
          : await db.select({
            id: issues.id, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
            assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, createdByAgentId: issues.createdByAgentId,
            conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
            checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
            status: issues.status, executionPolicy: issues.executionPolicy, sourceTrust: issues.sourceTrust, originKind: issues.originKind, originId: issues.originId,
            visibility: issues.visibility, privacyRootIssueId: issues.privacyRootIssueId,
            responsibleUserId: issues.responsibleUserId, createdByUserId: issues.createdByUserId,
          }).from(issues).where(inArray(issues.id, chunkIds));
        for (const row of rows) {
          for (let index = 0; index < snapshots.length; index++) {
            snapshots[index].issues.set(row.id, { ...row, readable: true });
          }
        }
      }
    } else {
      const discoveredProjectIds = new Set<string>();
      const loadIssuePrivacyChunks = async () => {
        for (let offset = 0; offset < issueIds.length; offset += 500) {
          const chunkIds = issueIds.slice(offset, offset + 500);
          if (singlePrivacyBinding) {
            if (foldSingleAgentContext && singleAgentShape) {
              const actorAgentId = singlePrivacyBinding.params.principalId!;
              const actorRunId = runIds[0] ?? null;
              const rows = await authorizationDecideSingleAgentIssuesStatement(db, singleAgentShape)
                .execute({ ...singlePrivacyBinding.params, ids: chunkIds, actorRunId });
              if (rows.length > 0) {
                const first = rows[0]!;
                agentRows.set(
                  actorAgentId,
                  first.actorAgentId && first.actorAgentCompanyId && first.actorAgentRole && first.actorAgentStatus
                    ? {
                        id: first.actorAgentId,
                        companyId: first.actorAgentCompanyId,
                        role: first.actorAgentRole,
                        status: first.actorAgentStatus,
                        reportsTo: first.actorAgentReportsTo,
                        permissions: first.actorAgentPermissions,
                      }
                    : null,
                );
                // Only the joined agent carries a current primary-owner check. Never
                // seed this decision from caller-supplied retained rows.
                const joinedActor = agentRows.get(actorAgentId);
                if (joinedActor && ownerPrimaryCandidate(privacyActors[0]!, joinedActor.companyId) === joinedActor.id) {
                  memo.set(readActorKey(actorAgentId), Promise.resolve({ ...joinedActor, ownerPrimary: first.actorOwnerPrimary }));
                }
                if (actorRunId) {
                  runs.set(
                    actorRunId,
                    first.actorRunId && first.actorRunCompanyId && first.actorRunAgentId
                      ? {
                          companyId: first.actorRunCompanyId,
                          agentId: first.actorRunAgentId,
                          contextSnapshot: first.actorRunContextSnapshot ?? {},
                        }
                      : null,
                  );
                }
              }
              for (const row of rows) {
                const issueSnapshot = {
                  id: row.id,
                  companyId: row.companyId,
                  projectId: row.projectId,
                  parentId: row.parentId,
                  assigneeAgentId: row.assigneeAgentId,
                  assigneeUserId: row.assigneeUserId,
                  createdByAgentId: row.createdByAgentId,
                  conversationAgentId: row.conversationAgentId,
                  conversationUserId: row.conversationUserId,
                  checkoutRunId: row.checkoutRunId, executionRunId: row.executionRunId,
                  status: row.status,
                  executionPolicy: row.executionPolicy,
                  sourceTrust: row.sourceTrust,
                  originKind: row.originKind,
                  originId: row.originId,
                  visibility: row.visibility,
                  privacyRootIssueId: row.privacyRootIssueId,
                  responsibleUserId: row.responsibleUserId,
                  createdByUserId: row.createdByUserId,
                  readable: row.readable,
                };
                const projectSnapshot = row.projectId && row.projectCompanyId !== null && row.projectVisibility !== null
                  ? {
                      id: row.projectId,
                      companyId: row.projectCompanyId,
                      executionWorkspacePolicy: row.projectExecutionWorkspacePolicy,
                      visibility: row.projectVisibility,
                      readable: row.projectReadable === true,
                    }
                  : null;
                for (let index = 0; index < snapshots.length; index++) {
                  snapshots[index].issues.set(row.id, issueSnapshot);
                  if (projectSnapshot) snapshots[index].projects.set(projectSnapshot.id, projectSnapshot);
                }
              }
              continue;
            }
            const rows = await authorizationDecideSingleActorIssuesStatement(db, singlePrivacyBinding.shape)
              .execute({ ...singlePrivacyBinding.params, ids: chunkIds });
            for (const row of rows) {
              const issueSnapshot = {
                id: row.id,
                companyId: row.companyId,
                projectId: row.projectId,
                parentId: row.parentId,
                assigneeAgentId: row.assigneeAgentId,
                assigneeUserId: row.assigneeUserId,
                createdByAgentId: row.createdByAgentId,
                conversationAgentId: row.conversationAgentId,
                conversationUserId: row.conversationUserId,
                checkoutRunId: row.checkoutRunId, executionRunId: row.executionRunId,
                status: row.status,
                executionPolicy: row.executionPolicy,
                sourceTrust: row.sourceTrust,
                originKind: row.originKind,
                originId: row.originId,
                visibility: row.visibility,
                privacyRootIssueId: row.privacyRootIssueId,
                responsibleUserId: row.responsibleUserId,
                createdByUserId: row.createdByUserId,
                readable: row.readable,
              };
              const projectSnapshot = row.projectId && row.projectCompanyId !== null && row.projectVisibility !== null
                ? {
                    id: row.projectId,
                    companyId: row.projectCompanyId,
                    executionWorkspacePolicy: row.projectExecutionWorkspacePolicy,
                    visibility: row.projectVisibility,
                    readable: row.projectReadable === true,
                  }
                : null;
              for (let index = 0; index < snapshots.length; index++) {
                snapshots[index].issues.set(row.id, issueSnapshot);
                if (projectSnapshot) snapshots[index].projects.set(projectSnapshot.id, projectSnapshot);
              }
            }
            continue;
          }
          const rows = await db.select({
            id: issues.id, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
            assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, createdByAgentId: issues.createdByAgentId,
            conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
            checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
            status: issues.status, executionPolicy: issues.executionPolicy, sourceTrust: issues.sourceTrust, originKind: issues.originKind, originId: issues.originId,
            visibility: issues.visibility, privacyRootIssueId: issues.privacyRootIssueId,
            responsibleUserId: issues.responsibleUserId, createdByUserId: issues.createdByUserId,
            readable: sql<boolean[]>`ARRAY[${sql.join(privacyActors.map(actor => issuePrivacyCondition(actor)), sql`, `)}]`,
          }).from(issues).where(inArray(issues.id, chunkIds));
          for (const row of rows) {
            for (let index = 0; index < snapshots.length; index++) snapshots[index].issues.set(row.id, { ...row, readable: row.readable[privacyIndexes[index]] });
            if (row.projectId && !eagerProjectIds.has(row.projectId)) discoveredProjectIds.add(row.projectId);
          }
        }
      };
      await Promise.all([
        loadIssuePrivacyChunks(),
        loadProjectPrivacyChunks([...eagerProjectIds]),
      ]);
      for (const projectId of issueResourceProjectIds) {
        if (!eagerProjectIds.has(projectId) && !snapshots[0]!.projects.has(projectId)) {
          discoveredProjectIds.add(projectId);
        }
      }
      if (discoveredProjectIds.size > 0) {
        await loadProjectPrivacyChunks([...discoveredProjectIds]);
      }
    }
    const results: AuthorizationDecision[][] = [];
    for (let index = 0; index < batchActors.length; index++) {
      const batch = createAuthorizationService(db, snapshots[index]);
      // The batch has already read what the resources share. Checks that stay
      // per resource (a low-trust boundary's ancestry and mention grants) run
      // a few at a time, so a long list neither waits on them one by one nor
      // takes every pool connection at once.
      results.push(await mapWithConcurrency(resources, READ_DECISION_CONCURRENCY, resource => {
        const runDecision = () => {
          if (options?.requireExistingIssues && resource.type === "issue") {
            const existing = resource.issueId
              ? (snapshots[index]!.issues.get(resource.issueId) ?? snapshots[index]!.issues.get(resource.issueId.toLowerCase()))
              : undefined;
            if (!existing || existing.companyId !== resource.companyId) {
              return Promise.resolve(deny({
                action: "issue:read",
                reason: "deny_company_boundary",
                explanation: "Issue does not exist in the target company.",
              }));
            }
          }
          return batch.decide({
            actor: batchActors[index], resource,
            action: resource.type === "issue" ? "issue:read" : resource.type === "project" ? "project:read" : "company_scope:read",
          });
        };
        return options?.wrapDecision ? options.wrapDecision(resource, runDecision) : runDecision();
      }));
    }
    return results;
  }

  async function isInstanceAdmin(userId: string | null | undefined): Promise<boolean> {
    if (!userId) return false;
    const retained = readSnapshot?.boardPermission;
    if (retained?.membership.principalId === userId) {
      return retained.instanceAdmin?.userId === userId && retained.instanceAdmin.role === "instance_admin";
    }
    return batchRead(`admin:${userId}`, () => readOncePerRequest(`admin:${userId}`, () => readInstanceAdmin(db, userId)));
  }

  /** The same instance-admin and local-board elevation decideBase gives a board actor. */
  async function exemptFromPrimaryAgentRule(actor: AuthorizationActor) {
    if (actor.type !== "board") return false;
    if (actor.source === "local_implicit") return true;
    return !actor.ignoreInstanceAdmin && actor.source !== "mcp_oauth" &&
      (actor.isInstanceAdmin === true || (actor.source !== "cloud_tenant" && await isInstanceAdmin(actor.userId)));
  }

  /** The person an actor acts as: a signed-in user, or the person an agent acts for (none: its own grants). */
  function primaryAgentRulePerson(actor: AuthorizationActor): string | null {
    if (actor.type === "board") return actor.userId ?? null;
    if (actor.type === "agent") return actor.onBehalfOfUserId?.trim() || null;
    return null;
  }

  /**
   * Only an explicit handover lets a worker assign one-time work to another person's main agent.
   * Ordinary permissions and interaction policy still apply.
   */
  async function decidePrimaryAgentControl(input: {
    actor: AuthorizationActor;
    action: AuthorizationAction;
    companyId: string;
    agentId: string;
    recurringAssignment?: true;
    taskHandoff?: TaskHandoff;
  }): Promise<AuthorizationDecision | null> {
    if (input.actor.type === "none") return null;
    if (input.actor.type === "agent" && input.actor.agentId === input.agentId) return null;
    const task = input.actor.type === "agent" && input.action === "tasks:assign" && !input.recurringAssignment
      ? input.taskHandoff : undefined;
    const person = primaryAgentRulePerson(input.actor);
    if (!task && input.actor.type === "agent" && !person) return null;
    if (await exemptFromPrimaryAgentRule(input.actor)) return null;
    const owners = await primaryAgentProtectionOwners(db, input.companyId, input.agentId);
    // Keep the existing right to direct one's own primary agent, including through a worker.
    if (owners.length === 0 || owners.some((owner) => owner.userId === person)) return null;
    // A main agent may contact its peers. A task handover needs a person.
    if (input.actor.type === "agent" && input.action !== "issue:mutate" && (!task || person)) {
      const contact = input.action === "agent:wake" || input.action === "issue:comment"
        || (input.action === "tasks:assign" && !input.recurringAssignment);
      if (await agentPeerAccess(db, input.actor, input.companyId, contact ? "contact" : "manage")) return null;
    }
    if (task && person && input.actor.companyId === input.companyId) {
      const eligible = task === "new" || (
        task.companyId === input.companyId && task.responsibleUserId === person
        && !task.conversationAgentId && task.originKind !== "routine_execution"
      );
      if (eligible && await getActiveMembership(input.companyId, "user", person)) return null;
    }
    return deny({
      action: input.action,
      reason: "deny_primary_agent_owner",
      explanation: `This is ${primaryAgentOwnerPossessive(owners)} main agent. You cannot ${plainAuthorizationActionPhrase(input.action)}.`
        + (task ? " A worker may hand over a new one-time task or a task belonging to the active member it acts for." : ""),
    });
  }

  /**
   * Choosing one's own primary agent: a person picks only an agent they created, and only while they have
   * none; once they have one, only an instance admin sets or changes it, and only their own. Instance admins
   * (and the local board) pick any agent. Returns the denial, or null.
   */
  async function decidePrimaryAgentChoice(input: {
    actor: AuthorizationActor;
    agent: { createdByUserId: string | null };
    currentPrimaryAgentId: string | null;
  }): Promise<AuthorizationDecision | null> {
    if (await exemptFromPrimaryAgentRule(input.actor)) return null;
    const person = input.actor.type === "board" ? input.actor.userId ?? null : null;
    const explanation = input.currentPrimaryAgentId
      ? "You already have a primary agent. Only an instance admin can change it."
      : !person || input.agent.createdByUserId !== person
        ? "You can choose as your primary agent only an agent you created."
        : null;
    return explanation ? deny({ action: "agent_config:update", reason: "deny_primary_agent_choice", explanation }) : null;
  }

  /**
   * Setting ANOTHER person's primary agent: only an instance admin (and the local board). Returns the denial, or null.
   */
  async function decidePrimaryAgentAssignment(input: { actor: AuthorizationActor }): Promise<AuthorizationDecision | null> {
    if (await exemptFromPrimaryAgentRule(input.actor)) return null;
    return deny({
      action: "agent_config:update",
      reason: "deny_primary_agent_assignment",
      explanation: "Only an instance admin can set another person's primary agent. Ask an instance admin to set it.",
    });
  }

  /**
   * A primary agent can message a peer. A person still needs to own the conversation or be an
   * instance admin. The ordinary issue and privacy checks apply to both.
   */
  async function decidePrimaryConversationWrite(
    actor: AuthorizationActor,
    conversation: { companyId: string; conversationAgentId: string | null; conversationUserId: string | null },
    postingComment = false,
  ): Promise<AuthorizationDecision | null> {
    const { companyId, conversationAgentId, conversationUserId } = conversation;
    if (!conversationAgentId || !conversationUserId || actor.type === "none") return null;
    if (actor.type === "agent" && (actor.agentId === conversationAgentId || !actor.onBehalfOfUserId?.trim())) return null;
    if (primaryAgentRulePerson(actor) === conversationUserId) return null;
    if (postingComment && await agentPeerAccess(db, actor, companyId, "contact")) return null;
    if (await exemptFromPrimaryAgentRule(actor)) return null;
    const owner = (await primaryAgentProtectionOwners(db, companyId, conversationAgentId)).find((row) => row.userId === conversationUserId);
    if (!owner) return null;
    return deny({
      action: "issue:mutate",
      reason: "deny_primary_agent_owner",
      explanation: `This is ${primaryAgentOwnerPossessive([owner])} conversation with their primary agent. You can read it, but only they can write in it.`,
    });
  }

  async function getActiveMembership(
    companyId: string,
    principalType: PrincipalType,
    principalId: string,
  ) {
    const current = readSnapshot?.boardPermission?.membership;
    if (current?.companyId === companyId && current.principalType === principalType && current.principalId === principalId) return current;
    const key = `membership:${companyId}:${principalType}:${principalId}`;
    return batchRead(key, () => readOncePerRequest(key, () => readCachedActiveMembership(
      db,
      { companyId, principalType, principalId },
      () => (supportsPreparedStatements(db)
        ? authorizationActiveMembershipStatement(db).execute({ companyId, principalType, principalId })
        : db
          .select()
          .from(companyMemberships)
          .where(
            and(
              eq(companyMemberships.companyId, companyId),
              eq(companyMemberships.principalType, principalType),
              eq(companyMemberships.principalId, principalId),
              eq(companyMemberships.status, "active"),
            ),
          )
      ).then((rows) => rows[0] ?? null),
    )));
  }

  async function loadResponsibleUserSnapshot(companyId: string, userId: string): Promise<ResponsibleUserSnapshot> {
    const retainedUser = readSnapshot?.users?.get(userId);
    const membershipKey = `${companyId}:${userId}`;
    const hasRetainedMembership = readSnapshot?.responsibleUserMemberships?.has(membershipKey) ?? false;
    const retainedMembership = hasRetainedMembership ? readSnapshot!.responsibleUserMemberships!.get(membershipKey) ?? null : null;
    const [user, membershipRow] = await Promise.all([
      retainedUser !== undefined
        ? (retainedUser ? { id: userId } : null)
        : readOncePerAuthorizationCheck(`auth_user:${userId}`, () => (supportsPreparedStatements(db)
          ? authorizationAuthUserStatement(db).execute({ userId })
          : db.select({ id: authUsers.id }).from(authUsers).where(eq(authUsers.id, userId))
        ).then((rows) => rows[0] ?? null)),
      hasRetainedMembership ? retainedMembership : getActiveMembership(companyId, "user", userId),
    ]);
    const membership = membershipRow
      ? {
          companyId: membershipRow.companyId,
          membershipRole: membershipRow.membershipRole,
          status: membershipRow.status,
        }
      : null;
    return {
      userId,
      companyId,
      userExists: Boolean(user),
      activeMembership: user ? membership : null,
    };
  }

  function getResponsibleUserSnapshot(input: {
    actor: AuthorizationActor;
    companyId: string;
    userId: string;
  }): Promise<ResponsibleUserSnapshot> {
    const actorWithMemo = input.actor as ResponsibleUserActorWithMemo;
    const key = `${input.companyId}:${input.userId}`;
    actorWithMemo.__responsibleUserSnapshotMemo ??= new Map();
    const requestMemo = actorWithMemo.__responsibleUserSnapshotMemo.get(key);
    if (requestMemo) return requestMemo;

    const actorMembership = input.actor.onBehalfOfUserId === input.userId
      ? activeActorMembership(input.actor.onBehalfOfMemberships, input.companyId)
      : null;
    if (actorMembership) {
      const promise = Promise.resolve({
        userId: input.userId,
        companyId: input.companyId,
        userExists: true,
        activeMembership: actorMembership,
      });
      actorWithMemo.__responsibleUserSnapshotMemo.set(key, promise);
      return promise;
    }

    const promise = batchRead(`responsible:${input.companyId}:${input.userId}`,
      () => loadResponsibleUserSnapshot(input.companyId, input.userId));
    actorWithMemo.__responsibleUserSnapshotMemo.set(key, promise);
    void promise.catch(() => {
      if (actorWithMemo.__responsibleUserSnapshotMemo?.get(key) === promise) {
        actorWithMemo.__responsibleUserSnapshotMemo.delete(key);
      }
    });
    return promise;
  }

  async function findGrant(
    companyId: string,
    principalType: PrincipalType,
    principalId: string,
    permissionKey: PermissionKey,
  ) {
    // Instance-wide writes hold the live grant through commit, so revocation and a concurrent change serialize.
    if (permissionKey === "run_slots:manage") {
      const g = principalPermissionGrants;
      const [grant] = await db.select().from(g).where(and(eq(g.companyId, companyId), eq(g.principalType, principalType),
        eq(g.principalId, principalId), eq(g.permissionKey, permissionKey))).for("share");
      return grant ?? null;
    }
    const retained = readSnapshot?.boardPermission;
    if (retained?.permissionKey === permissionKey && retained.membership.companyId === companyId &&
        retained.membership.principalType === principalType && retained.membership.principalId === principalId) {
      const { grant } = retained;
      return grant?.companyId === companyId && grant.principalType === principalType &&
        grant.principalId === principalId && grant.permissionKey === permissionKey ? grant : null;
    }
    return readOncePerAuthorizationCheck(`grant:${companyId}:${principalType}:${principalId}:${permissionKey}`, () =>
      readCachedPermissionGrant(db, { companyId, principalType, principalId, permissionKey }, () =>
        (supportsPreparedStatements(db)
          ? authorizationPrincipalGrantStatement(db).execute({ companyId, principalType, principalId, permissionKey })
          : db
            .select()
            .from(principalPermissionGrants)
            .where(
              and(
                eq(principalPermissionGrants.companyId, companyId),
                eq(principalPermissionGrants.principalType, principalType),
                eq(principalPermissionGrants.principalId, principalId),
                eq(principalPermissionGrants.permissionKey, permissionKey),
              ),
            )
        ).then((rows) => rows[0] ?? null)));
  }

  async function decidePrincipalGrant(input: {
    companyId: string;
    principalType: PrincipalType;
    principalId: string;
    action: AuthorizationAction;
    permissionKey: PermissionKey;
    scope?: Record<string, unknown> | null;
  }): Promise<PrincipalGrantDecision> {
    const membership = await getActiveMembership(input.companyId, input.principalType, input.principalId);
    if (!membership) {
      return deny({
        action: input.action,
        reason: "deny_missing_membership",
        explanation: input.principalType === "agent" ? "This agent is not an active member of this company." : "This user is not an active member of this company.",
      });
    }

    const grant = await findGrant(input.companyId, input.principalType, input.principalId, input.permissionKey);
    if (!grant) {
      if (
        input.principalType === "user"
        && input.permissionKey.startsWith("tools:")
        && (membership.membershipRole === "owner" || membership.membershipRole === "admin")
        && grantsForHumanRole(normalizeHumanRole(membership.membershipRole, "operator"))
          .some((defaultGrant) => defaultGrant.permissionKey === input.permissionKey)
      ) {
        return allow({
          action: input.action,
          reason: "allow_role_default",
          explanation: `Allowed by the ${membership.membershipRole ?? "operator"} membership role.`,
        });
      }
      return deny({
        action: input.action,
        reason: "deny_missing_grant",
        explanation: `Missing permission: ${input.permissionKey}.`,
      });
    }

    // Generic grant metadata is advisory. This permission instead requires explicit, exact consent to
    // affecting every company. An unscoped grant or an unknown scope must never give that authority.
    const covered = input.permissionKey === "run_slots:manage"
      ? input.principalType === "agent" && grant.scope?.instanceWide === true && Object.keys(grant.scope).length === 1
      : await scopeAllows(db, input.companyId, grant.scope, input.scope, {
        requireStructuredScope: input.permissionKey === "tasks:assign_scope",
      });
    if (!covered) {
      return deny({
        action: input.action,
        reason: "deny_scope",
        explanation: `Permission ${input.permissionKey} does not cover the requested scope.`,
        grant: {
          principalType: input.principalType,
          principalId: input.principalId,
          permissionKey: input.permissionKey,
          scope: grant.scope ?? null,
        },
      });
    }

    return allow({
      action: input.action,
      reason: "allow_explicit_grant",
      explanation: `Allowed by explicit grant ${input.permissionKey}.`,
      grant: {
        principalType: input.principalType,
        principalId: input.principalId,
        permissionKey: input.permissionKey,
        scope: grant.scope ?? null,
      },
    });
  }

  async function loadAgent(agentId: string, actor?: AuthorizationActor): Promise<AgentAuthorizationRow | null> {
    if (readSnapshot?.agents.has(agentId)) return readSnapshot.agents.get(agentId)!;
    const seeded = readSeededActorAgent(actor, db, agentId);
    if (seeded !== undefined) return seeded;
    return batchRead(`agent:${agentId}`, () =>
      readOncePerRequest(`agent:${agentId}`, () =>
        (supportsPreparedStatements(db)
          ? authorizationLoadAgentStatement(db).execute({ agentId })
          : db
            .select({
              id: agents.id,
              companyId: agents.companyId,
              role: agents.role,
              status: agents.status,
              reportsTo: agents.reportsTo,
              permissions: agents.permissions,
            })
            .from(agents)
            .where(eq(agents.id, agentId))
        ).then((rows) => rows[0] ?? null)));
  }

  async function loadProject(projectId: string): Promise<ProjectAuthorizationRow | null> {
    if (readSnapshot?.projects.has(projectId)) return readSnapshot.projects.get(projectId)!;
    return batchRead(`project:${projectId}`, () =>
      readOncePerRequest(`project:${projectId}`, () =>
        (supportsPreparedStatements(db)
          ? authorizationLoadProjectStatement(db).execute({ projectId })
          : db
            .select({
              id: projects.id,
              companyId: projects.companyId,
              executionWorkspacePolicy: projects.executionWorkspacePolicy,
            })
            .from(projects)
            .where(eq(projects.id, projectId))
        ).then((rows) => rows[0] ?? null)));
  }

  async function loadIssue(issueId: string): Promise<IssueAuthorizationRow | null> {
    if (readSnapshot?.issues.has(issueId)) return readSnapshot.issues.get(issueId)!;
    return batchRead(`issue:${issueId}`, () =>
      readOncePerRequest(`issue:${issueId}`, () =>
        (supportsPreparedStatements(db)
          ? authorizationLoadIssueStatement(db).execute({ issueId })
          : db
            .select({
              id: issues.id,
              companyId: issues.companyId,
              projectId: issues.projectId,
              parentId: issues.parentId,
              assigneeAgentId: issues.assigneeAgentId,
              assigneeUserId: issues.assigneeUserId,
              conversationAgentId: issues.conversationAgentId,
              conversationUserId: issues.conversationUserId,
              checkoutRunId: issues.checkoutRunId, executionRunId: issues.executionRunId,
              status: issues.status,
              executionPolicy: issues.executionPolicy,
              sourceTrust: issues.sourceTrust,
              originKind: issues.originKind,
              originId: issues.originId,
            })
            .from(issues)
            .where(eq(issues.id, issueId))
        ).then((rows) => rows[0] ?? null)));
  }

  async function loadRunPolicy(
    runId: string | null | undefined,
    companyId: string,
    agentId: string,
    actor?: AuthorizationActor,
  ) {
    if (!runId) return null;
    const extractPolicy = (row: { companyId: string; agentId: string; contextSnapshot: unknown } | null | undefined) => {
      if (!row || row.companyId !== companyId || row.agentId !== agentId) return null;
      const context = isPlainRecord(row.contextSnapshot) ? row.contextSnapshot : null;
      return isPlainRecord(context?.executionPolicy)
        ? { companyId: row.companyId, executionPolicy: context.executionPolicy }
        : null;
    };
    if (readSnapshot?.runs.has(runId)) return extractPolicy(readSnapshot.runs.get(runId));
    const seeded = readSeededActorRunPolicy(actor, db, runId, companyId, agentId);
    if (seeded !== undefined) return seeded;
    return batchRead(`run:${companyId}:${agentId}:${runId}`, () =>
      readOncePerRequest(`run:${companyId}:${agentId}:${runId}`, () =>
        (supportsPreparedStatements(db)
          ? authorizationLoadRunPolicyStatement(db).execute({ runId })
          : db
            .select({
              id: heartbeatRuns.id,
              companyId: heartbeatRuns.companyId,
              agentId: heartbeatRuns.agentId,
              contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('executionPolicy', ${heartbeatRuns.contextSnapshot}->'executionPolicy')`,
            })
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, runId))
        ).then((rows) => extractPolicy(rows[0] ?? null))));
  }

  async function loadRunIssueId(runId: string | null | undefined, companyId: string, agentId: string) {
    if (!runId) return null;
    return batchRead(`run-issue:${companyId}:${agentId}:${runId}`, () =>
      readOncePerRequest(`run-issue:${companyId}:${agentId}:${runId}`, async () => {
        const row = await (supportsPreparedStatements(db)
          ? authorizationLoadRunIssueIdStatement(db).execute({ runId })
          : db
            .select({
              issueId: heartbeatRuns.issueId,
              companyId: heartbeatRuns.companyId,
              agentId: heartbeatRuns.agentId,
              contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId', 'taskId', ${heartbeatRuns.contextSnapshot}->'taskId')`,
            })
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, runId))
        ).then((rows) => rows[0] ?? null);
        if (!row || row.companyId !== companyId || row.agentId !== agentId) return null;
        const context = isPlainRecord(row.contextSnapshot) ? row.contextSnapshot : null;
        const issueId = row.issueId ?? (typeof context?.issueId === "string"
          ? context.issueId.trim()
          : typeof context?.taskId === "string"
            ? context.taskId.trim()
            : "");
        return issueId || null;
      }));
  }

  async function isDirectParentReportTarget(input: {
    actor: AuthorizationActor;
    actorAgentId: string;
    companyId: string;
    resource: AuthorizationResource;
  }) {
    if (input.resource.type !== "issue" || !input.resource.issueId) return false;
    const runIssueId = await loadRunIssueId(input.actor.runId, input.companyId, input.actorAgentId);
    if (!runIssueId || runIssueId === input.resource.issueId) return false;
    const runIssue = await loadIssue(runIssueId);
    return Boolean(
      runIssue &&
      runIssue.companyId === input.companyId &&
      runIssue.assigneeAgentId === input.actorAgentId &&
      runIssue.checkoutRunId === input.actor.runId &&
      runIssue.parentId === input.resource.issueId,
    );
  }

  async function loadProjectAuthorizationPolicy(companyId: string, projectId: string) {
    const row = await loadProject(projectId);
    return readPolicyObject(row && row.companyId === companyId ? row.executionWorkspacePolicy : null, "authorizationPolicy");
  }

  async function loadIssueAuthorizationPolicy(companyId: string, issueId: string) {
    const row = await loadIssue(issueId);
    return readPolicyObject(row && row.companyId === companyId ? row.executionPolicy : null, "authorizationPolicy");
  }

  async function loadResourceContext(resource: AuthorizationResource) {
    const issue = (resource.type === "issue" || resource.type === "connection_management") && resource.issueId ? await loadIssue(resource.issueId) : null;
    const projectId =
      resource.type === "issue" || resource.type === "connection_management"
        ? issue?.projectId ?? resource.projectId ?? null
        : resource.type === "project"
          ? resource.projectId ?? null
          : null;
    const project = projectId ? await loadProject(projectId) : null;
    return { issue, project };
  }

  async function resolveActorTrust(input: {
    actorAgent: AgentAuthorizationRow;
    actor: AuthorizationActor;
    companyId: string;
    resource: AuthorizationResource;
    action: AuthorizationAction;
  }): Promise<TrustPresetResolution> {
    const runIssueId = input.resource.type === "connection_management" || input.action === "run_slots:manage"
      ? await loadRunIssueId(input.actor.runId, input.companyId, input.actorAgent.id)
      : null;
    const { issue, project } = await loadResourceContext(runIssueId
      ? { type: "issue", companyId: input.companyId, issueId: runIssueId }
      : input.resource);
    const run = await loadRunPolicy(input.actor.runId, input.companyId, input.actorAgent.id, input.actor);
    const resolution = resolveCoreTrustPreset({
      companyId: input.companyId,
      agent: input.actorAgent,
      project,
      issue,
      run,
    });
    if (!input.actor.runId || resolution.kind !== "low_trust_review") return resolution;
    return withHumanDirectedWork(db, resolution, {
      companyId: input.companyId, agentId: input.actorAgent.id, runId: input.actor.runId,
    });
  }

  async function issueIdIsDescendantOf(issueId: string, rootIssueId: string, companyId: string) {
    const rows = await db.execute(sql`
      WITH RECURSIVE ancestors(id, parent_id, depth) AS (
        SELECT id, parent_id, 0
        FROM issues
        WHERE company_id = ${companyId}
          AND id = ${issueId}
        UNION ALL
        SELECT parent.id, parent.parent_id, ancestors.depth + 1
        FROM issues parent
        JOIN ancestors ON parent.id = ancestors.parent_id
        WHERE parent.company_id = ${companyId}
          AND ancestors.depth < ${LOW_TRUST_ISSUE_ANCESTRY_MAX_DEPTH - 1}
      )
      SELECT EXISTS(SELECT 1 FROM ancestors WHERE id = ${rootIssueId}) AS is_descendant
    `);
    const first = Array.isArray(rows) ? rows[0] : null;
    return Boolean(
      first &&
        typeof first === "object" &&
        (first as Record<string, unknown>).is_descendant === true,
    );
  }

  async function issueResourceWithinLowTrustBoundary(
    boundary: LowTrustBoundaryWithCompany,
    resource: Extract<AuthorizationResource, { type: "issue" }>,
  ) {
    const issue = resource.issueId ? await loadIssue(resource.issueId) : null;
    const candidate = {
      companyId: resource.companyId,
      id: issue?.id ?? resource.issueId ?? null,
      projectId: issue?.projectId ?? resource.projectId ?? null,
    };
    if (isIssueWithinLowTrustBoundary(boundary, candidate)) return true;
    if (candidate.id && boundary.rootIssueId) {
      return issueIdIsDescendantOf(candidate.id, boundary.rootIssueId, boundary.companyId);
    }
    // Only an explicit root scope includes descendants. A parent in a permitted
    // project (or an exact issue-id scope) cannot authorize a child elsewhere.
    if (!resource.parentIssueId || !boundary.rootIssueId) return false;
    const parent = await loadIssue(resource.parentIssueId);
    if (!parent || parent.companyId !== boundary.companyId) return false;
    // Root ancestry permits decomposition, not selection of an unrelated
    // project. Projectless children remain possible for projectless roots.
    if (candidate.projectId && !await projectWithinLowTrustBoundary(boundary, candidate.projectId)) return false;
    return parent.id === boundary.rootIssueId ||
      issueIdIsDescendantOf(parent.id, boundary.rootIssueId, boundary.companyId);
  }

  async function projectWithinLowTrustBoundary(
    boundary: LowTrustBoundaryWithCompany,
    projectId: string | null | undefined,
  ) {
    if (!projectId) return false;
    if (isProjectWithinLowTrustBoundary(boundary, projectId)) return true;
    if (!boundary.rootIssueId) return false;
    return isProjectWithinLowTrustBoundary(boundary, projectId, await loadIssue(boundary.rootIssueId));
  }

  function agentWithinLowTrustBoundary(
    boundary: LowTrustBoundaryWithCompany,
    actorAgentId: string,
    targetAgentId: string | null | undefined,
  ) {
    if (!targetAgentId) return false;
    return targetAgentId === actorAgentId || Boolean(boundary.allowedAgentIds?.includes(targetAgentId));
  }

  async function decideLowTrustAccess(input: {
    actorAgentId: string;
    actor: AuthorizationActor;
    action: AuthorizationAction;
    resource: AuthorizationResource;
    resolution: TrustPresetResolution;
    directParentReportTarget: boolean;
  }): Promise<AuthorizationDecision | null> {
    if (input.resolution.kind === "standard") return null;
    if (input.resolution.kind === "denied") {
      return deny({
        action: input.action,
        reason: "deny_policy_restricted",
        explanation: input.resolution.detail,
      });
    }

    const boundary = input.resolution.boundary;
    const lowTrustDeny = (explanation: string) =>
      deny({
        action: input.action,
        reason: "deny_low_trust_boundary",
        explanation,
      });
    const lowTrustAllow = (explanation: string) =>
      allow({
        action: input.action,
        reason: "allow_low_trust_boundary",
        explanation,
      });

    if (input.action === "agent_instructions:update") {
      if (input.resource.type === "agent" && input.resource.agentId === input.actorAgentId &&
          await hasOwnerChatInstructionAuthority(db, {
            companyId: boundary.companyId,
            agentId: input.actorAgentId,
            runId: input.actor.runId,
            userId: input.actor.onBehalfOfUserId,
          })) {
        // Continue through self-instruction permissions, explicit protected
        // change restrictions, and the responsible user's current edit access.
        return null;
      }
      return lowTrustDeny(
        "This low-trust run cannot change persistent agent instructions, including AGENTS.md. Self-edits require a direct message in the authorized user's chat with this agent. Outside-triggered work and subtasks do not inherit that authority; ask the authorized user to request the edit in their chat or apply it directly.",
      );
    }

    if (
      isConnectionManagementAction(input.action) ||
      input.action === "company_scope:read" ||
      // Agent creation is a company-wide privileged action. The default-on
      // canCreateAgents flag must never reach the legacy creator allow when
      // the effective execution context (agent, project, issue, or run
      // policy) resolves to low trust.
      input.action === "agents:create" ||
      input.action === "decision_queue:manage" ||
      input.action === "decision_queue:read" ||
      input.action === "decision_triage:manage" ||
      input.action === "agent_config:read" ||
      input.action === "agent_config:update" ||
      input.action === "skill_config:update" ||
      input.action === "inbox:manage" ||
      input.action === "inbox:read" ||
      input.action === "run_slots:manage" ||
      input.action === "runtime:manage" ||
      input.action === "secrets:read" ||
      input.action === "secrets:propose"
    ) {
      return lowTrustDeny(
        `${LOW_TRUST_REVIEW_PRESET} agents cannot use company-wide or privileged ${input.action} APIs by default.`,
      );
    }

    if (input.action === "agent:read" || input.action === "agent:wake") {
      if (input.resource.type !== "agent") {
        return lowTrustDeny("Low-trust agent action is missing an agent resource.");
      }
      return agentWithinLowTrustBoundary(boundary, input.actorAgentId, input.resource.agentId)
        ? lowTrustAllow("Allowed inside the low-trust agent boundary.")
        : lowTrustDeny("Agent is outside this low-trust boundary.");
    }

    if (input.action === "project:read") {
      const projectId =
        input.resource.type === "issue"
          ? input.resource.projectId
          : input.resource.type === "project"
            ? input.resource.projectId
            : null;
      return await projectWithinLowTrustBoundary(boundary, projectId)
        ? lowTrustAllow("Allowed inside the low-trust project boundary.")
        : lowTrustDeny("Project is outside this low-trust boundary.");
    }

    if (input.action === "issue:comment" || input.action === "issue:read" || input.action === "issue:mutate") {
      if (input.resource.type !== "issue") {
        return lowTrustDeny("Low-trust issue access is missing an issue resource.");
      }
      if (input.resolution.humanDirectedIssueId && input.resource.companyId === boundary.companyId &&
          input.resource.issueId === input.resolution.humanDirectedIssueId) {
        return lowTrustAllow("Allowed on the exact task directed by an authenticated human.");
      }
      if (input.resource.issueId) {
        const targetIssue = await loadIssue(input.resource.issueId);
        if (
          targetIssue &&
          targetIssue.companyId === boundary.companyId &&
          targetIssue.conversationAgentId === input.actorAgentId &&
          Boolean(targetIssue.conversationUserId) &&
          (!input.actor.onBehalfOfUserId || targetIssue.conversationUserId === input.actor.onBehalfOfUserId)
        ) {
          return lowTrustAllow("Allowed on the actor's own agent conversation.");
        }
      }
      if (input.action === "issue:comment" && input.directParentReportTarget) {
        if (
          input.resource.issueId &&
          await agentHasMentionGrantOnIssue({
            action: input.action,
            companyId: boundary.companyId,
            issueId: input.resource.issueId,
            issueAssigneeAgentId: input.resource.assigneeAgentId ?? null,
            actorAgentId: input.actorAgentId,
          })
        ) {
          return allowIssueMentionGrant(input.action);
        }
        return lowTrustDeny("Direct-parent report comments are disabled for low-trust review runs.");
      }
      if (await issueResourceWithinLowTrustBoundary(boundary, input.resource)) {
        return lowTrustAllow("Allowed inside the low-trust issue boundary.");
      }
      if (
        input.action !== "issue:mutate" &&
        input.resource.issueId &&
        await agentHasMentionGrantOnIssue({
          action: input.action,
          companyId: boundary.companyId,
          issueId: input.resource.issueId,
          issueAssigneeAgentId: input.resource.assigneeAgentId ?? null,
          actorAgentId: input.actorAgentId,
        })
      ) {
        return allowIssueMentionGrant(input.action);
      }
      return lowTrustDeny("Issue is outside this low-trust boundary.");
    }

    if (input.action === "project:write_workspace") {
      return lowTrustDeny("Low-trust agents cannot modify project workspaces.");
    }

    if (input.action === "tasks:assign") {
      if (input.resource.type !== "issue") {
        return lowTrustDeny("Low-trust task assignment is missing an issue resource.");
      }
      if (!(await issueResourceWithinLowTrustBoundary(boundary, input.resource))) {
        return lowTrustDeny("Task target is outside this low-trust boundary.");
      }
      if (input.resource.assigneeUserId) {
        return lowTrustDeny("Low-trust agents cannot assign work to users.");
      }
      if (
        input.resource.assigneeAgentId &&
        !agentWithinLowTrustBoundary(boundary, input.actorAgentId, input.resource.assigneeAgentId)
      ) {
        return lowTrustDeny("Assignee agent is outside this low-trust boundary.");
      }
      return null;
    }

    return null;
  }

  function taskBridgeScopeIds(
    scope: TaskBridgeAgentKeyScope,
    singularKey: "projectId" | "parentIssueId",
    pluralKey: "projectIds" | "parentIssueIds",
  ) {
    return [
      ...(typeof scope[singularKey] === "string" ? [scope[singularKey]] : []),
      ...(Array.isArray(scope[pluralKey]) ? scope[pluralKey] : []),
    ].filter((value): value is string => typeof value === "string" && value.length > 0);
  }

  async function parentIssueMatchesTaskBridgeBoundary(
    parentIssueId: string | null | undefined,
    companyId: string,
    allowedParentIssueIds: string[],
  ) {
    if (!parentIssueId || allowedParentIssueIds.length === 0) return false;
    if (allowedParentIssueIds.includes(parentIssueId)) return true;
    for (const rootIssueId of allowedParentIssueIds) {
      if (await issueIdIsDescendantOf(parentIssueId, rootIssueId, companyId)) return true;
    }
    return false;
  }

  async function issueMatchesTaskBridgeCreateBoundary(
    scope: TaskBridgeAgentKeyScope,
    resource: Extract<AuthorizationResource, { type: "issue" }>,
  ) {
    const allowedProjectIds = taskBridgeScopeIds(scope, "projectId", "projectIds");
    const allowedParentIssueIds = taskBridgeScopeIds(scope, "parentIssueId", "parentIssueIds");
    if (resource.projectId && allowedProjectIds.includes(resource.projectId)) return true;
    if (await parentIssueMatchesTaskBridgeBoundary(resource.parentIssueId, resource.companyId, allowedParentIssueIds)) {
      return true;
    }
    if (resource.parentIssueId && allowedProjectIds.length > 0) {
      const parent = await loadIssue(resource.parentIssueId);
      if (parent?.companyId === resource.companyId && parent.projectId && allowedProjectIds.includes(parent.projectId)) {
        return true;
      }
    }
    return false;
  }

  async function issueMatchesTaskBridgeWriteBoundary(input: {
    actorAgentId: string;
    keyId: string;
    resource: Extract<AuthorizationResource, { type: "issue" }>;
  }) {
    const issue = input.resource.issueId ? await loadIssue(input.resource.issueId) : null;
    const assigneeAgentId = issue?.assigneeAgentId ?? input.resource.assigneeAgentId ?? null;
    if (assigneeAgentId === input.actorAgentId) return true;
    const originKind = issue?.originKind ?? input.resource.originKind ?? null;
    const originId = issue?.originId ?? input.resource.originId ?? null;
    return originKind === "task_bridge" && originId === input.keyId;
  }

  async function decideTaskBridgeAccess(input: {
    actorAgentId: string;
    action: AuthorizationAction;
    resource: AuthorizationResource;
    scope: TaskBridgeAgentKeyScope;
    keyId: string;
  }): Promise<AuthorizationDecision | null> {
    const denyBridge = (explanation: string) =>
      deny({
        action: input.action,
        reason: "deny_scope",
        explanation,
      });
    const allowBridge = (explanation: string) =>
      allow({
        action: input.action,
        reason: "allow_explicit_grant",
        explanation,
      });

    if (
      input.action === "company_scope:read" ||
      input.action === "decision_queue:manage" ||
      input.action === "decision_queue:read" ||
      input.action === "decision_triage:manage" ||
      input.action === "agent:read" ||
      input.action === "agent:wake" ||
      input.action === "project:read" ||
      input.action === "project:write_workspace" ||
      input.action === "runtime:manage" ||
      input.action === "secrets:read" ||
      input.action === "secrets:propose"
    ) {
      return denyBridge("Task bridge keys cannot use company-wide, peer-agent, project, runtime, or secret APIs.");
    }

    if (input.action === "tasks:assign") {
      if (input.resource.type !== "issue") {
        return denyBridge("Task bridge assignment requires an issue resource.");
      }
      if (!(await issueMatchesTaskBridgeCreateBoundary(input.scope, input.resource))) {
        return denyBridge("Task bridge key is outside its approved parent or project boundary.");
      }
      if (input.resource.assigneeUserId) {
        return denyBridge("Task bridge keys cannot assign work to users.");
      }
      const allowedAssigneeAgentIds = input.scope.allowedAssigneeAgentIds ?? [];
      if (
        input.resource.assigneeAgentId &&
        input.resource.assigneeAgentId !== input.actorAgentId &&
        !allowedAssigneeAgentIds.includes(input.resource.assigneeAgentId)
      ) {
        return denyBridge("Task bridge key cannot assign work to that agent.");
      }
      return allowBridge("Allowed by task bridge create boundary.");
    }

    if (input.action === "issue:read" || input.action === "issue:comment" || input.action === "issue:mutate") {
      if (input.resource.type !== "issue") {
        return denyBridge("Task bridge issue access requires an issue resource.");
      }
      return await issueMatchesTaskBridgeWriteBoundary({
        actorAgentId: input.actorAgentId,
        keyId: input.keyId,
        resource: input.resource,
      })
        ? allowBridge("Allowed for bridge-created or assigned issue.")
        : denyBridge("Task bridge key can only access assigned or bridge-created issues.");
    }

    return denyBridge("Task bridge key cannot use this API action.");
  }

  function decideSkillTestAccess(input: {
    action: AuthorizationAction;
    resource: AuthorizationResource;
    scope: SkillTestAgentKeyScope;
  }): AuthorizationDecision | null {
    const denySkillTest = (explanation: string) =>
      deny({
        action: input.action,
        reason: "deny_scope",
        explanation,
      });
    const allowSkillTest = (explanation: string) =>
      allow({
        action: input.action,
        reason: "allow_explicit_grant",
        explanation,
      });

    if (
      input.action === "company_scope:read" ||
      input.action === "decision_queue:manage" ||
      input.action === "decision_queue:read" ||
      input.action === "decision_triage:manage" ||
      input.action === "agent:read" ||
      input.action === "agent:wake" ||
      input.action === "project:read" ||
      input.action === "project:write_workspace" ||
      input.action === "runtime:manage" ||
      input.action === "secrets:read" ||
      input.action === "secrets:propose" ||
      input.action === "tasks:assign"
    ) {
      return denySkillTest("Skill-test run tokens cannot use company-wide, peer-agent, project, runtime, secret, or task-create APIs.");
    }

    if (input.action === "issue:read" || input.action === "issue:comment" || input.action === "issue:mutate") {
      if (input.resource.type !== "issue") {
        return denySkillTest("Skill-test issue access requires an issue resource.");
      }
      return input.resource.issueId === input.scope.issueId
        ? allowSkillTest("Allowed for the scoped skill-test issue.")
        : denySkillTest("Skill-test run token can only access its own harness issue.");
    }

    return denySkillTest("Skill-test run token cannot use this API action.");
  }

  async function assignmentTargetIsInCompany(resource: AuthorizationResource) {
    if (resource.type !== "issue") return true;
    if (resource.assigneeAgentId) {
      const target = await loadAgent(resource.assigneeAgentId);
      return Boolean(
        target &&
        target.companyId === resource.companyId &&
        isSimpleAssignableAgentStatus(target.status),
      );
    }
    if (resource.assigneeUserId) {
      return Boolean(await getActiveMembership(resource.companyId, "user", resource.assigneeUserId));
    }
    return true;
  }

  async function assignmentPolicyEffect(resource: AuthorizationResource): Promise<AssignmentPolicyEffect> {
    if (resource.type !== "issue") return { kind: "none" };

    const checks: Array<Promise<AssignmentPolicyEffect>> = [];
    if (resource.assigneeAgentId) {
      checks.push(
        loadAgent(resource.assigneeAgentId).then((agent) =>
          evaluateAuthorizationPolicyForAssignment(
            readPolicyObject(agent?.permissions, "authorizationPolicy"),
            "Target agent",
          ),
        ),
      );
    }
    if (resource.projectId) {
      checks.push(
        loadProjectAuthorizationPolicy(resource.companyId, resource.projectId).then((policy) =>
          evaluateAuthorizationPolicyForAssignment(policy, "Target project"),
        ),
      );
    }
    if (resource.issueId) {
      checks.push(
        loadIssueAuthorizationPolicy(resource.companyId, resource.issueId).then((policy) =>
          evaluateAuthorizationPolicyForAssignment(policy, "Target issue"),
        ),
      );
    }
    if (resource.parentIssueId && resource.parentIssueId !== resource.issueId) {
      checks.push(
        loadIssueAuthorizationPolicy(resource.companyId, resource.parentIssueId).then((policy) =>
          evaluateAuthorizationPolicyForAssignment(policy, "Parent issue"),
        ),
      );
    }
    if (checks.length === 0) return { kind: "none" };

    const effects = await Promise.all(checks);
    return (
      effects.find((effect) => effect.kind === "unknown") ??
      effects.find((effect) => effect.kind === "blocked") ??
      effects.find((effect) => effect.kind === "restricted") ??
      { kind: "none" }
    );
  }

  async function isManagerOf(companyId: string, managerAgentId: string, assigneeAgentId: string) {
    return isAgentInSubtree(db, companyId, managerAgentId, assigneeAgentId);
  }

  function commentAuthorCanGrantIssueMention(input: {
    mentionedAgentId: string;
    issueAssigneeAgentId: string | null;
    authorAgentId: string | null;
    authorUserId: string | null;
    activeAuthorUserIds: Set<string>;
  }) {
    if (input.authorAgentId) {
      if (input.authorAgentId === input.mentionedAgentId) return false;
      return input.issueAssigneeAgentId === input.authorAgentId;
    }
    if (input.authorUserId) {
      return input.activeAuthorUserIds.has(input.authorUserId);
    }
    return false;
  }

  async function agentHasMentionGrantOnIssue(input: {
    action: AuthorizationAction;
    companyId: string;
    issueId: string;
    issueAssigneeAgentId: string | null;
    actorAgentId: string;
  }) {
    const rows = await db
      .select({
        id: issueComments.id,
        body: issueComments.body,
        authorAgentId: issueComments.authorAgentId,
        authorUserId: issueComments.authorUserId,
      })
      .from(issueComments)
      .where(and(
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, input.issueId),
        isNull(issueComments.deletedAt),
        sql`${issueComments.body} LIKE ${"%agent://" + input.actorAgentId + "%"}`,
      ));

    const mentionRows = rows.filter((row) => extractAgentMentionIds(row.body).includes(input.actorAgentId));
    const authorUserIds = [...new Set(mentionRows.flatMap((row) => row.authorUserId ? [row.authorUserId] : []))];
    const activeAuthorUserIds = new Set(
      authorUserIds.length === 0
        ? []
        : await db
          .select({ principalId: companyMemberships.principalId })
          .from(companyMemberships)
          .where(and(
            eq(companyMemberships.companyId, input.companyId),
            eq(companyMemberships.principalType, "user"),
            eq(companyMemberships.status, "active"),
            inArray(companyMemberships.principalId, authorUserIds),
          ))
          .then((memberships) => memberships.map((membership) => membership.principalId)),
    );

    for (const row of mentionRows) {
      const authorCanGrant = commentAuthorCanGrantIssueMention({
        mentionedAgentId: input.actorAgentId,
        issueAssigneeAgentId: input.issueAssigneeAgentId,
        authorAgentId: row.authorAgentId,
        authorUserId: row.authorUserId,
        activeAuthorUserIds,
      });
      if (authorCanGrant) {
        logger.info({
          actorAgentId: input.actorAgentId,
          issueId: input.issueId,
          companyId: input.companyId,
          commentId: row.id,
          grantedAction: input.action,
          grant: "issue_mention_comment",
        }, "authorized issue mention-scoped comment grant");
        return true;
      }
    }
    return false;
  }

  function allowIssueMentionGrant(action: AuthorizationAction): AuthorizationDecision {
    return allow({
      action,
      reason: "allow_issue_mention_grant",
      explanation: "Allowed by a mention-scoped issue comment grant.",
    });
  }

  async function decideBase(input: {
    actor: AuthorizationActor;
    action: AuthorizationAction;
    resource: AuthorizationResource;
    scope?: Record<string, unknown> | null;
    primaryPeerIntent?: "resume";
    taskHandoff?: TaskHandoff;
  }, primaryRuleActor = input.actor, readActor?: AgentAuthorizationRow | null): Promise<AuthorizationDecision> {
    const permissionKey = permissionForAction(input.action);
    const companyId = companyIdForResource(input.resource);
    if (input.action === "project:write_workspace" && (input.resource.type !== "issue" || !input.resource.projectId)) {
      return deny({ action: input.action, reason: "deny_unsupported_action", explanation: "Workspace writes require a source project and task context." });
    }
    const taskAssignmentAction = input.action === "tasks:assign" || input.action === "project:write_workspace";
    const requestedAssignmentPolicy = () => input.action === "project:write_workspace" && input.resource.type === "issue"
      ? loadProjectAuthorizationPolicy(companyId, input.resource.projectId!).then(policy => evaluateAuthorizationPolicyForAssignment(policy, "Target project"))
      : assignmentPolicyEffect(input.resource);

    /**
     * Shared default-open decision for issue write-influence channels.
     *
     * Keep visibility structurally upstream of every standard-trust write so
     * future visibility scoping can be implemented in issue:read without
     * recreating per-action scope checks. The responsible-user ceiling remains
     * in decide(), after this base decision.
     */
    async function decideVisibleIssueWrite(): Promise<AuthorizationDecision> {
      let visibilityResource: AuthorizationResource = input.resource;

      // New-child assignment decisions identify the issue being influenced by
      // parentIssueId. Resolve that parent into the same resource shape used by
      // issue:read so child-create and assign share the visibility hook.
      if (
        input.resource.type === "issue" &&
        !input.resource.issueId &&
        input.resource.parentIssueId
      ) {
        const parent = await loadIssue(input.resource.parentIssueId);
        if (!parent || parent.companyId !== companyId) {
          return deny({
            action: input.action,
            reason: "deny_company_boundary",
            explanation: "The issue write target is not visible in this company.",
          });
        }
        visibilityResource = {
          type: "issue",
          companyId: parent.companyId,
          issueId: parent.id,
          projectId: parent.projectId,
          parentIssueId: parent.parentId,
          assigneeAgentId: parent.assigneeAgentId,
          assigneeUserId: parent.assigneeUserId,
          originKind: parent.originKind,
          originId: parent.originId,
          status: parent.status,
        };
      }

      const visibilityDecision = visibilityResource.type === "issue" && visibilityResource.issueId
        ? await decideBase({
            actor: input.actor,
            action: "issue:read",
            resource: visibilityResource,
            scope: input.scope,
          })
        : await decideBase({
            actor: input.actor,
            action: "company_scope:read",
            resource: { type: "company", companyId },
            scope: input.scope,
          });

      if (!visibilityDecision.allowed) {
        return {
          ...visibilityDecision,
          action: input.action,
          explanation: `Issue write denied because the target is not visible: ${visibilityDecision.explanation}`,
        };
      }

      return allow({
        action: input.action,
        reason: "allow_visible_issue_write",
        explanation: "Allowed by the shared default-open visible-issue write rule.",
      });
    }

    async function decideWithTaskAssignmentGrants(
      principalType: PrincipalType,
      principalId: string,
    ): Promise<AuthorizationDecision> {
      const broadDecision = await decidePrincipalGrant({
        companyId,
        principalType,
        principalId,
        action: input.action,
        permissionKey: "tasks:assign",
        scope: input.scope,
      });
      if (broadDecision.allowed || broadDecision.reason === "deny_missing_membership") return broadDecision;
      const scopedDecision = await decidePrincipalGrant({
        companyId,
        principalType,
        principalId,
        action: input.action,
        permissionKey: "tasks:assign_scope",
        scope: input.scope,
      });
      if (scopedDecision.allowed || broadDecision.reason === "deny_missing_grant") return scopedDecision;
      return broadDecision;
    }

    async function decideWithAgentConfigReadGrant(
      principalType: PrincipalType,
      principalId: string,
    ): Promise<AuthorizationDecision> {
      let denied: AuthorizationDecision | null = null;
      for (const permissionKey of ["agents:read", "agents:configure", "agents:suggest-changes"] as const) {
        const decision = await decidePrincipalGrant({
          companyId,
          principalType,
          principalId,
          action: input.action,
          permissionKey,
          scope: input.scope,
        });
        if (decision.allowed || decision.reason === "deny_missing_membership") return decision;
        if (!denied || decision.reason === "deny_scope") denied = decision;
      }
      return denied!;
    }

    async function decideWithProtectedChangeGrants(
      principalType: PrincipalType,
      principalId: string,
      keys: { direct: PermissionKey; suggest: PermissionKey },
    ): Promise<AuthorizationDecision> {
      const directDecision = await decidePrincipalGrant({
        companyId,
        principalType,
        principalId,
        action: input.action,
        permissionKey: keys.direct,
        scope: input.scope,
      });
      if (directDecision.allowed) {
        return allow({
          action: input.action,
          reason: "allow_direct_change",
          explanation: `Allowed by direct change permission ${keys.direct}.`,
          grant: directDecision.grant,
        });
      }
      if (directDecision.reason === "deny_missing_membership") return directDecision;

      const suggestDecision = await decidePrincipalGrant({
        companyId,
        principalType,
        principalId,
        action: input.action,
        permissionKey: keys.suggest,
        scope: input.scope,
      });
      if (suggestDecision.allowed) {
        if (scopeBoolean(input.scope, "consentedChange")) {
          return allow({
            action: input.action,
            reason: "allow_consented_change",
            explanation: `Allowed by suggest permission ${keys.suggest} after accepted change consent.`,
            grant: suggestDecision.grant,
          });
        }
        return deny({
          action: input.action,
          reason: "deny_missing_consent",
          explanation: `Permission ${keys.suggest} requires accepted change consent before applying this mutation.`,
          grant: suggestDecision.grant,
        });
      }
      if (suggestDecision.reason === "deny_missing_membership") return suggestDecision;
      if (directDecision.reason === "deny_scope") return directDecision;
      if (suggestDecision.reason === "deny_scope") return suggestDecision;

      return deny({
        action: input.action,
        reason: "deny_no_grant",
        explanation: `Missing permission: ${keys.direct} or ${keys.suggest}.`,
      });
    }

    async function denyForAssignmentPolicyIfNeeded(
      policyEffect: AssignmentPolicyEffect,
    ): Promise<AuthorizationDecision | null> {
      if (policyEffect.kind === "none" || policyEffect.kind === "restricted") return null;
      return deny({
        action: input.action,
        reason: "deny_policy_restricted",
        explanation: policyEffect.explanation,
      });
    }

    function denyRestrictedAssignmentPolicy(policyEffect: AssignmentPolicyEffect): AuthorizationDecision {
      return deny({
        action: input.action,
        reason: "deny_policy_restricted",
        explanation:
          policyEffect.kind === "restricted"
            ? policyEffect.explanation
            : "Restrictive authorization policy blocks simple company-wide task assignment.",
      });
    }

    if (input.actor.type === "none") {
      return deny({
        action: input.action,
        reason: "deny_unauthenticated",
        explanation: "Authentication required.",
      });
    }

    if (input.action === "attention:route" && input.actor.type !== "board") {
      return deny({ action: input.action, reason: "deny_unsupported_action",
        explanation: "Only a human routing administrator can reroute another person's request." });
    }

    if ((input.action === "company:delete" || input.action === "company:archive") && input.actor.type !== "board") {
      return deny({ action: input.action, reason: "deny_unsupported_action",
        explanation: "Only a person can archive, restore or delete an organization." });
    }

    if (input.action === "runtime:confirm_owner_stop" && input.actor.type !== "board") {
      return deny({ action: input.action, reason: "deny_unsupported_action",
        explanation: "Only a deployment administrator can confirm a workspace controller has stopped." });
    }

    if (input.actor.type === "board") {
      let taskAssignmentPolicyEffect: AssignmentPolicyEffect | null = null;
      if (input.actor.source === "local_implicit") {
        return allow({
          action: input.action,
          reason: "allow_local_board",
          explanation: "Allowed because the actor is the local user account.",
        });
      }
      // MCP grants always use their explicitly consented company membership,
      // even when the consenting person is an instance administrator.
      // A cloud_tenant actor's computed `isInstanceAdmin` flag is trusted: it
      // can only be set by the attested trusted-header resolver (stack owner +
      // `enableOwnerInstanceAdmin`). The `instance_user_roles` DB lookup stays
      // excluded for cloud_tenant actors, so a stale or hand-inserted
      // instance_admin row left behind by deployments that ran the
      // pre-hardening cloud_tenant path still elevates nothing.
      if (
        !input.actor.ignoreInstanceAdmin && input.actor.source !== "mcp_oauth" &&
        (input.actor.isInstanceAdmin ||
          (input.actor.source !== "cloud_tenant" && await isInstanceAdmin(input.actor.userId)))
      ) {
        return allow({
          action: input.action,
          reason: "allow_instance_admin",
          explanation: "Allowed because the actor is an instance admin.",
        });
      }
      const primaryAgentId = primaryAgentControlTarget(input.action, input.resource);
      if (primaryAgentId) {
        // Ordinary configure grants, self-assignment and self-edits must still pass
        // the person's primary check. Waking oneself is still allowed.
        const actor = input.action === "agent_config:update" || input.action === "agent_instructions:update"
          || (primaryRuleActor.type === "agent" && primaryRuleActor.agentId === primaryAgentId && input.action !== "agent:wake")
          ? input.actor : primaryRuleActor;
        const denial = await decidePrimaryAgentControl({ actor, action: input.action, companyId, agentId: primaryAgentId, taskHandoff: input.taskHandoff });
        if (denial) return denial;
      }
      if (input.action === "attention:route") {
        const membership = await getActiveMembership(companyId, "user", input.actor.userId ?? "");
        if (membership?.membershipRole === "owner" || membership?.membershipRole === "admin") {
          return allow({ action: input.action, reason: "allow_role_default",
            explanation: "Allowed by the active company owner or administrator role." });
        }
        return deny({ action: input.action, reason: "deny_missing_grant",
          explanation: "Only a company owner, company administrator, or instance administrator can reroute another person's request." });
      }
      // Deleting is permanent, so it needs the owner role. Archiving can be undone.
      if (input.action === "company:delete" || input.action === "company:archive") {
        const membership = await getActiveMembership(companyId, "user", input.actor.userId ?? "");
        const deleting = input.action === "company:delete";
        if (membership?.membershipRole === "owner" || (!deleting && membership?.membershipRole === "admin")) {
          return allow({ action: input.action, reason: "allow_role_default",
            explanation: "Allowed by the active company role." });
        }
        return deny({ action: input.action, reason: "deny_missing_grant",
          explanation: deleting
            ? "Only an organization owner can delete this organization."
            : "Only an organization owner or admin can archive or restore this organization." });
      }
      if (input.action === "runtime:confirm_owner_stop") {
        const membership = await getActiveMembership(companyId, "user", input.actor.userId ?? "");
        if (membership?.membershipRole === "owner" || membership?.membershipRole === "admin") {
          return allow({ action: input.action, reason: "allow_role_default",
            explanation: "Allowed by the active company owner or administrator role." });
        }
        return deny({ action: input.action, reason: "deny_missing_grant",
          explanation: "Only a company owner, company administrator, or instance administrator can confirm a workspace controller has stopped." });
      }
      // What instance-admin elevation used to give cloud tenant users is
      // replaced by company-scoped visibility: an active membership in the
      // resource company grants the same read surface a same-company agent
      // gets, and non-viewer members may mutate issues inside their company.
      // Cross-company access stays denied.
      if (input.actor.source === "cloud_tenant" && input.actor.userId) {
        const membership = await getActiveMembership(companyId, "user", input.actor.userId);
        if (membership) {
          if (
            input.action === "agent:read" ||
            input.action === "company_scope:read" ||
            input.action === "decision_queue:read" ||
            input.action === "issue:read" ||
            input.action === "project:read"
          ) {
            return allow({
              action: input.action,
              reason: "allow_company_member",
              explanation: "Allowed by active cloud tenant company membership.",
            });
          }
          if (
            (
              input.action === "issue:comment" ||
              input.action === "issue:mutate" ||
              input.action === "decision_queue:manage" ||
              input.action === "decision_triage:manage"
            ) &&
            membership.membershipRole !== "viewer"
          ) {
            return allow({
              action: input.action,
              reason: "allow_company_member",
              explanation: "Allowed by active cloud tenant company membership.",
            });
          }
        }
      }
      if (!input.actor.userId) {
        return deny({
          action: input.action,
          reason: "deny_unauthenticated",
          explanation: "User id is required.",
        });
      }
      if (isConnectionManagementAction(input.action) && input.resource.type === "connection_management") {
        const membership = await getActiveMembership(companyId, "user", input.actor.userId);
        if (!membership || (!input.resource.readOnly && input.action !== "connections:read" && membership.membershipRole === "viewer")) {
          return deny({ action: input.action, reason: "deny_missing_membership", explanation: "Connection management requires an active, eligible company membership." });
        }
        if (input.resource.readOnly || input.action === "connections:read") {
          return allow({ action: input.action, reason: "allow_company_member", explanation: "Management metadata is visible to active company members, subject to resource visibility." });
        }
        if (input.resource.selfServiceUserId === input.actor.userId &&
            ["connections:read", "connections:configure", "connections:profiles"].includes(input.action)) {
          return allow({ action: input.action, reason: "allow_self", explanation: "Allowed by personal account or connection creator authority." });
        }
        if (input.action === "connections:profiles" && input.resource.selfServiceAgentInstalls) {
          return decidePrincipalGrant({ companyId, principalType: "user", principalId: input.actor.userId,
            action: input.action, permissionKey: "agents:configure", scope: input.scope });
        }
        const userPermission = input.action === "connections:gateway" ? "tools:admin"
          : input.action === "connections:profiles" && input.resource.operation.includes("/delegations") ? "tools:manage_connections"
          : permissionKey!;
        const granted = await decidePrincipalGrant({ companyId, principalType: "user", principalId: input.actor.userId,
          action: input.action, permissionKey: userPermission, scope: input.scope });
        // Existing human setup tests are available to connection managers. The
        // acting agent still needs tools:use and normal execution policy.
        if (!granted.allowed && granted.reason === "deny_missing_grant" && input.action === "connections:test") {
          return decidePrincipalGrant({ companyId, principalType: "user", principalId: input.actor.userId,
            action: input.action, permissionKey: "tools:manage_connections", scope: input.scope });
        }
        if (!granted.allowed && granted.reason === "deny_missing_grant" && input.action === "connections:profiles" &&
            ["owner", "admin"].includes(membership.membershipRole ?? "")) {
          return decidePrincipalGrant({ companyId, principalType: "user", principalId: input.actor.userId,
            action: input.action, permissionKey: "tools:admin", scope: input.scope });
        }
        return granted;
      }
      if (taskAssignmentAction) {
        if (!(await assignmentTargetIsInCompany(input.resource))) {
          return deny({
            action: input.action,
            reason: "deny_company_boundary",
            explanation: "Task assignment target agent is not active in the target company.",
          });
        }
        const policyEffect = await requestedAssignmentPolicy();
        taskAssignmentPolicyEffect = policyEffect;
        const policyDeny = await denyForAssignmentPolicyIfNeeded(policyEffect);
        if (policyDeny) return policyDeny;
        const membership = await getActiveMembership(companyId, "user", input.actor.userId);
        if (policyEffect.kind === "none" && membership && membership.membershipRole !== "viewer") {
          return allow({
            action: input.action,
            reason: "allow_simple_company_member",
            explanation: "Allowed by simple mode company-wide task assignment default.",
          });
        }
      }
      if (input.action === "agent_config:read") {
        return decideWithAgentConfigReadGrant("user", input.actor.userId);
      }
      if (input.action === "agent_config:update" || input.action === "agent_instructions:update") {
        return decideWithProtectedChangeGrants("user", input.actor.userId, {
          direct: "agents:configure",
          suggest: "agents:suggest-changes",
        });
      }
      if (input.action === "skill_config:update") {
        return decideWithProtectedChangeGrants("user", input.actor.userId, {
          direct: "skills:create",
          suggest: "skills:suggest-changes",
        });
      }
      if (!permissionKey) {
        if (input.action === "issue:comment" || input.action === "issue:mutate") {
          if (
            input.resource.type !== "issue" ||
            !input.resource.issueId ||
            typeof input.resource.status !== "string" ||
            input.resource.assigneeAgentId === undefined ||
            input.resource.assigneeUserId === undefined
          ) {
            return deny({
              action: input.action,
              reason: "deny_unsupported_action",
              explanation: `No user permission mapping exists for ${input.action}.`,
            });
          }
          const membership = await getActiveMembership(companyId, "user", input.actor.userId);
          if (membership && membership.membershipRole !== "viewer") {
            return allow({
              action: input.action,
              reason: "allow_simple_company_member",
              explanation: "Allowed by standard same-company board membership issue mutation.",
            });
          }
          if (membership) {
            return deny({
              action: input.action,
              reason: "deny_missing_grant",
              explanation: `Viewer membership does not grant ${input.action}.`,
            });
          }
          return deny({
            action: input.action,
            reason: "deny_missing_membership",
            explanation: "This user is not an active member of this company.",
          });
        }
        if (
          input.action === "agent:read" ||
          input.action === "agent:wake" ||
          input.action === "company_scope:read" ||
          input.action === "decision_queue:manage" ||
          input.action === "decision_queue:read" ||
          input.action === "decision_triage:manage" ||
          input.action === "issue:read" ||
          input.action === "project:read" ||
          input.action === "runtime:manage" ||
          input.action === "secrets:read" ||
          input.action === "secrets:propose"
        ) {
          const membership = await getActiveMembership(companyId, "user", input.actor.userId);
          // Mirroring the tasks:assign carve-out above, viewers keep the
          // read-only visibility actions but not the privileged ones.
          const requiresNonViewer =
            input.action === "agent:wake" ||
            input.action === "runtime:manage" ||
            input.action === "secrets:read" ||
            input.action === "decision_queue:manage" ||
            input.action === "decision_triage:manage";
          if (membership && (!requiresNonViewer || membership.membershipRole !== "viewer")) {
            return allow({
              action: input.action,
              reason: "allow_simple_company_member",
              explanation: "Allowed by standard same-company board membership visibility.",
            });
          }
          if (membership) {
            return deny({
              action: input.action,
              reason: "deny_missing_grant",
              explanation: `Viewer membership does not grant ${input.action}.`,
            });
          }
          return deny({
            action: input.action,
            reason: "deny_missing_membership",
            explanation: "This user is not an active member of this company.",
          });
        }
        return deny({
          action: input.action,
          reason: "deny_unsupported_action",
          explanation: `No user permission mapping exists for ${input.action}.`,
        });
      }
      if (taskAssignmentAction) {
        const grantDecision = await decideWithTaskAssignmentGrants("user", input.actor.userId);
        if (grantDecision.allowed) return grantDecision;
        const policyEffect = taskAssignmentPolicyEffect ?? await requestedAssignmentPolicy();
        if (policyEffect.kind === "restricted") return denyRestrictedAssignmentPolicy(policyEffect);
        return grantDecision;
      }
      return decidePrincipalGrant({
        companyId,
        principalType: "user",
        principalId: input.actor.userId,
        action: input.action,
        permissionKey,
        scope: input.scope,
      });
    }

    const actorAgentId = input.actor.agentId ?? null;
    if (!actorAgentId) {
      return deny({
        action: input.action,
        reason: "deny_unauthenticated",
        explanation: "Agent authentication required.",
      });
    }
    if (input.actor.companyId !== companyId) {
      return deny({
        action: input.action,
        reason: "deny_company_boundary",
        explanation: "Agent key cannot access another company.",
      });
    }

    const actorAgent = readActor === undefined ? await loadAgent(actorAgentId, input.actor) : readActor;
    if (!actorAgent || actorAgent.companyId !== companyId) {
      return deny({
        action: input.action,
        reason: "deny_company_boundary",
        explanation: "Actor agent was not found in the target company.",
      });
    }

    // Waking a different agent used to be self-only, including for unattended workers.
    if (input.action === "agent:wake" && input.resource.type === "agent" && input.resource.agentId !== actorAgentId
        && !await agentPeerAccess(db, input.actor, companyId, "contact")) {
      return deny({ action: input.action, reason: "deny_scope", explanation: "Only a primary agent may wake a peer." });
    }
    if (
      input.resource.type === "issue" &&
      (input.action === "issue:read" ||
        input.action === "issue:comment" ||
        input.action === "issue:mutate" ||
        input.action === "tasks:assign")
    ) {
      const targetIssueId = input.resource.issueId ?? input.resource.parentIssueId ?? null;
      const targetIssue = targetIssueId ? await loadIssue(targetIssueId) : null;
      if (targetIssue && targetIssue.companyId === companyId && isLowTrustQuarantined(targetIssue.sourceTrust)) {
        const actorRun = await loadRunPolicy(input.actor.runId, companyId, actorAgent.id, input.actor);
        const actorOnlyTrust = resolveCoreTrustPreset({
          companyId,
          agent: actorAgent,
          run: actorRun,
        });
        if (!isActorLowTrustFromCoreResolution(actorOnlyTrust)) {
          const boundRunIssueId = input.actor.runId
            ? await loadRunIssueId(input.actor.runId, companyId, actorAgent.id)
            : null;
          const isBoundActiveRun =
            Boolean(input.actor.runId) &&
            targetIssue.assigneeAgentId === actorAgent.id &&
            (targetIssue.executionRunId === input.actor.runId ||
              targetIssue.checkoutRunId === input.actor.runId ||
              (boundRunIssueId === targetIssue.id &&
                resolveCoreTrustPreset({
                  companyId,
                  issue: { companyId: targetIssue.companyId, executionPolicy: targetIssue.executionPolicy },
                }).kind === "low_trust_review"));
          if (!isBoundActiveRun) {
            return deny({
              action: input.action,
              reason: "deny_low_trust_quarantined",
              explanation:
                "This task is quarantined low-trust output and is hidden from standard agents until a human promotes it.",
            });
          }
        }
      }
    }

    if (isConnectionManagementAction(input.action) &&
        (input.actor.keyScope?.kind === "skill_test" || input.actor.keyScope?.kind === "task_bridge")) {
      return deny({ action: input.action, reason: "deny_scope", explanation: "Scoped test and task bridge credentials cannot administer connections." });
    }

    if (input.actor.keyScope?.kind === "skill_test") {
      const skillTestDecision = decideSkillTestAccess({
        action: input.action,
        resource: input.resource,
        scope: input.actor.keyScope,
      });
      if (skillTestDecision) return skillTestDecision;
    }

    if (input.actor.keyScope?.kind === "task_bridge") {
      const keyId = input.actor.keyId ?? null;
      if (!keyId) {
        return deny({
          action: input.action,
          reason: "deny_scope",
          explanation: "Task bridge key context is missing.",
        });
      }
      const taskBridgeDecision = await decideTaskBridgeAccess({
        actorAgentId,
        action: input.action,
        resource: input.resource,
        scope: input.actor.keyScope,
        keyId,
      });
      if (taskBridgeDecision) return taskBridgeDecision;
    }

    if (input.action === "run_slots:manage" && (agentPermissionsAreLowTrust(companyId, actorAgent.permissions)
        || (input.actor.keyScope && input.actor.keyScope.kind !== "standard")
        || ["pending_approval", "terminated", "paused"].includes(actorAgent.status))) {
      return deny({ action: input.action, reason: "deny_policy_restricted", explanation: "Run slots require an active standard-trust agent." });
    }
    const trustResolution = await resolveActorTrust({
      action: input.action,
      actorAgent,
      actor: input.actor,
      companyId,
      resource: input.resource,
    });
    const directParentReportTarget =
      input.action === "issue:comment" &&
      await isDirectParentReportTarget({
        actor: input.actor,
        actorAgentId,
        companyId,
        resource: input.resource,
      });
    const lowTrustDecision = await decideLowTrustAccess({
      actorAgentId,
      actor: input.actor,
      action: input.action,
      resource: input.resource,
      resolution: trustResolution,
      directParentReportTarget,
    });
    if (lowTrustDecision) {
      if (!lowTrustDecision.allowed) return lowTrustDecision;
      if (
        input.action === "agent:read" ||
        input.action === "agent:wake" ||
        input.action === "company_scope:read" ||
        input.action === "decision_queue:read" ||
        input.action === "issue:comment" ||
        input.action === "issue:read" ||
        input.action === "project:read" ||
        input.action === "runtime:manage" ||
        input.action === "secrets:read" ||
        input.action === "secrets:propose"
      ) {
        return lowTrustDecision;
      }
    }

    const visibleIssueWriteDecision =
      trustResolution.kind === "standard" &&
      (input.action === "issue:comment" || input.action === "issue:mutate")
        ? await decideVisibleIssueWrite()
        : null;
    if (visibleIssueWriteDecision && !visibleIssueWriteDecision.allowed) {
      return visibleIssueWriteDecision;
    }

    if (
      trustResolution.kind === "standard" &&
      input.action === "issue:comment" &&
      directParentReportTarget
    ) {
      return allow({
        action: input.action,
        reason: "allow_direct_parent_report",
        explanation: "Allowed because the target is the current run issue's direct parent under the standard trust preset.",
      });
    }


    if (input.action === "inbox:read") {
      // Read only. A grantable permission, decided like inbox:manage's grant: an agent holding an
      // inbox:read grant may read the inbox of every active member the grant's scope covers (an
      // unscoped grant covers every member). There is no default-allow rule here; the default is
      // written as data, by granting the permission. Low-trust runs are denied above. The agent must be
      // eligible to run at the moment of the read (a paused agent keeps its grant but cannot read): the
      // status is checked beside the memberships below, so a writer that re-activates a membership or
      // resumes an agent without clearing the grant still fails closed.
      const targetUserId = typeof input.scope?.userId === "string" ? input.scope.userId.trim() : "";
      if (!targetUserId) {
        return deny({
          action: input.action,
          reason: "inbox_target_user_unresolved",
          explanation: "Inbox target user could not be resolved from the request.",
        });
      }
      const targetMembership = await getActiveMembership(companyId, "user", targetUserId);
      if (!targetMembership) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "The person whose inbox was requested is not an active member of this company.",
        });
      }
      const readerMembership = await getActiveMembership(companyId, "agent", actorAgentId);
      if (!readerMembership) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "This agent is not an active member of this company.",
        });
      }
      if (!isAgentStatusInvokable(actorAgent.status)) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "Actor agent is not active in the target company.",
        });
      }
      const readGrant = await findGrant(companyId, "agent", actorAgentId, INBOX_READ_PERMISSION);
      // Only an explicitly unscoped grant covers every member. Any scope must be exactly { userId } of the
      // requested member; an unknown, blank or extra key never means "no limit" for this key.
      const readScope = readGrant ? parseInboxReadScope(readGrant.scope) : null;
      if (readGrant && readScope && (readScope.kind === "everyone" || (readScope.kind === "user" && readScope.userId === targetUserId))) {
        return allow({
          action: input.action,
          reason: "allow_explicit_grant",
          explanation: "Allowed by explicit grant inbox:read.",
          grant: { principalType: "agent", principalId: actorAgentId, permissionKey: "inbox:read", scope: readGrant.scope ?? null },
        });
      }
      // The person's own switch, only where no grant allows the read (a grant keeps its own reason, switch on or off):
      // their current primary agent may read their Inbox in a live run that their own chat message started (origin A),
      // decided at each read. No grant row stands for it. Their inbox agent policy still refuses it, even where a grant
      // would override it. Outside such a run the read is decided as without the switch.
      if (await ownerSwitchAllowsInboxRead(db, companyId, targetUserId, actorAgentId, actorAgent.permissions, input.actor)) {
        return allow({
          action: input.action,
          reason: "allow_owner_switch",
          explanation: "Allowed by the person's own switch: their primary agent may read their Inbox in the turn their own chat message started.",
        });
      }
      if (!readGrant || !readScope) {
        return deny({ action: input.action, reason: "deny_missing_grant", explanation: "Missing permission: inbox:read." });
      }
      return deny({
        action: input.action,
        reason: "deny_scope",
        explanation: readScope.kind === "malformed"
          ? "This agent's inbox:read grant has a scope that cannot be read, so it covers nobody."
          : "Permission inbox:read does not cover the requested user.",
      });
    }

    if (input.action === "inbox:manage") {
      if (!isSimpleAssignableAgentStatus(actorAgent.status)) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "Actor agent is not active in the target company.",
        });
      }
      const responsibleUserId = input.actor.onBehalfOfUserId?.trim() || null;
      const explicitTargetUserId = typeof input.scope?.userId === "string"
        ? input.scope.userId.trim() || null
        : null;
      const targetUserId = explicitTargetUserId ?? responsibleUserId;
      if (!targetUserId) {
        return deny({
          action: input.action,
          reason: "inbox_target_user_unresolved",
          explanation: "Inbox target user could not be resolved from the request or responsible-user context.",
        });
      }

      const targetSnapshot = await getResponsibleUserSnapshot({
        actor: input.actor,
        companyId,
        userId: targetUserId,
      });
      if (!targetSnapshot.userExists || !targetSnapshot.activeMembership) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "The person whose inbox was requested is not an active member of this company.",
        });
      }

      const policy = await db
        .select({
          mode: userInboxAgentPolicies.mode,
          allowedAgentIds: userInboxAgentPolicies.allowedAgentIds,
        })
        .from(userInboxAgentPolicies)
        .where(
          and(
            eq(userInboxAgentPolicies.companyId, companyId),
            eq(userInboxAgentPolicies.userId, targetUserId),
          ),
        )
        .then((rows) => rows[0] ?? null);

      if (targetUserId !== responsibleUserId) {
        // A scoped grant remains an administrative override, including over a
        // disabled user policy. Otherwise, a materialized target-user policy is
        // explicit consent for agents selected in the profile control. The
        // implicit default-open policy remains responsible-user-only so an
        // absent row never becomes a company-wide cross-user grant.
        const grant = await findGrant(companyId, "agent", actorAgentId, "inbox:manage");
        if (grant && grant.scope?.responsibleUserOnly !== true &&
            (await scopeAllows(db, companyId, grant.scope, { userId: targetUserId }))) {
          return allow({
            action: input.action,
            reason: "allow_explicit_grant",
            explanation: "Allowed by explicit grant inbox:manage.",
            inboxPolicyMode: "grant_override",
            grant: {
              principalType: "agent",
              principalId: actorAgentId,
              permissionKey: "inbox:manage",
              scope: grant.scope ?? null,
            },
          });
        }

        if (policy?.mode === "disabled") {
          return deny({
            action: input.action,
            reason: "inbox_management_disabled",
            explanation: "This person has turned off agent management of their inbox.",
          });
        }
        if (policy?.mode === "allowlist" && !policy.allowedAgentIds.includes(actorAgentId)) {
          return deny({
            action: input.action,
            reason: "inbox_agent_not_allowed",
            explanation: "This agent is not on the list of agents this person allows to manage their inbox.",
          });
        }
        if (policy?.mode === "open" || policy?.mode === "allowlist") {
          return allow({
            action: input.action,
            reason: "allow_user_inbox_policy",
            inboxPolicyMode: policy.mode,
            explanation: policy.mode === "allowlist"
              ? "Allowed by the target user's inbox agent allowlist."
              : "Allowed by the target user's saved open inbox policy.",
          });
        }

        if (grant) {
          return deny({
            action: input.action,
            reason: "deny_scope",
            explanation: "Permission inbox:manage does not cover the requested user.",
            grant: {
              principalType: "agent",
              principalId: actorAgentId,
              permissionKey: "inbox:manage",
              scope: grant.scope ?? null,
            },
          });
        }
        return deny({
          action: input.action,
          reason: "deny_missing_grant",
          explanation: "Missing permission: inbox:manage.",
        });
      }

      if (policy?.mode === "disabled") {
        return deny({
          action: input.action,
          reason: "inbox_management_disabled",
          explanation: "This person has turned off agent management of their inbox.",
        });
      }
      if (policy?.mode === "allowlist" && !policy.allowedAgentIds.includes(actorAgentId)) {
        return deny({
          action: input.action,
          reason: "inbox_agent_not_allowed",
          explanation: "This agent is not on the list of agents this person allows to manage their inbox.",
        });
      }

      return allow({
        action: input.action,
        reason: "allow_self",
        inboxPolicyMode: policy?.mode ?? "open",
        explanation: policy?.mode === "allowlist"
          ? "Allowed by the responsible user's inbox agent allowlist."
          : "Allowed by the responsible user's default-open inbox policy.",
      });
    }

    if (
      input.action === "agent:read" ||
      input.action === "company_scope:read" ||
      input.action === "decision_queue:read" ||
      input.action === "issue:read" ||
      input.action === "project:read" ||
      input.action === "runtime:manage" ||
      input.action === "secrets:read" ||
      input.action === "secrets:propose"
    ) {
      return allow({
        action: input.action,
        reason: "allow_company_agent",
        explanation: "Allowed by standard same-company agent visibility.",
      });
    }

    if (input.action === "decision_queue:manage" || input.action === "decision_triage:manage") {
      if (!isSimpleAssignableAgentStatus(actorAgent.status)) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "Actor agent is not active in the target company.",
        });
      }
      return allow({
        action: input.action,
        reason: "allow_company_agent",
        explanation: "Allowed for an active standard-scope company agent.",
      });
    }

    if (input.action === "agent:wake" && input.resource.type === "agent" && input.resource.agentId) {
      if (input.resource.agentId === actorAgentId) {
        return allow({ action: input.action, reason: "allow_self", explanation: "Allowed because the actor is waking itself." });
      }
      const target = await loadAgent(input.resource.agentId);
      if (target?.companyId === companyId && isSimpleAssignableAgentStatus(actorAgent.status)) {
        return allow({ action: input.action, reason: "allow_company_agent", explanation: "Primary agents may wake peers in the same company." });
      }
    }

    if (taskAssignmentAction) {
      if (!isSimpleAssignableAgentStatus(actorAgent.status)) {
        return deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "Actor agent is not active for simple mode task assignment.",
        });
      }
      if (!(await assignmentTargetIsInCompany(input.resource))) {
        return deny({
          action: input.action,
          reason: "deny_company_boundary",
          explanation: "Task assignment target agent is not active in the target company.",
        });
      }
      const policyEffect = await requestedAssignmentPolicy();
      const policyDeny = await denyForAssignmentPolicyIfNeeded(policyEffect);
      if (policyDeny) return policyDeny;
      if (policyEffect.kind === "restricted") {
        const grantDecision = await decideWithTaskAssignmentGrants("agent", actorAgentId);
        if (grantDecision.allowed) return grantDecision;
        return denyRestrictedAssignmentPolicy(policyEffect);
      }
      if (trustResolution.kind === "standard") return decideVisibleIssueWrite();
      return allow({
        action: input.action,
        reason: "allow_simple_company_member",
        explanation: "Allowed by the existing bounded task assignment rule.",
      });
    }

    if (input.action === "issue:comment" || input.action === "issue:mutate") {
      const resource = input.resource.type === "issue" ? input.resource : null;
      if (resource?.assigneeAgentId === actorAgentId) {
        return allow({
          action: input.action,
          reason: "allow_self",
          explanation: "Allowed because the actor owns the assigned issue.",
        });
      }
      if (!resource?.assigneeAgentId) {
        return allow({
          action: input.action,
          reason: "allow_company_agent",
          explanation: "Allowed because the issue has no agent assignee.",
        });
      }
      if (
        input.action === "issue:comment" &&
        resource?.issueId &&
        await agentHasMentionGrantOnIssue({
          action: input.action,
          companyId,
          issueId: resource.issueId,
          issueAssigneeAgentId: resource.assigneeAgentId ?? null,
          actorAgentId,
        })
      ) {
        return allowIssueMentionGrant(input.action);
      }
      if (visibleIssueWriteDecision) return visibleIssueWriteDecision;
    }
    // Only peer management, after the agent, scope and trust checks. This is not an
    // instance-admin identity and grants no access to secrets or company settings.
    if (input.resource.type === "agent" && input.resource.agentId && isSimpleAssignableAgentStatus(actorAgent.status)
        && (input.action === "agent_config:read" || input.action === "agent_config:update"
          || input.action === "agent_instructions:update" || input.action === "skill_config:update")
        && await canManagePrimaryPeer(db, input.actor, { companyId, id: input.resource.agentId })) {
      // Only the dedicated handlers name these operations. Other configuration
      // requests need the ordinary grants below, never the peer exception.
      const operation = input.scope?.primaryPeerOperation;
      // Saving skills or binding instructions can normalize legacy ACPX Codex to
      // native Codex and clear the peer's sessions. A migration needs ordinary grants.
      const writesAdapter = input.action === "agent_instructions:update" || operation === "instructions" || operation === "skills";
      const [migration] = writesAdapter ? await db.select({ id: agents.id }).from(agents).where(and(
        eq(agents.companyId, companyId), eq(agents.id, input.resource.agentId), eq(agents.adapterType, "paperclip_runner"),
        sql`${agents.adapterConfig}->>'provider' = 'acpx' and ${agents.adapterConfig}->>'acpxAgent' = 'codex'`,
      )).limit(1) : [];
      if (!migration && (input.action !== "agent_config:update" || operation === "profile" || operation === "instructions"
          || operation === "skills" || operation === "pause" || input.primaryPeerIntent === "resume")) {
        return allow({ action: input.action, reason: "allow_primary_peer_management", explanation: "An owner's primary agent may manage a peer primary agent." });
      }
    }

    if (
      input.action === "agent_config:update" &&
      input.resource.type === "agent" &&
      input.resource.agentId === actorAgentId &&
      !scopeBoolean(input.scope, "requiresChangeGrant")
    ) {
      return allow({
        action: input.action,
        reason: "allow_self",
        explanation: "Allowed because the actor is updating its own agent configuration.",
      });
    }

    if (input.action === "agent_config:read") {
      if (input.resource.type === "agent" && input.resource.agentId === actorAgentId) {
        return allow({
          action: input.action,
          reason: "allow_self",
          explanation: "Allowed because the actor is reading its own agent configuration.",
        });
      }
      return decideWithAgentConfigReadGrant("agent", actorAgentId);
    }

    if (input.action === "agent_instructions:update") {
      if (!isSimpleAssignableAgentStatus(actorAgent.status) || !input.actor.onBehalfOfUserId) {
        return deny({ action: input.action, reason: "deny_missing_membership", explanation: "Instruction edits require an active agent and a responsible user." });
      }
      // Explicit configure/suggest restrictions still govern content changes.
      // Only self edits may fall back to the responsible user's target access.
      const restricted = await decideWithProtectedChangeGrants("agent", actorAgentId, {
        direct: "agents:configure", suggest: "agents:suggest-changes",
      });
      if (restricted.reason !== "deny_no_grant" || input.resource.type !== "agent" || input.resource.agentId !== actorAgentId) return restricted;
      return allow({ action: input.action, reason: "allow_self", explanation: "Own instruction content edit, subject to the responsible user's target edit access." });
    }

    if (input.action === "agent_config:update") {
      return decideWithProtectedChangeGrants("agent", actorAgentId, {
        direct: "agents:configure",
        suggest: "agents:suggest-changes",
      });
    }

    if (input.action === "skill_config:update") {
      return decideWithProtectedChangeGrants("agent", actorAgentId, {
        direct: "skills:create",
        suggest: "skills:suggest-changes",
      });
    }

    if (permissionKey) {
      const grantDecision = await decidePrincipalGrant({
        companyId,
        principalType: "agent",
        principalId: actorAgentId,
        action: input.action,
        permissionKey,
        scope: input.scope,
      });
      if (grantDecision.allowed) return grantDecision;
    }

    if (input.action === "agents:create" && canCreateAgentsLegacy(actorAgent)) {
      return allow({
        action: input.action,
        reason: "allow_legacy_agent_creator",
        explanation: "Allowed by legacy agent creator authority.",
      });
    }

    // Active-checkout management deliberately does not ride on
    // canCreateAgents: that flag is default-on for standard-trust agents, and
    // coupling would let any peer write over another agent's checked-out
    // issue. CEOs, explicit grants, and the manager chain remain the paths.
    if (input.action === "tasks:manage_active_checkouts" && actorAgent.role === "ceo") {
      return allow({
        action: input.action,
        reason: "allow_legacy_agent_creator",
        explanation: "Allowed by legacy agent creator authority.",
      });
    }

    if (
      input.action === "tasks:manage_active_checkouts" &&
      input.resource.type === "issue" &&
      input.resource.assigneeAgentId &&
      await isManagerOf(companyId, actorAgentId, input.resource.assigneeAgentId)
    ) {
      return allow({
        action: input.action,
        reason: "allow_manager_chain",
        explanation: "Allowed because the actor manages the issue assignee in the reporting chain.",
      });
    }

    return deny({
      action: input.action,
      reason: "deny_missing_grant",
      explanation: permissionKey
        ? `Missing permission: ${permissionKey}.`
        : `No agent permission mapping exists for ${input.action}.`,
    });
  }

  async function applyResponsibleUserIntersection(
    input: {
      taskHandoff?: TaskHandoff;
      actor: AuthorizationActor;
      action: AuthorizationAction;
      resource: AuthorizationResource;
      scope?: Record<string, unknown> | null;
    },
    agentDecision: AuthorizationDecision,
  ): Promise<AuthorizationDecision> {
    const responsibleUserId = input.actor.onBehalfOfUserId?.trim();
    const handoffTarget = input.taskHandoff && input.action === "tasks:assign" && input.resource.type === "issue"
      ? input.resource.assigneeAgentId : null;
    // Runs without a person use the agent's grants, subject to the main-agent handover rule.
    if (handoffTarget && input.actor.type === "agent" && !responsibleUserId && agentDecision.allowed) {
      return await decidePrimaryAgentControl({ actor: input.actor, action: input.action, companyId: input.resource.companyId,
        agentId: handoffTarget, taskHandoff: input.taskHandoff }) ?? agentDecision;
    }
    if (input.actor.type === "agent" && isConnectionManagementAction(input.action) && !responsibleUserId) {
      return deny({ action: input.action, reason: "deny_missing_membership", code: "RESPONSIBLE_USER_UNAVAILABLE",
        explanation: "Connection management requires an authenticated responsible user." });
    }
    if (
      input.actor.type !== "agent" ||
      input.action === "inbox:manage" ||
      input.action === "inbox:read" ||
      !responsibleUserId ||
      !agentDecision.allowed
    ) {
      return agentDecision;
    }

    const companyId = companyIdForResource(input.resource);
    const snapshot = isConnectionManagementAction(input.action)
      ? await loadResponsibleUserSnapshot(companyId, responsibleUserId)
      : await getResponsibleUserSnapshot({ actor: input.actor, companyId, userId: responsibleUserId });
    const denyCode: AuthorizationDecision["code"] =
      snapshot.userExists && snapshot.activeMembership
        ? "RESPONSIBLE_USER_UNAUTHORIZED"
        : "RESPONSIBLE_USER_UNAVAILABLE";

    if (agentDecision.reason === "allow_primary_peer_management" && input.resource.type === "agent"
        && (input.action === "agent_config:read" || input.action === "agent_config:update"
          || input.action === "agent_instructions:update" || input.action === "skill_config:update")
        && snapshot.userExists && snapshot.activeMembership && snapshot.activeMembership.membershipRole !== "viewer") {
      return agentDecision;
    }

    // The instance admin delegated to this agent, not to the people whose tasks it runs. As for an agent's
    // direct skill grant, a responsible user must still be active and not a viewer.
    if (input.action === "run_slots:manage" && agentDecision.reason === "allow_explicit_grant" &&
        snapshot.activeMembership && snapshot.activeMembership.membershipRole !== "viewer") return agentDecision;

    if (
      activeResponsibleUserCanAuthorizeAgentGrantedSkillChange(
        input.action,
        snapshot.activeMembership,
        agentDecision,
        input.actor.agentId,
      )
    ) {
      // Skill mutations are governed by the agent's explicit skill-change
      // grant. The responsible-user intersection still requires an active
      // non-viewer user, but does not require duplicating that grant on the
      // responsible user's board account for standard heartbeat JWTs.
      return agentDecision;
    }

    const userDecision = snapshot.userExists && snapshot.activeMembership
      ? await decideBase({
          ...input,
          actor: {
            type: "board",
            userId: responsibleUserId,
            companyIds: [companyId],
            memberships: [snapshot.activeMembership],
            isInstanceAdmin: false,
            ignoreInstanceAdmin: true,
            source: "session",
          },
        }, input.actor) // Check the person's permissions without mistaking an agent operation for a board click.
      : deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "The person this agent acts for is no longer an active member of this company.",
        });

    if (
      !userDecision.allowed &&
      userDecision.reason === "deny_unsupported_action" &&
      activeResponsibleUserCanAuthorizeIssueAction(input.action, snapshot.activeMembership)
    ) {
      return agentDecision;
    }

    if (userDecision.allowed) return agentDecision;

    const denied = deny({
      action: input.action,
      reason: userDecision.reason,
      code: denyCode,
      explanation:
        denyCode === "RESPONSIBLE_USER_UNAVAILABLE"
          ? "The person this agent acts for is no longer an active member of this company."
          : plainDelegatedUserDenial("The person this agent acts for", userDecision, input.action),
      grant: userDecision.grant,
    });

    logger.warn({
      authzMode: responsibleUserAuthzShadowMode() ? "shadow" : "enforce",
      code: denied.code,
      reason: userDecision.reason,
      action: input.action,
      resourceType: input.resource.type,
      companyId,
      actorAgentId: input.actor.agentId ?? null,
      responsibleUserId,
    }, "responsible-user authorization intersection denied");

    // Shadow mode only logs a denial, but never for another person's primary agent: that rule always holds.
    const alwaysEnforced = input.action === "agent_instructions:update" || input.action === "run_slots:manage" || isConnectionManagementAction(input.action)
      || userDecision.reason === "deny_primary_agent_owner"
      || (handoffTarget && responsibleUserAuthzShadowMode() && await decidePrimaryAgentControl({ actor: input.actor,
        action: input.action, companyId, agentId: handoffTarget, taskHandoff: input.taskHandoff }) !== null);
    return !alwaysEnforced && responsibleUserAuthzShadowMode() ? agentDecision : denied;
  }

  async function applyAuthorizingUserIntersection(
    input: {
      actor: AuthorizationActor;
      action: AuthorizationAction;
      resource: AuthorizationResource;
      scope?: Record<string, unknown> | null;
    },
    agentDecision: AuthorizationDecision,
  ): Promise<AuthorizationDecision> {
    const authorizingUserId = input.actor.authorizingUserId?.trim();
    if (input.actor.type !== "agent" || !authorizingUserId || !agentDecision.allowed) return agentDecision;

    const companyId = companyIdForResource(input.resource);
    // External authority always uses current membership, without the request's
    // responsible-user memo or rollout exceptions for agent-owned grants. A
    // batch of read decisions reads that membership from the database once.
    const snapshot = await batchRead(`responsible:${companyId}:${authorizingUserId}`,
      () => loadResponsibleUserSnapshot(companyId, authorizingUserId));
    const userDecision = snapshot.userExists && snapshot.activeMembership
      ? await decideBase({
          ...input,
          actor: { type: "board", userId: authorizingUserId, ignoreInstanceAdmin: true, source: "session" },
        })
      : deny({
          action: input.action,
          reason: "deny_missing_membership",
          explanation: "The authorizing user is not an active company member.",
        });
    if (userDecision.allowed) return agentDecision;

    return deny({
      action: input.action,
      reason: userDecision.reason,
      explanation: plainDelegatedUserDenial("The person who authorized this agent", userDecision, input.action),
      grant: userDecision.grant,
    });
  }

  async function decide(input: {
    actor: AuthorizationActor;
    action: AuthorizationAction;
    resource: AuthorizationResource;
    scope?: Record<string, unknown> | null;
    /** Internal to the resume handler. Never part of the caller's permission scope. */
    primaryPeerIntent?: "resume";
    taskHandoff?: TaskHandoff;
  }, options?: { interactionPolicy: "defer_to_mutation" }): Promise<AuthorizationDecision> {
    if (!readSnapshot) {
      const ephemeralSnapshot: ReadAuthorizationSnapshot = {
        issues: new Map(), projects: new Map(), agents: new Map(), runs: new Map(), memo: new Map(),
      };
      return createAuthorizationService(db, ephemeralSnapshot).decide(input, options);
    }
    // Read the current primary binding in the same statement as the actor. Share the
    // result only within this batch, not across requests or with a delegated user.
    const readActorId = input.action === "issue:read" || input.action === "project:read"
      ? ownerPrimaryCandidate(input.actor, input.resource.companyId) : null;
    const { agentDecision, readActor } = await measureWorkspaceAuthorization("authorization.base", async () => {
      const readActor = readActorId ? await batchRead(readActorKey(readActorId), async () => {
        const rows = supportsPreparedStatements(db)
          ? await authorizationLoadReadActorStatement(db).execute({ agentId: readActorId })
          : await db.select({ ...agentFields, ownerPrimary }).from(agents).where(eq(agents.id, readActorId));
        return rows[0] ?? null;
      }) : undefined;
      return { agentDecision: await decideBase(input, input.actor, readActor), readActor };
    });
    const responsibleDecision = await measureWorkspaceAuthorization("authorization.responsible_user", () => applyResponsibleUserIntersection(input, agentDecision));
    const intersectedDecision = await measureWorkspaceAuthorization("authorization.authorizing_user", () => applyAuthorizingUserIntersection(input, responsibleDecision));
    const interactionActorId = currentPluginInteractionOrigin()?.agentId
      ?? (input.actor.type === "agent" ? input.actor.agentId : undefined);
    if (intersectedDecision.allowed && interactionActorId && options?.interactionPolicy !== "defer_to_mutation") {
      const operation: AgentInteractionOperation | null = input.action === "tasks:assign" && input.resource.type === "issue" ? "assign"
        : input.action === "issue:comment" && input.resource.type === "issue" ? "comment"
        : (input.action === "issue:mutate" || input.action === "project:write_workspace") && input.resource.type === "issue" ? "edit"
        : input.action === "agent_config:update" || input.action === "agent_instructions:update" ? "configure"
        : null;
      if (operation) {
        const resource = input.resource;
        const denial = await agentInteractionDenial(db, {
          companyId: resource.companyId, actorAgentId: interactionActorId, operation,
          ...(resource.type === "issue" ? {
            issueId: resource.issueId, parentIssueId: operation === "assign" && !resource.issueId ? resource.parentIssueId : undefined,
            targetAgentId: operation === "assign" ? resource.assigneeAgentId : undefined,
            assigneeUserId: operation === "assign" ? resource.assigneeUserId : undefined,
          } : resource.type === "agent" ? { targetAgentId: resource.agentId } : {}),
        });
        if (denial) return { allowed: false, action: input.action, reason: "deny_agent_interaction",
          code: denial.code, interactionDenial: denial,
          explanation: `Agent interaction is disabled by ${denial.permission}. A human permission manager can change this setting.` };
      }
    }
    // The privacy layer is last: keep all earlier authorization and interaction decisions.
    // Fork: the owner rule ends here, except for the thread of a person's primary agent link, which goes on to the ordinary checks.
    if (intersectedDecision.allowed && readActor?.ownerPrimary === true) {
      const task = input.action === "issue:read" && input.resource.type === "issue" ? input.resource : null;
      if (!task?.issueId || (task.originKind !== undefined && ownerRuleCoversTask(task))) return intersectedDecision;
      // The caller named no kind: the stored task of this company says it. Without one the ordinary checks decide.
      const retained = readSnapshot?.issues.get(task.issueId);
      const [stored] = task.originKind !== undefined ? [] : retained?.companyId === task.companyId ? [retained]
        : await db.select({ originKind: issues.originKind }).from(issues)
          .where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.issueId))).limit(1);
      if (stored && ownerRuleCoversTask(stored)) return intersectedDecision;
    }
    if (
      input.action === "project:read"
      && input.resource.type === "project"
      && input.resource.projectId
      && intersectedDecision.allowed
      && intersectedDecision.reason !== "allow_instance_admin"
      && intersectedDecision.reason !== "allow_local_board"
      && (input.actor.authorizingUserId || issuePrivacyMode() !== "off")
    ) {
      const resource = input.resource;
      const privacyDecision = await measureWorkspaceAuthorization("authorization.project_privacy", async () => {
        const retainedProject = readSnapshot?.projects.get(resource.projectId!);
        const retainedReadable = retainedProject?.companyId === resource.companyId
          && typeof retainedProject.visibility === "string" && typeof retainedProject.readable === "boolean"
          ? { project: { id: retainedProject.id, companyId: retainedProject.companyId, visibility: retainedProject.visibility },
              readable: retainedProject.readable }
          : null;
        let project: { id: string; companyId: string; visibility: string; readable?: boolean } | null = null;
        let readable = false;
        if (retainedReadable) {
          project = retainedReadable.project;
          readable = retainedReadable.readable;
        } else if (supportsPreparedStatements(db)) {
          const projectRow = await readOncePerRequest(
            `project-privacy:${issuePrivacyActorKey(input.actor)}:${resource.companyId}:${resource.projectId!}`,
            () => {
              const { shape, params } = singleActorPrivacyBinding(input.actor);
              return authorizationReadProjectPrivacyStatement(db, shape)
                .execute({ ...params, projectId: resource.projectId!, companyId: resource.companyId })
                .then((rows) => rows[0] ?? null);
            },
          );
          project = projectRow;
          readable = projectRow?.readable ?? false;
        } else {
          project = await db
            .select({ id: projects.id, companyId: projects.companyId, visibility: projects.visibility })
            .from(projects)
            .where(and(eq(projects.id, resource.projectId!), eq(projects.companyId, resource.companyId)))
            .then((rows) => rows[0] ?? null);
          readable = project ? await canActorReadProjectPrivacy(db, input.actor, project) : true;
        }
        if (project && !readable) {
          const denied = deny({
            action: input.action,
            reason: "deny_project_private",
            explanation: "Project is private and the actor is not an access member.",
          });
          logger.warn({
            authzMode: issuePrivacyMode(),
            action: input.action,
            companyId: project.companyId,
            projectId: project.id,
            actorType: input.actor.type,
            actorUserId: input.actor.type === "board" ? input.actor.userId ?? null : null,
            actorAgentId: input.actor.type === "agent" ? input.actor.agentId ?? null : null,
            reason: denied.reason,
          }, "project privacy would deny read");
          return !input.actor.authorizingUserId && issuePrivacyMode() === "shadow" ? intersectedDecision : denied;
        }
        return null;
      });
      if (privacyDecision) return privacyDecision;
    }
    if (
      input.action !== "issue:read"
      || input.resource.type !== "issue"
      || !input.resource.issueId
      || !intersectedDecision.allowed
    ) return intersectedDecision;

    const resource = input.resource;
    return measureWorkspaceAuthorization("authorization.task_privacy", async () => {
      const retainedIssue = readSnapshot?.issues.get(resource.issueId!);
      const bypassesIssuePrivacy =
        intersectedDecision.reason === "allow_instance_admin"
        || intersectedDecision.reason === "allow_local_board"
        || (!input.actor.authorizingUserId && issuePrivacyMode() === "off");
      if (bypassesIssuePrivacy) {
        const dashboardIssue = retainedIssue?.companyId === resource.companyId
          ? retainedIssue
          : resource.originKind !== undefined
            ? {
                originKind: resource.originKind,
                originId: resource.originId ?? null,
                responsibleUserId: resource.responsibleUserId ?? null,
                assigneeAgentId: resource.assigneeAgentId ?? null,
              }
            : await readOncePerRequest(
                `dashboard-issue:${resource.companyId}:${resource.issueId!}`,
                () => (supportsPreparedStatements(db)
                  ? authorizationLoadDashboardIssueStatement(db).execute({ issueId: resource.issueId!, companyId: resource.companyId })
                  : db
                      .select({
                        originKind: issues.originKind,
                        originId: issues.originId,
                        responsibleUserId: issues.responsibleUserId,
                        assigneeAgentId: issues.assigneeAgentId,
                      })
                      .from(issues)
                      .where(and(eq(issues.id, resource.issueId!), eq(issues.companyId, resource.companyId)))
                ).then((rows) => rows[0] ?? null),
              );
        if (dashboardIssue && !dashboardConversationReadable(await withRunLinkThread(db, input.actor, dashboardIssue), { ...dashboardIssue, id: resource.issueId })) {
          return deny({
            action: input.action,
            reason: "deny_dashboard_conversation_private",
            explanation: "This personal dashboard conversation is private.",
          });
        }
        return intersectedDecision;
      }
      const issue = retainedIssue?.companyId === resource.companyId ? retainedIssue : await readOncePerRequest(
        `issue-privacy:${issuePrivacyActorKey(input.actor)}:${resource.companyId}:${resource.issueId!}`,
        () => (supportsPreparedStatements(db)
          ? (() => {
              const { shape, params } = singleActorPrivacyBinding(input.actor);
              return authorizationReadIssuePrivacyStatement(db, shape)
                .execute({ ...params, issueId: resource.issueId!, companyId: resource.companyId });
            })()
          : db
              .select({
                id: issues.id,
                companyId: issues.companyId,
                originKind: issues.originKind, originId: issues.originId,
                visibility: issues.visibility,
                privacyRootIssueId: issues.privacyRootIssueId,
                responsibleUserId: issues.responsibleUserId,
                createdByUserId: issues.createdByUserId,
                assigneeUserId: issues.assigneeUserId,
                assigneeAgentId: issues.assigneeAgentId,
                projectId: issues.projectId,
                readable: sql<boolean>`(${issuePrivacyCondition(input.actor)})`.mapWith((value) => value === true || value === "t"),
              })
              .from(issues)
              .where(and(eq(issues.id, resource.issueId!), eq(issues.companyId, resource.companyId)))
        ).then((rows) => rows[0] ?? null),
      );
      if (issue && !dashboardConversationReadable(await withRunLinkThread(db, input.actor, issue), issue)) {
        return deny({
          action: input.action,
          reason: "deny_dashboard_conversation_private",
          explanation: "This personal dashboard conversation is private.",
        });
      }
      const retainedPrivacy = readSnapshot?.issuePrivacy;
      const retainedReadable = retainedPrivacy && retainedIssue?.companyId === resource.companyId
        && retainedPrivacy.issueId === resource.issueId && retainedPrivacy.actorKey === issuePrivacyActorKey(input.actor)
        ? retainedPrivacy.readable : undefined;
      const readable = typeof retainedReadable === "boolean"
        ? retainedReadable
        : typeof issue?.readable === "boolean"
          ? issue.readable
          : issue
            ? await canActorReadIssuePrivacy(db, input.actor, issue)
            : true;
      if (!issue || readable) return intersectedDecision;

      const denied = deny({
        action: input.action,
        reason: "deny_issue_private",
        explanation: "Issue is private and the actor is not an implicit principal or active grantee.",
      });
      logger.warn({
        authzMode: issuePrivacyMode(),
        action: input.action,
        companyId: issue.companyId,
        issueId: issue.id,
        privacyRootIssueId: issue.privacyRootIssueId,
        actorType: input.actor.type,
        actorUserId: input.actor.type === "board" ? input.actor.userId ?? null : null,
        actorAgentId: input.actor.type === "agent" ? input.actor.agentId ?? null : null,
        reason: denied.reason,
      }, "issue privacy would deny read");
      return !input.actor.authorizingUserId && issuePrivacyMode() === "shadow" ? intersectedDecision : denied;
    });
  }

  // A candidate filter only: project policies and responsible-user grants are
  // still evaluated by decide(). Project policies can contribute an additional
  // root/project scope, so the query must also retain projects with such policy.
  async function projectDiscoveryCandidateIds(actor: AuthorizationActor, companyId: string): Promise<string[] | null> {
    if (actor.type !== "agent" || !actor.agentId || actor.keyScope) return null;
    const agent = await loadAgent(actor.agentId, actor);
    if (!agent || agent.companyId !== companyId) return [];
    const run = await loadRunPolicy(actor.runId, companyId, agent.id, actor);
    const resolution = resolveCoreTrustPreset({ companyId, agent, run });
    // A project can supply a missing boundary; never prefilter that case.
    if (resolution.kind !== "low_trust_review") return null;
    const ids = new Set(resolution.boundary.projectIds ?? []);
    if (resolution.boundary.rootIssueId) {
      const root = await loadIssue(resolution.boundary.rootIssueId);
      if (root?.companyId === companyId && root.projectId) ids.add(root.projectId);
    }
    return [...ids];
  }

  return {
    decide,
    decideReads,
    decideReadsForActors,
    projectDiscoveryCandidateIds,
    decidePrincipalGrant,
    decidePrimaryAgentControl,
    decidePrimaryAgentChoice,
    exemptFromPrimaryAgentRule,
    decidePrimaryAgentAssignment,
    decidePrimaryConversationWrite,
  };
}

/** Protect disclosure of workspace records and their task-derived app metadata.
 * Filesystem execution and task-bound file roots use current task access instead. */
export async function executionWorkspaceReadSqlCondition(db: Db | DbTransaction, actor: AuthorizationActor): Promise<SQL<boolean>> {
  const issueCondition = await issueReadSqlCondition(db, actor);
  const projectCondition = await projectReadSqlCondition(db, actor);
  return sql<boolean>`(
    (${executionWorkspaces.projectId} is null or exists (
      select 1 from ${projects} where ${projects.id} = ${executionWorkspaces.projectId}
        and ${projects.companyId} = ${executionWorkspaces.companyId} and ${projectCondition}))
    and not exists (select 1 from jsonb_object_keys(coalesce(${executionWorkspaces.metadata}->'_issuePrivacySources', '{}'::jsonb)) source(id)
      where not exists (select 1 from ${issues} where ${issues.id} = ${canonicalExecutionUuid(sql`source.id`)}
        and ${issues.companyId} = ${executionWorkspaces.companyId} and ${issueCondition}))
    and not exists (select 1 from ${issues}
      where ${issues.companyId} = ${executionWorkspaces.companyId}
        and (${issues.executionWorkspaceId} = ${executionWorkspaces.id} or ${issues.id} = ${executionWorkspaces.sourceIssueId})
        and not ${issueCondition})
  )`;
}

/** An approval may contain task-derived payload; every linked task must be readable. */
export async function approvalReadSqlCondition(
  db: Db | DbTransaction,
  actor: AuthorizationActor,
  precomputedReadCondition?: SQL<boolean>,
): Promise<SQL<boolean>> {
  return approvalReadConditionForIssues(precomputedReadCondition ?? await issueReadSqlCondition(db, actor));
}

export function approvalReadConditionForIssues(readable: SQL<boolean>): SQL<boolean> {
  return sql<boolean>`not exists (
    select 1 from (values (${approvals.payload}->>'issueId'), (${approvals.payload}->>'sourceIssueId')) claimed(id)
      where claimed.id is not null and not exists (
        select 1 from ${issues}
          where ${issues.id} = ${canonicalExecutionUuid(sql`claimed.id`)}
            and ${issues.companyId} = ${approvals.companyId}
            and ${readable})
  ) and not exists (
    select 1 from ${issueApprovals} ia
      inner join ${issues} on ${issues.id} = ia.issue_id and ${issues.companyId} = ${approvals.companyId}
      where ia.approval_id = ${approvals.id}
        and ia.company_id = ${approvals.companyId}
        and not coalesce(${readable}, false)
  )`;
}

/** With `companyId`, the read names that company: an approval of another company is never fetched, and reads as unreadable. */
export async function canActorReadApproval(db: Db | DbTransaction, actor: AuthorizationActor, approvalId: string, companyId?: string) {
  if (companyId) {
    return db.select({ id: approvals.id }).from(approvals)
      .where(and(eq(approvals.companyId, companyId), eq(approvals.id, approvalId), await approvalReadSqlCondition(db, actor)))
      .limit(1).then(rows => rows.length > 0);
  }
  return db.select({ id: approvals.id }).from(approvals)
    .where(and(eq(approvals.id, approvalId), await approvalReadSqlCondition(db, actor)))
    .limit(1).then(rows => rows.length > 0);
}

export async function canActorReadExecutionWorkspace(db: Db, actor: AuthorizationActor, id: string) {
  return db.select({ id: executionWorkspaces.id }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.id, id), await executionWorkspaceReadSqlCondition(db, actor)))
    .limit(1).then(rows => rows.length > 0);
}

/** Recheck the external audience immediately before publishing task-derived content. */
export async function canPublishIssueToChatAudience(
  tx: Db | DbTransaction,
  publication: { issueId: string; companyId: string; conversationId: string; endpointId: string },
): Promise<boolean> {
    const [privacyIssue] = await tx.select().from(issues)
      .where(and(eq(issues.id, publication.issueId), eq(issues.companyId, publication.companyId)));
    if (!privacyIssue) return false;
    if (!(await canActorReadIssuePrivacy(tx, { type: "none" }, privacyIssue))) {
      const [conversation] = await tx.select().from(chatConversations).where(and(
        eq(chatConversations.id, publication.conversationId), eq(chatConversations.companyId, publication.companyId),
        eq(chatConversations.endpointId, publication.endpointId)));
      // Shared channels have no bounded, authenticated recipient set. Private
      // output may leave only through a DM whose known recipients still qualify.
      if (!conversation?.isDirectMessage) return false;
      const recipients = await tx.selectDistinct({ principalId: chatDeliveries.principalId }).from(chatDeliveries)
        .where(and(eq(chatDeliveries.conversationId, conversation.id), eq(chatDeliveries.companyId, publication.companyId),
          inArray(chatDeliveries.eventKind, ["message", "mention", "direct_message"])));
      if (!recipients.length || recipients.some(recipient => !recipient.principalId)) return false;
      for (const recipient of recipients) {
        const [link] = await tx.select().from(chatIdentityLinks).where(and(
          eq(chatIdentityLinks.companyId, publication.companyId), eq(chatIdentityLinks.endpointId, publication.endpointId),
          eq(chatIdentityLinks.principalId, recipient.principalId!), eq(chatIdentityLinks.status, "linked"), isNull(chatIdentityLinks.revokedAt)));
        if (!link?.paperclipUserId) return false;
        const allowed = await authorizationService(tx).decide({ actor: { type: "board", userId: link.paperclipUserId, source: "session", ignoreInstanceAdmin: true },
          action: "issue:read", resource: { type: "issue", companyId: publication.companyId, issueId: publication.issueId } });
        if (!allowed.allowed) return false;
      }
    }
  return true;
}
