import { agents, companyMemberships, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { extractAgentMentionIds, isUuidLike, type AgentInteractionPermissionKey } from "@paperclipai/shared";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { forbidden, notFound } from "../errors.js";
import { currentPluginInteractionOrigin } from "./plugin-interaction-context.js";
import { preparedStatement, supportsPreparedStatements } from "./prepared-statements.js";

type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type InteractionDb = Db | DbTransaction;

const interactionIssuesStatement = preparedStatement((db: InteractionDb) =>
  db
    .select({
      id: issues.id,
      assigneeAgentId: issues.assigneeAgentId,
      conversationAgentId: issues.conversationAgentId,
    })
    .from(issues)
    .where(and(eq(issues.companyId, sql.placeholder("companyId")), sql`${issues.id} = ANY(${sql.placeholder("issueIds")}::uuid[])`))
    .orderBy(issues.id)
    .prepare("agent_interaction_issues"),
);

const interactionAgentsStatement = preparedStatement((db: InteractionDb) =>
  db
    .select({
      id: agents.id,
      companyId: agents.companyId,
      permissions: agents.permissions,
    })
    .from(agents)
    .where(
      or(
        and(eq(agents.companyId, sql.placeholder("companyId")), sql`${agents.id} = ANY(${sql.placeholder("agentIds")}::uuid[])`),
        and(eq(agents.companyId, sql.placeholder("actorCompanyId")), eq(agents.id, sql.placeholder("actorAgentId"))),
      ),
    )
    .orderBy(agents.id)
    .prepare("agent_interaction_agents"),
);

export type AgentInteractionOperation = "assign" | "comment" | "edit" | "configure" | "mention";

export interface AgentInteractionInput {
  companyId: string;
  actorAgentId?: string | null;
  actorCompanyId?: string;
  operation: AgentInteractionOperation;
  issueId?: string | null;
  targetAgentId?: string | null;
  assigneeUserId?: string | null;
  parentIssueId?: string | null;
  texts?: readonly string[];
  lock?: boolean | "update";
  lockAgentIds?: readonly string[];
  delivery?: boolean;
}

export interface AgentInteractionDenial {
  code: "agent_interaction_denied";
  operation: AgentInteractionOperation;
  permission: AgentInteractionPermissionKey;
  direction: "incoming" | "outgoing";
  policyAgentId: string;
  actorAgentId: string;
  targetAgentId: string | null;
  issueId: string | null;
}

/** The switches for messages, mentions and work. Edit and configure switches are not among them. */
const CONTACT_PERMISSIONS = new Set<AgentInteractionPermissionKey>([
  "canAssignTasksToAgents", "canReceiveAssignmentsFromAgents",
  "canMentionAgents", "canReceiveMentionsFromAgents",
  "canCommentOnOtherTasks", "canReceiveCommentsFromAgents",
]);

/** Of these agents, the ones that are an active member's current primary agent in this company. */
async function currentPrimaryAgents(db: Db | DbTransaction, companyId: string, agentIds: readonly string[]) {
  if (!agentIds.length) return new Set<string>();
  const rows = await db.selectDistinct({ agentId: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, userCompanyPreferences.companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userCompanyPreferences.userId),
      eq(companyMemberships.status, "active")))
    .where(and(eq(userCompanyPreferences.companyId, companyId), inArray(userCompanyPreferences.primaryAgentId, [...agentIds])));
  return new Set(rows.map(row => row.agentId).filter((id): id is string => Boolean(id)));
}

export async function agentInteractionDenial(
  db: Db | DbTransaction,
  input: AgentInteractionInput,
): Promise<AgentInteractionDenial | null> {
  return interactionDenial(db, input);
}

const interactionFields = { id: agents.id, companyId: agents.companyId, permissions: agents.permissions };
type InteractionRow = Pick<typeof agents.$inferSelect, keyof typeof interactionFields>;

/** One install description only. Use the ordinary configure rules, including
 * the actor's outgoing and each named peer's incoming switch. Never for locks. */
export async function readInstallTargets(db: Db, companyId: string, actorAgentId: string, targets: string[]) {
  const rows = await db.select(interactionFields).from(agents)
    .where(and(eq(agents.companyId, companyId), inArray(agents.id, [...targets, actorAgentId])));
  const byId = new Map(rows.map(row => [row.id, row]));
  return {
    companyTargets: new Set(byId.keys()),
    async assertConfigure(targetAgentId: string) {
      const input = { companyId, actorAgentId, operation: "configure" as const, targetAgentId };
      throwIfDenied(await interactionDenial(db, input, byId));
    },
  };
}

async function interactionDenial(
  db: Db | DbTransaction,
  input: AgentInteractionInput,
  retained?: ReadonlyMap<string, InteractionRow>,
): Promise<AgentInteractionDenial | null> {
  const origin = currentPluginInteractionOrigin();
  const actorCompanyId = input.actorCompanyId ?? input.companyId;
  if (origin && origin.companyId !== actorCompanyId) throw notFound("Company resource not found");
  const actorAgentId = origin?.agentId ?? input.actorAgentId;
  if (!actorAgentId) return null;

  const issueIds = [...new Set([input.issueId, input.parentIssueId].filter((id): id is string => Boolean(id)))].sort();
  const usePrepared = !input.lock && supportsPreparedStatements(db);
  const tasks = issueIds.length
    ? await (usePrepared
      ? interactionIssuesStatement(db).execute({ companyId: input.companyId, issueIds })
      : (() => {
          const taskQuery = db.select({
            id: issues.id, assigneeAgentId: issues.assigneeAgentId, conversationAgentId: issues.conversationAgentId,
          }).from(issues).where(and(eq(issues.companyId, input.companyId), inArray(issues.id, issueIds))).orderBy(issues.id);
          return input.lock ? taskQuery.for("no key update") : taskQuery;
        })())
    : [];
  if (tasks.length !== issueIds.length) throw notFound("Task not found");
  const issue = tasks.find(task => task.id === input.issueId);
  const parent = tasks.find(task => task.id === input.parentIssueId);
  const owner = (task: typeof issue) => task?.conversationAgentId ?? task?.assigneeAgentId ?? null;
  const mentions = [...new Set((input.texts ?? []).flatMap(extractAgentMentionIds).filter(isUuidLike))];
  const agentIds = [...new Set([
    actorAgentId, input.targetAgentId, owner(issue), owner(parent), ...mentions, ...(input.lockAgentIds ?? []).filter(isUuidLike),
  ].filter((id): id is string => Boolean(id)))].sort();
  const rows = retained ? agentIds.flatMap(id => retained.get(id) ?? []) : await (usePrepared
    ? interactionAgentsStatement(db).execute({
        companyId: input.companyId,
        agentIds,
        actorCompanyId,
        actorAgentId,
      })
    : (() => {
        const agentQuery = db.select({ id: agents.id, companyId: agents.companyId, permissions: agents.permissions }).from(agents)
          .where(or(and(eq(agents.companyId, input.companyId), inArray(agents.id, agentIds)),
            and(eq(agents.companyId, actorCompanyId), eq(agents.id, actorAgentId)))).orderBy(agents.id);
        return input.lock ? agentQuery.for(input.lock === "update" ? "no key update" : "share") : agentQuery;
      })());
  const byId = new Map(rows.map(row => [row.id, row.permissions]));
  if (!rows.some(row => row.id === actorAgentId && row.companyId === actorCompanyId)
    || (input.targetAgentId && !rows.some(row => row.id === input.targetAgentId && row.companyId === input.companyId))) {
    throw notFound("Agent not found");
  }

  function denied(
    permission: AgentInteractionPermissionKey,
    policyAgentId: string,
    direction: AgentInteractionDenial["direction"],
    targetAgentId: string | null,
    operation = input.operation,
    issueId = input.issueId ?? null,
  ): AgentInteractionDenial | null {
    const permissions = byId.get(policyAgentId);
    const interactions = permissions && typeof permissions === "object"
      ? (permissions as Record<string, unknown>).interactions : null;
    if (!interactions || typeof interactions !== "object" ||
        (interactions as Record<string, unknown>)[permission] !== false) return null;
    return { code: "agent_interaction_denied", operation, permission, direction,
      policyAgentId, actorAgentId: actorAgentId!, targetAgentId, issueId };
  }

  // Two primary agents in one company may always message, mention and give each other work:
  // the per-agent switches do not refuse that. Edit and configure switches still apply, and
  // every other agent stays under all of them. Read only when a switch would refuse.
  let primaryAgents: Promise<Set<string>> | null = null;
  async function bothPrimary(targetAgentId: string) {
    if (actorCompanyId !== input.companyId) return false;
    primaryAgents ??= currentPrimaryAgents(db, input.companyId, agentIds);
    const ids = await primaryAgents;
    return ids.has(actorAgentId!) && ids.has(targetAgentId);
  }

  async function peer(
    targetAgentId: string | null,
    outgoing: AgentInteractionPermissionKey,
    incoming: AgentInteractionPermissionKey,
    operation = input.operation,
    issueId = input.issueId ?? null,
  ) {
    if (targetAgentId === actorAgentId) return null;
    const denial = denied(outgoing, actorAgentId!, "outgoing", targetAgentId, operation, issueId)
      ?? (targetAgentId ? denied(incoming, targetAgentId, "incoming", targetAgentId, operation, issueId) : null);
    if (denial && targetAgentId && CONTACT_PERMISSIONS.has(denial.permission) && await bothPrimary(targetAgentId)) return null;
    return denial;
  }

  let result: AgentInteractionDenial | null = null;
  switch (input.operation) {
    case "assign":
      if (!input.delivery) {
        if (issue) result = await peer(owner(issue), "canEditOtherTasks", "canReceiveTaskEditsFromAgents", "edit");
        if (!result && parent) result = await peer(owner(parent), "canEditOtherTasks", "canReceiveTaskEditsFromAgents", "edit", parent.id);
      }
      if (!result && input.targetAgentId) result = await peer(input.targetAgentId,
        "canAssignTasksToAgents", "canReceiveAssignmentsFromAgents");
      if (!result && input.assigneeUserId) result = denied("canAssignTasksToHumans", actorAgentId, "outgoing", null);
      break;
    case "comment":
      result = await peer(input.delivery && input.targetAgentId ? input.targetAgentId : owner(issue),
        "canCommentOnOtherTasks", "canReceiveCommentsFromAgents");
      break;
    case "edit":
      result = await peer(owner(issue), "canEditOtherTasks", "canReceiveTaskEditsFromAgents");
      if (!result && parent) result = await peer(owner(parent), "canEditOtherTasks", "canReceiveTaskEditsFromAgents", "edit", parent.id);
      break;
    case "configure":
      if (input.targetAgentId) result = await peer(input.targetAgentId,
        "canConfigureOtherAgents", "canReceiveConfigurationChangesFromAgents");
      break;
    case "mention":
      if (input.targetAgentId) result = await peer(input.targetAgentId, "canMentionAgents", "canReceiveMentionsFromAgents");
      break;
  }
  if (result) return result;
  for (const target of mentions) {
    if (!byId.has(target)) continue;
    result = await peer(target, "canMentionAgents", "canReceiveMentionsFromAgents", "mention");
    if (result) return result;
  }
  return null;
}

export async function assertAgentInteraction(db: Db | DbTransaction, input: AgentInteractionInput): Promise<void> {
  throwIfDenied(await agentInteractionDenial(db, input));
}

function throwIfDenied(denial: AgentInteractionDenial | null) {
  if (denial) throw forbidden(`Agent interaction is disabled by ${denial.permission}. A human permission manager can change this setting.`, denial);
}
