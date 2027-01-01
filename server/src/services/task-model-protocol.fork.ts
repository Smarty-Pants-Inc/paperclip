import { and, eq, isNotNull, isNull, ne, notInArray } from "drizzle-orm";
import { agents, issues, type Db } from "@paperclipai/db";
import { isAgentStatusInvokable } from "@paperclipai/shared";
import { models as claudeModels } from "@paperclipai/adapter-claude-local";
import { models as codexModels } from "@paperclipai/adapter-codex-local";
import { assertAgentTaskModelPolicy, getPiGatewaySelection, isNativePiAgent } from "../adapters/pi-model-selection.js";
import { parseObject } from "../adapters/utils.js";
import { HttpError, unprocessable } from "../errors.js";
import { assertAssignableAgent } from "./agent-assignability.js";
import { agentInteractionDenial } from "./agent-interaction-policy.js";
import { assertAgentTaskInAssigneeTrustBoundary } from "./assignee-trust-boundary.js";
import { authorizationService, issueReadSqlCondition, type AuthorizationActor } from "./authorization.js";
import { listGatewayModels, peekGatewayModels } from "./gateway-models.js";
import { createHeartbeatRunPreparation } from "./heartbeat/run-preparation.js";
import { resolveResponsibleUserIdForIssueCreate } from "./issues.js";
import { assertTaskReassignmentStorageCompatible, evaluateAssigneeProjectStorageCompatibility } from "./task-assignee-storage-compatibility.js";
import { readPinnedPiChatModels } from "./native-runtime/remote-provider-pack.js";

type Agent = Pick<typeof agents.$inferSelect, "id" | "companyId" | "name" | "adapterType" | "adapterConfig" | "runtimeConfig" | "defaultEnvironmentId">;
export type TaskModelPlacement = { id?: string; projectId: string | null; parentId: string | null; executionPolicy?: unknown; environmentId?: unknown };

// Compare the effective model: a bare id inherits the provider of the agent's saved model.
export function taskModel(overrides: unknown, agent?: Agent) {
  const model = parseObject(parseObject(overrides).adapterConfig).model;
  if (typeof model !== "string") return null;
  const id = model.trim();
  const saved = parseObject(agent?.adapterConfig).model;
  return id && !id.includes("/") && typeof saved === "string" && saved.startsWith("paperclip/") ? `paperclip/${id}` : id;
}

async function selection(db: Db, agent: Agent, userId: string | null, overrides: unknown, task: TaskModelPlacement) {
  const model = taskModel(overrides, agent);
  if (!model?.startsWith("paperclip/") || !isNativePiAgent(agent)) return;
  // A task made by a plugin can have no person of its own. Resolve the same parent or company default as its first run.
  const responsible = userId ?? await resolveResponsibleUserIdForIssueCreate(db, agent.companyId, { parentId: task.parentId })
    ?? await createHeartbeatRunPreparation(db).resolveResponsibleUserIdForRunSeed({
      companyId: agent.companyId, contextSnapshot: {}, issueContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null },
    });
  const route = await getPiGatewaySelection(db, agent, responsible, { adapterConfig: { model } });
  const provider = route?.protocol === "responses" ? "openai" : route?.protocol === "messages" ? "anthropic" : null;
  if (!route || !provider) return;
  const environmentId = typeof task.environmentId === "string" ? task.environmentId : agent.defaultEnvironmentId;
  const catalog = await readPinnedPiChatModels(provider, environmentId);
  if (!catalog) return;
  return { route, provider, catalog, environmentId, model, id: model.slice("paperclip/".length) };
}

// Tool mutations hold row locks. Fetch other agents' gateway lists only after rolling back the refused mutation.
class TaskModelMismatch extends Error {
  constructor(readonly refusal: () => Promise<HttpError>) { super("Task model connection mismatch"); }
}

export async function reportTaskModelMismatch(error: unknown): Promise<never> {
  if (error instanceof TaskModelMismatch) throw await error.refusal();
  throw error;
}

async function modelMismatch(db: Db, agent: Agent, userId: string | null, overrides: unknown, task: TaskModelPlacement, cachedOnly = false) {
  const selected = await selection(db, agent, userId, overrides, task);
  if (!selected || selected.catalog.has(selected.id)) return;
  const { provider, environmentId, route, id, model } = selected;
  // Absence alone proves nothing. Refuse only an id pinned exclusively to the other protocol.
  const other = await readPinnedPiChatModels(provider === "openai" ? "anthropic" : "openai", environmentId);
  if (!other?.has(id)) return;
  const offered = cachedOnly ? peekGatewayModels(route.url, route.connectionId)
    : await listGatewayModels(route.url, route.headers, route.connectionId);
  return offered ? { id, model } : undefined;
}

export async function assertTaskModelConnection(db: Db, actor: AuthorizationActor | null, agent: Agent,
  userId: string | null, overrides: unknown, task: TaskModelPlacement, toolDb?: Db) {
  const mismatch = await modelMismatch(db, agent, userId, overrides, task, !!toolDb);
  if (!mismatch) return;
  const refusal = () => explainMismatch(toolDb ?? db, actor, agent, userId, overrides, task, mismatch.model, mismatch.id);
  if (toolDb) throw new TaskModelMismatch(refusal);
  throw await refusal();
}

// Filter before counting: even the number of private tasks is not part of the agent edit response.
export async function openTasksWithModelMismatch(db: Db, actor: AuthorizationActor, agent: Agent) {
  if (!isNativePiAgent(agent)) return [];
  const rows = await db.select({ id: issues.id, identifier: issues.identifier, parentId: issues.parentId, userId: issues.responsibleUserId,
    overrides: issues.assigneeAdapterOverrides, settings: issues.executionWorkspaceSettings }).from(issues).where(and(
    eq(issues.companyId, agent.companyId), eq(issues.assigneeAgentId, agent.id), isNull(issues.conversationAgentId),
    isNull(issues.hiddenAt), notInArray(issues.status, ["done", "cancelled"]), isNotNull(issues.assigneeAdapterOverrides),
    await issueReadSqlCondition(db, actor))).orderBy(issues.identifier, issues.id);
  const checked = new Map<string, boolean>(), names: string[] = [];
  for (const row of rows) {
    const model = taskModel(row.overrides, agent);
    if (!model) continue;
    const environmentId = row.settings?.environmentId;
    const key = JSON.stringify([model, row.userId, row.userId ? null : row.parentId, environmentId]);
    if (!checked.has(key)) checked.set(key, !!await modelMismatch(db, agent, row.userId, row.overrides,
      { projectId: null, parentId: row.parentId, environmentId }));
    if (checked.get(key)) names.push(row.identifier ?? row.id);
  }
  return names;
}

async function explainMismatch(db: Db, actor: AuthorizationActor | null, agent: Agent, userId: string | null,
  overrides: unknown, task: TaskModelPlacement, model: string, id: string) {
  const { companyId } = agent;
  const access = authorizationService(db);
  const readable = async (agentId: string) => actor && (await access.decide({ actor, action: "agent:read",
    resource: { type: "agent", companyId, agentId } })).allowed;
  if (!actor) return unprocessable("task_model_connection_mismatch", { code: "task_model_connection_mismatch" });
  if (!await readable(agent.id)) return unprocessable("The assignee's AI connection can't run this model.");
  const [existing] = task.id ? await db.select().from(issues).where(and(eq(issues.id, task.id), eq(issues.companyId, companyId))) : [];
  const choices: { id: string; name: string }[] = [];
  const candidates = await db.select().from(agents).where(and(eq(agents.companyId, companyId), ne(agents.id, agent.id),
    eq(agents.adapterType, "paperclip_runner"))).orderBy(agents.name, agents.id);
  for (const candidate of candidates) {
    if (candidate.lifecycleState !== "ready" || !isNativePiAgent(candidate) || !isAgentStatusInvokable(candidate.status)
      || !await readable(candidate.id)) continue;
    const scope = { issueId: task.id ?? null, projectId: task.projectId, parentIssueId: task.parentId,
      assigneeAgentId: candidate.id, assigneeUserId: null };
    if (!(await access.decide({ actor, action: "tasks:assign", resource: { type: "issue", companyId, ...scope }, scope })).allowed) continue;
    const fit = await selection(db, candidate, userId, { adapterConfig: { model } }, task);
    if (!fit?.catalog.has(id)) continue;
    if (await agentInteractionDenial(db, { companyId, actorAgentId: actor.agentId, operation: "assign",
      issueId: task.id, parentIssueId: task.parentId, targetAgentId: candidate.id })) continue;
    // reassign_task must also deliver a comment to its recipient.
    if (task.id && actor.type === "agent" && await agentInteractionDenial(db, { companyId, actorAgentId: actor.agentId,
      operation: "comment", delivery: true, targetAgentId: candidate.id })) continue;
    try {
      await assertAssignableAgent(db, companyId, candidate.id, { kind: "work" });
      await assertAgentTaskInAssigneeTrustBoundary(db, actor, companyId, candidate.id, task);
      if (existing) {
        await assertTaskReassignmentStorageCompatible(db, { companyId, target: { ...existing, projectId: task.projectId },
          assigneeAgentId: candidate.id, previousProjectId: existing.projectId });
      } else if (!(await evaluateAssigneeProjectStorageCompatibility(db, { companyId, projectId: task.projectId,
        assigneeAgentId: candidate.id, executionPolicy: task.executionPolicy })).compatible) continue;
      if (actor.type === "agent") assertAgentTaskModelPolicy(candidate, overrides, task.id ? "task_reassign" : "task_create");
    } catch (error) {
      if (error instanceof HttpError) continue;
      throw error;
    }
    const { url, headers, connectionId } = fit.route;
    if (!(await listGatewayModels(url, headers, connectionId))?.has(id)) continue;
    choices.push(candidate);
    if (choices.length === 3) break;
  }
  const label = [...claudeModels, ...codexModels].find(entry => entry.id === id)?.label ?? id;
  const alternatives = choices.length ? `agents who can: ${choices.map(choice => choice.name).join(", ")}`
    : "no other assignable agent is known to support it";
  return unprocessable(`${agent.name}'s AI connection can't run ${label}; ${alternatives}.`,
    { code: "task_model_connection_mismatch", assigneeAgentId: agent.id, model, compatibleAgentIds: choices.map(choice => choice.id) });
}
