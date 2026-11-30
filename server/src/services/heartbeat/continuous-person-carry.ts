import { and, eq, lte, or, sql } from "drizzle-orm";
import { agents, heartbeatRuns, issues, projects, type Db } from "@paperclipai/db";
import type { HeartbeatSessionPreparationInput } from "./session-preparation.js";
import { describeSessionResetReason } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata, readConfigFingerprintFromSessionParams, type resolveTaskSessionConfigFreshness } from "./workspaces.js";

const RULE_VERSION = 1;
// Server settings only, never adapter configuration, wake context, or a caller's
// assertion of ownership. All four JSON arrays must be explicitly configured.
const SETTINGS = ["SMARTY_PI_PERSON_CARRY_USER_IDS", "SMARTY_PI_PERSON_CARRY_ROOT_AGENT_IDS",
  "SMARTY_PI_PERSON_CARRY_DENY_AGENT_IDS", "SMARTY_PI_PERSON_CARRY_DENY_PROJECT_IDS"] as const;

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function readPolicy() {
  try {
    const lists = SETTINGS.map(key => {
      const value: unknown = JSON.parse(process.env[key] ?? "null");
      if (!Array.isArray(value) || !value.every(id => typeof id === "string" && id.trim() === id && id.length > 0) ||
          new Set(value).size !== value.length) throw new Error("invalid carry setting");
      return value as string[];
    });
    const [users, roots, deniedAgents, deniedProjects] = lists;
    if (users.length !== 2 || roots.length === 0) return null;
    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    if (![...roots, ...deniedAgents, ...deniedProjects].every(id => uuid.test(id))) return null;
    return { users, roots: roots.map(id => id.toLowerCase()), deniedAgents: deniedAgents.map(id => id.toLowerCase()),
      deniedProjects: deniedProjects.map(id => id.toLowerCase()) };
  } catch { return null; } // Missing, empty, malformed or unreadable is disabled.
}

/** Runtime ownership, not the stale agent snapshot or who saved/commented on a
 * conversation. A single statement sees one ancestry snapshot; eight nodes max.
 * No root row means cycle, missing/cross-company parent, or depth exhaustion.
 * There is no native client-task field in this tree: projects are the configured
 * client fence. A missing issue/project or unreadable fence fails closed.
 */
async function runtimeFence(db: Db, input: HeartbeatSessionPreparationInput, policy: NonNullable<ReturnType<typeof readPolicy>>) {
  try {
    const [issue] = input.task.issueRef ? await db.select({ projectId: issues.projectId, conversationAgentId: issues.conversationAgentId })
      .from(issues).where(and(eq(issues.companyId, input.agent.companyId), eq(issues.id, input.task.issueRef.id))) : [];
    if (!issue || (issue.conversationAgentId && issue.conversationAgentId !== input.agent.id)) return null;
    if (issue.projectId) {
      if (policy.deniedProjects.includes(issue.projectId)) return null;
      const [project] = await db.select({ id: projects.id }).from(projects).where(and(
        eq(projects.companyId, input.agent.companyId), eq(projects.id, issue.projectId)));
      if (!project) return null;
    }
    const roots = await db.execute<{ id: string; path: string[] }>(sql`with recursive chain as (
      select id, reports_to, array[id] as path, 0 as depth from ${agents}
        where id = ${input.agent.id} and company_id = ${input.agent.companyId}
      union all
      select a.id, a.reports_to, c.path || a.id, c.depth + 1 from ${agents} a
        join chain c on a.id = c.reports_to
        where a.company_id = ${input.agent.companyId} and c.depth < 7 and not (a.id = any(c.path))
    ) select id, path from chain where reports_to is null`);
    const root = roots[0];
    if (!root || !policy.roots.includes(root.id) || root.path.some(id => policy.deniedAgents.includes(id))) return null;
    return root.id;
  } catch { return null; }
}

/** The sole exception is a person-only switch within a configured same-principal
 * pair, on the identical authorized company account. Stock reset/selection and
 * current managed-runtime credential resolution remain authoritative otherwise.
 */
export async function prepareContinuousManagedAiPersonCarry(
  db: Db,
  input: HeartbeatSessionPreparationInput,
  configInput: Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0],
  freshness: ReturnType<typeof resolveTaskSessionConfigFreshness>,
) {
  const { run, agent, task, session, config } = input;
  const runtime = config.managedAiRuntime, saved = session.taskSession, policy = readPolicy();
  const none = { carried: false };
  // Erase forged wake receipts even on every disabled/refused path.
  delete task.context.managedAiPersonCarry;
  delete task.context.managedAiPersonCarryBoundary;
  await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) - 'managedAiPersonCarry' - 'managedAiPersonCarryBoundary'` })
    .where(and(eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.id, run.id)));
  if (!policy || agent.adapterType !== "paperclip_runner" || config.runtimeConfig.provider !== "pi_rpc" ||
      (config.runtimeConfig.sessionContinuity != null && config.runtimeConfig.sessionContinuity !== "continuous") ||
      !runtime || runtime.attribution.mode !== "shared" || !task.issueRef || !policy.users.includes(runtime.attribution.responsibleUserId ?? "")) return none;
  const rootAgentId = await runtimeFence(db, input, policy);
  if (!rootAgentId) return none;
  const managed = { ...record(config.runtimeConfig.managedAiConnection) };
  // Preserve connection, grant, provider, method, secret/epoch and generation.
  // Neutralize ONLY the responsible-user component in both server identities.
  delete managed.responsibleUserId;
  for (const key of ["identity", "sessionIdentity"]) {
    if (typeof managed[key] !== "string" || !managed[key].includes(`:${runtime.attribution.responsibleUserId}:`)) return none;
    managed[key] = managed[key].replace(`:${runtime.attribution.responsibleUserId}:`, ":<same-principal>:");
  }
  const metadata = await buildEffectiveRunSessionConfigMetadata({ ...configInput, legacyComposition: true,
    effectiveAdapterConfig: { ...config.runtimeConfig, managedAiConnection: managed } });
  const [source] = saved?.lastRunId && saved.lastRunId !== run.id ? await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id), eq(heartbeatRuns.id, saved.lastRunId),
    lte(heartbeatRuns.createdAt, run.createdAt), or(eq(heartbeatRuns.issueId, task.issueRef.id), eq(heartbeatRuns.nativeIssueId, task.issueRef.id)),
  )) : [];
  const prior = record(source?.contextSnapshot?.managedAiPersonCarryBoundary), account = record(source?.contextSnapshot?.aiConnection);
  const boundary = { version: RULE_VERSION, fingerprint: metadata.fingerprint, responsibleUserId: runtime.attribution.responsibleUserId,
    sessionIdentity: runtime.sessionIdentity };
  task.context.managedAiPersonCarryBoundary = boundary;
  await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) ||
    ${JSON.stringify({ managedAiPersonCarryBoundary: boundary })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.id, run.id)));
  if (!saved?.sessionDisplayId || !source?.responsibleUserId || source.responsibleUserId === runtime.attribution.responsibleUserId ||
      !policy.users.includes(source.responsibleUserId) || account.mode !== "shared" || account.connectionId !== runtime.attribution.connectionId ||
      account.grantId !== runtime.attribution.grantId) return none;
  const refuse = (reason: string) => {
    freshness.reset = true;
    freshness.reasons.push(reason);
    return none;
  };
  const stored = readConfigFingerprintFromSessionParams(saved.sessionParamsJson);
  if (!stored || stored.version !== metadata.version || prior.version !== RULE_VERSION || prior.responsibleUserId !== source.responsibleUserId ||
      prior.sessionIdentity !== saved.sessionParamsJson?.paperclipAiCredentialIdentity || (source.nativeSessionId ?? source.sessionIdAfter) !== saved.sessionDisplayId)
    return refuse("managed_ai_same_principal_boundary_missing_or_mismatched");
  // Structural decision only: do not erase a second independent reset signal
  // or depend on the diagnostic wording of the sole configuration reason.
  const personOnlyFreshness = freshness.reset
    ? freshness.reasons.length === 1 && freshness.changedCategories.length === 1 && freshness.changedCategories[0] === "adapterConfig"
    : freshness.reasons.length === 0 && freshness.changedCategories.length === 0;
  if (!personOnlyFreshness || prior.fingerprint !== metadata.fingerprint)
    return refuse(`managed_ai_same_principal_configuration_changed: ${freshness.changedCategories.join(", ") || "full configuration"}`);
  if (describeSessionResetReason(task.context) || ["explicitFreshSession", "conversationReset", "workspaceSelectionChanged", "refreshTools"].some(key => task.context[key] === true) ||
      session.explicitResumeSessionParams || session.explicitResumeSessionDisplayId)
    return refuse(`managed_ai_same_principal_explicit_reset_or_resume: ${describeSessionResetReason(task.context) ?? "explicit request"}`);
  const carry = { version: RULE_VERSION, policy: "same_principal_shared_pair", rootAgentId, whoUserId: runtime.attribution.responsibleUserId,
    fromUserId: source.responsibleUserId, toUserId: runtime.attribution.responsibleUserId, sourceRunId: source.id, sessionId: saved.sessionDisplayId,
    connectionId: runtime.attribution.connectionId, grantId: runtime.attribution.grantId, fromIdentity: prior.sessionIdentity, toIdentity: runtime.sessionIdentity };
  task.context.managedAiPersonCarry = carry;
  await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) ||
    ${JSON.stringify({ managedAiPersonCarry: carry })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.id, run.id)));
  // Do not change the canonical fingerprint or hide its changed categories.
  freshness.reset = false;
  freshness.reasons.length = 0;
  return { carried: true };
}
