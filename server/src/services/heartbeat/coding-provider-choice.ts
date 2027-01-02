import { agents, agentWakeupRequests, heartbeatRuns, issues, statusDecisions, type Db } from "@paperclipai/db";
import { getAgentWorkEligibility } from "@paperclipai/shared";
import { and, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import { parseObject } from "../../adapters/utils.js";
import { HttpError } from "../../errors.js";
import { persistActivity, publishActivity } from "../activity-log.js";
import { agentInteractionDeliveryDenial, canTransferQueuedInput } from "../agent-interaction-delivery.js";
import { normalizeAgentNameKey } from "../agent-name-key.js";
import { describeAssignmentRefusal } from "../assignee-trust-boundary.js";
import { isHeartbeatWakeOnDemandEnabled } from "../heartbeat-policy.js";
import { authorizationService } from "../authorization.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { assertTaskWorkspaceExecutionAccess } from "../task-workspace-access.js";
import { askedByPersonSql } from "./queued-run-line.js";
import { modelMakerSql, runModelMakerSql } from "./run-model.js";
import { memberOwnAgentSql, runTaskSql } from "./run-slot-admission.js";
import { hasModelRoom, modelLimitsSql, type ModelMaker, type ModelSlots } from "./run-slot-settings.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

export const codingProviderChoice = () => process.env.PAPERCLIP_CODING_PROVIDER_CHOICE === "true";

const a = agents, r = heartbeatRuns, i = issues, w = agentWakeupRequests;
const group = sql<string | null>`case when ${a.role} = 'engineer' and jsonb_typeof(${a.metadata}->'codingGroup') = 'string'
  then nullif(btrim(${a.metadata}->>'codingGroup'), '') end`;
const maker = modelMakerSql(sql`${a.adapterConfig}->>'model'`);
const ready = sql`${a.lifecycleState} = 'ready' and ${a.status} not in ('paused','terminated','pending_approval')
  and not ${memberOwnAgentSql(sql`${a.companyId}`, sql`${a.id}`)}`;

/** Without a limit for GPT there is nothing to choose by: GPT would always have room, and every coding task would go there. */
function movableTask() {
  const excluded = (process.env.PAPERCLIP_CODING_EXCLUDED_PROJECT_IDS ?? "").split(",").map(s => s.trim().toLowerCase()).filter(Boolean);
  return sql`${modelLimitsSql()} ? 'gpt' and ${i.assigneeAgentId} = ${r.agentId} and ${i.assigneeUserId} is null
    and ${i.createdByUserId} is null and ${i.conversationAgentId} is null and ${i.conversationUserId} is null
    and ${i.scope} <> 'chat' and ${i.visibility} = 'open' and ${i.claimHolderAgentId} is null and ${i.claimHolderUserId} is null
    ${excluded.length ? sql`and (${i.projectId} is null or ${i.projectId}::text not in (${sql.join(excluded.map(id => sql`${id}`), sql`, `)}))` : sql.empty()}
    and not exists (select 1 from agent_wakeup_requests held where held.company_id = ${i.companyId} and held.agent_id = ${r.agentId}
      and held.run_id is null and held.reason = 'issue_human_assignment' and held.status = 'completed'
      and left(coalesce(held.payload->>'issueId', held.payload->>'taskId', held.payload->'_paperclipWakeContext'->>'issueId',
        held.payload->'_paperclipWakeContext'->>'taskId'), 36) = ${i.id}::text)`;
}

// The history probe matches the company/bound-issue index, including older context-only runs.
export function movableCodingRunSql() {
  return sql<string | null>`case when ${group} is not null and ${r.startedAt} is null and ${r.retryOfRunId} is null
    and ${r.runtimeModeResolvedAt} is null and ${r.nativeIssueId} is null and ${r.issueId} = ${i.id}
    and coalesce(${r.contextSnapshot}->>'issueId', ${i.id}::text) = ${i.id}::text
    and coalesce(${r.contextSnapshot}->>'taskId', ${i.id}::text) = ${i.id}::text
    and not coalesce(${r.contextSnapshot} ?| array['nativeReviewInteractionId','interactionId','preTurnRetrySession'], false)
    and ${i.status} in ('todo','in_progress') and ${i.checkoutRunId} is null
    and (${i.executionRunId} is null or ${i.executionRunId} = ${r.id}) and ${movableTask()}
    and not exists (select 1 from ${r} where ${r.companyId} = ${i.companyId}
      and ${boundRunIssueIdSql()} = ${i.id}::text and ${r.startedAt} is not null)
    then ${group} end`;
}

type Coder = { id: string; companyId: string; group: string; maker: ModelMaker; room: number; load: number };
export type CodingRefusals = Map<string, { until: number; next: number }>;
type Waiting = {
  id: string; companyId: string; agentId: string; issueId: string | null; codingGroup?: string | null;
  maker?: ModelMaker | null; room?: ModelSlots | null; agentRoom: number;
};

/** One inventory per look. Include the minimal org rows for the normal assignability check, never the agents' configs. */
export async function readCoders(db: Db, companyIds: string[]) {
  const coders = new Map<string, Coder>();
  if (!companyIds.length) return coders;
  const work = db.select({ id: r.agentId, load: sql<number>`count(*)::int`.as("load"),
    running: sql<number>`count(*) filter (where ${r.status} = 'running')::int`.as("running") })
    .from(r).where(and(inArray(r.companyId, companyIds), sql`${r.status} in ('running','queued')`)).groupBy(r.agentId).as("work");
  const rows = await db.select({ id: a.id, companyId: a.companyId, name: a.name, reportsTo: a.reportsTo, status: a.status,
    group, maker, load: work.load, room: sql<number>`case when ${group} is not null and ${ready}
      then ${maxConcurrentRunsSql()} - coalesce(${work.running}, 0) else -1 end` })
    .from(a).leftJoin(work, eq(work.id, a.id)).where(inArray(a.companyId, companyIds));
  const managers = new Set(rows.filter(row => row.status !== "terminated").map(row => row.reportsTo));
  for (const row of rows) {
    if (!row.group || !row.maker || row.room < 0 || managers.has(row.id)) continue;
    const eligibility = getAgentWorkEligibility({ agent: row, agents: rows });
    if (eligibility.invokable && eligibility.assignable) coders.set(row.id, {
      id: row.id, companyId: row.companyId, group: row.group, maker: row.maker, room: Number(row.room), load: row.load ?? 0,
    });
  }
  return coders;
}

async function canTakeTask(tx: Db, target: Coder, issue: typeof i.$inferSelect) {
  const { companyId, id: agentId } = target;
  const actor = { type: "agent" as const, companyId, agentId };
  const resource = { type: "issue" as const, companyId, issueId: issue.id };
  const access = authorizationService(tx);
  if (!(await access.decide({ actor, resource, action: "issue:read" })).allowed ||
      !(await access.decide({ actor, resource, action: "issue:mutate" })).allowed ||
      await describeAssignmentRefusal(tx, null, companyId, agentId, issue, "before_assignment")) return false;
  try {
    await assertTaskWorkspaceExecutionAccess(tx, actor, companyId, { issueId: issue.id,
      workspaceId: issue.executionWorkspaceId, projectWorkspaceId: issue.projectWorkspaceId });
    return true;
  } catch (error) {
    if (error instanceof HttpError && error.status === 403) return false;
    throw error;
  }
}

// Drop only model/provider overrides. Credentials and other private agent settings never go on the task.
function overrides(issue: typeof i.$inferSelect, config: Record<string, unknown>) {
  const saved = issue.assigneeAdapterOverrides, adapterConfig = { ...parseObject(saved?.adapterConfig) };
  for (const key of ["provider", "acpxAgent", "model", "piRpcThinkingLevel", "piThinkingLevel", "thinking",
    "modelReasoningEffort", "reasoningEffort", "effort", "claudeEffort", "grokEffort"]) {
    delete adapterConfig[key];
    if (key !== "provider" && key !== "acpxAgent" && typeof config[key] === "string") adapterConfig[key] = config[key];
  }
  return { ...saved, adapterConfig };
}

/** Separate, short handoff before admission. The regular claim still owns all capacity checks and rechecks the agent id.
 * Losing the last place leaves the same unstarted run eligible on the next look. */
async function moveWaitingRun(db: Db, run: Waiting, target: Coder) {
  const { companyId, agentId, issueId } = run;
  if (!issueId) return "fixed";
  const result = await db.transaction(async tx => {
    // An empty SKIP LOCKED read can also mean the row no longer matches. Only a skipped
    // lock warrants a retry; otherwise leave the ordinary claim to recheck the original run.
    const task = and(eq(i.companyId, companyId), eq(i.id, issueId), eq(i.assigneeAgentId, agentId));
    const [issue] = await tx.select().from(i).where(task).for("update", { skipLocked: true });
    if (!issue) return await tx.$count(i, task) ? "held" : "fixed";
    const queued = and(eq(r.id, run.id), eq(r.companyId, companyId), eq(r.agentId, agentId), eq(r.issueId, issueId), eq(r.status, "queued"));
    const [current] = await tx.select().from(r).where(queued).for("update", { skipLocked: true });
    if (!current) return await tx.$count(r, queued) ? "held" : "fixed";
    const receipts = and(eq(w.companyId, companyId), or(eq(w.runId, run.id), current.wakeupRequestId ? eq(w.id, current.wakeupRequestId) : undefined));
    const wakes = await tx.select().from(w).where(receipts)
      .for("update", { skipLocked: true });
    if (wakes.length < await tx.$count(w, receipts)) return "held";
    if (wakes.some(row => row.agentId !== agentId || row.runId && row.runId !== run.id)
        || current.wakeupRequestId && !wakes.some(row => row.id === current.wakeupRequestId && row.status === "queued")) return "fixed";
    const pair = and(eq(a.companyId, companyId), inArray(a.id, [agentId, target.id]), eq(group, target.group), ready);
    const peers = await tx.select({ id: a.id, name: a.name, config: a.adapterConfig, maker,
      room: sql<number>`${maxConcurrentRunsSql()} - (select count(*) from heartbeat_runs busy
        where busy.agent_id = ${a.id} and busy.status = 'running')` }).from(a)
      .where(pair).for("share", { skipLocked: true });
    const to = peers.find(row => row.id === target.id);
    if (!to || !peers.some(row => row.id === agentId)) return peers.length < await tx.$count(a, pair) ? "held" : "fixed";
    if (to.maker !== target.maker || to.room <= 0) return "fixed";
    if (!await canTransferQueuedInput(tx, current, wakes, issueId, target.id)) return "denied";
    const [eligible] = await tx.select({ id: r.id }).from(r).innerJoin(a, eq(a.id, r.agentId)).innerJoin(i, runTaskSql())
      .where(and(eq(r.id, run.id), isNotNull(movableCodingRunSql()), sql`not (${askedByPersonSql(sql`${r.companyId}`, sql`${r.id}`)})`));
    if (!eligible) return "fixed";
    if (!await canTakeTask(tx as unknown as Db, target, issue)) return "denied";

    // The responsible user belongs to the request, not the coder. Runtime mode is resolved after claim.
    const updatedAt = new Date();
    await tx.update(r).set({ agentId: to.id, sessionIdBefore: null, updatedAt,
      contextSnapshot: sql`coalesce(${r.contextSnapshot}, '{}') || jsonb_build_object('forceFreshSession', true, 'codingProviderChoice', ${r.id})` })
      .where(eq(r.id, run.id));
    if (wakes.length) await tx.update(w).set({ agentId: to.id, updatedAt }).where(inArray(w.id, wakes.map(row => row.id)));
    await tx.update(i).set({ assigneeAgentId: to.id, assigneeAdapterOverrides: overrides(issue, to.config), updatedAt,
      statusVersion: sql`${i.statusVersion} + 1`, executionAgentNameKey: issue.executionRunId ? normalizeAgentNameKey(to.name) : null }).where(eq(i.id, issue.id));
    return persistActivity(tx, { companyId, actorType: "system", actorId: "scheduler", action: "issue.updated",
      entityType: "issue", entityId: issue.id, runId: run.id, details: { fromAgentId: agentId, toAgentId: to.id, reason: "model_capacity" } });
  });
  if (typeof result === "string") return result;
  publishActivity(result.publication);
  return "moved";
}

export const CODING_PROVIDER_HANDOFF = "coding_provider_handoff";

/** Only the native finalizer calls this, for a typed turn refusal, under the status decision's task lock.
 * A provider slot isn't needed yet: the committed wake will take its usual place in the queue. */
export async function codingRefusalHandoff(tx: Db, runId: string, issue: typeof i.$inferSelect) {
  const { companyId, assigneeAgentId: agentId } = issue;
  if (!codingProviderChoice() || !agentId || issue.status !== "in_progress" || issue.executionRunId !== runId ||
      (issue.checkoutRunId && issue.checkoutRunId !== runId)) return null;
  const [refused] = await tx.select({ id: r.id }).from(r).innerJoin(a, eq(a.id, r.agentId)).innerJoin(i, runTaskSql())
    .where(and(eq(r.id, runId), eq(r.companyId, companyId), eq(r.agentId, agentId), eq(i.id, issue.id),
      eq(r.runtimeMode, "native"), eq(r.driverKind, "pi_rpc"), isNotNull(r.startedAt), movableTask(),
      sql`${r.runnerProfileJson} #>> '{nativeExecutionInput,provider,model}' is not null and ${runModelMakerSql()} = 'gpt'
        and not (${askedByPersonSql(sql`${r.companyId}`, sql`${r.id}`)})
        and not exists (select 1 from ${statusDecisions} where ${statusDecisions.companyId} = ${companyId}
          and ${statusDecisions.issueId} = ${issue.id} and ${statusDecisions.reasonCode} = ${CODING_PROVIDER_HANDOFF}
          and ${statusDecisions.applicationState} = 'applied')`));
  if (!refused) return null;
  const coders = await readCoders(tx, [companyId]), source = coders.get(agentId);
  if (!source || source.maker !== "gpt") return null;
  const candidates = [...coders.values()].filter(coder => coder.group === source.group && coder.maker === "claude" && coder.room > 0)
    .sort((a, b) => a.load - b.load || a.id.localeCompare(b.id));
  for (const coder of candidates) {
    const [target] = await tx.select({ config: a.adapterConfig, runtimeConfig: a.runtimeConfig }).from(a)
      .where(and(eq(a.id, coder.id), eq(a.companyId, companyId), eq(group, source.group), eq(maker, "claude"), ready,
        sql`${maxConcurrentRunsSql()} > (select count(*) from heartbeat_runs busy
          where busy.agent_id = ${a.id} and busy.status = 'running')`)).for("share", { skipLocked: true });
    if (!target || !isHeartbeatWakeOnDemandEnabled(target) || !await canTakeTask(tx, coder, issue) || await agentInteractionDeliveryDenial(tx, {
      companyId, actorAgentId: agentId, targetAgentId: coder.id, operation: "assign", issueId: issue.id, delivery: true,
    })) continue;
    return { assigneeAgentId: coder.id, assigneeAdapterOverrides: overrides(issue, target.config) };
  }
  return null;
}

export async function chooseCodingProvider(db: Db, run: Waiting, coders: Map<string, Coder>, used: ModelSlots,
  started: Map<string, number>, closed: (id: string) => boolean, refusals: CodingRefusals) {
  const source = coders.get(run.agentId);
  const room = (maker: ModelMaker) => hasModelRoom(run.room, maker, true, used);
  const inPlace = !run.maker || room(run.maker) ? "ready" : "full";
  if (source && source.group === run.codingGroup && source.companyId === run.companyId) {
    for (const maker of ["gpt", "claude"] as const) {
      if (!room(maker)) continue;
      const available = (coder: Coder) => coder.room > (started.get(coder.id) ?? 0) && !closed(coder.id);
      if (maker === source.maker && maker === run.maker && available(source)) return "ready";
      // Rest only the transfer, never the original claim or the other provider. Resume
      // farther down the list so three permanent denials cannot hide an eligible peer.
      const key = `${run.id}:${maker}`, rest = refusals.get(key);
      if (rest && rest.until > Date.now()) continue;
      const targets = [...coders.values()].filter(coder => coder.companyId === run.companyId &&
        coder.group === source.group && coder.maker === maker && available(coder))
        .sort((a, b) => a.load - b.load || a.id.localeCompare(b.id));
      if (!targets.length) continue;
      const start = rest && rest.next < targets.length ? rest.next : 0;
      const batch = targets.slice(start, start + 3);
      for (const target of batch) {
        const result = await moveWaitingRun(db, run, target);
        if (result === "denied") continue;
        if (result === "held") return "held";
        if (result === "fixed") return inPlace;
        refusals.delete(key);
        source.load--;
        target.load++;
        run.agentId = target.id;
        run.agentRoom = target.room;
        run.maker = target.maker;
        return "ready";
      }
      refusals.set(key, { until: Date.now() + 15_000, next: start + batch.length });
    }
  }
  return inPlace;
}
