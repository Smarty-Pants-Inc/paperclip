import type { Db } from "@paperclipai/db";
import { agents, heartbeatRuns, issues, dotRunnerAssignments, externalAgentHolds, museRunnerAssignments } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { conflict, forbidden } from "../../errors.js";
import { fenceTerminalDotAssignments } from "./dot-assignment-fencing.js";
export type ExternalAdmissionTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
/** Acquire only after the queue's issue/wake/run locks. Generation/stop operations acquire this guard before binding locks. */
export async function withExternalAdmissionGuard<T>(tx: ExternalAdmissionTransaction, companyId: string, agentId: string, action: () => Promise<T>): Promise<T> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:external-admission:${companyId}:${agentId}`},0))`);
  return action();
}
export async function withExternalExecutionAdmission<T>(tx:ExternalAdmissionTransaction,companyId:string,agentId:string,runId:string,action:()=>Promise<T>) {
  const [run]=await tx.select({issueId:heartbeatRuns.nativeIssueId}).from(heartbeatRuns).where(and(eq(heartbeatRuns.id,runId),eq(heartbeatRuns.companyId,companyId),eq(heartbeatRuns.agentId,agentId)));
  if(!run?.issueId)throw forbidden("Native run task unavailable.");
  await tx.select({id:issues.id}).from(issues).where(and(eq(issues.id,run.issueId),eq(issues.companyId,companyId))).for("update");
  const [locked]=await tx.select({issueId:heartbeatRuns.nativeIssueId}).from(heartbeatRuns).where(eq(heartbeatRuns.id,runId)).for("update");
  if(locked?.issueId!==run.issueId)throw conflict("Native run task changed during admission.");
  return withExternalAdmissionGuard(tx,companyId,agentId,action);
}
/** A turn started while its agent was about to change. Nothing is written yet: the caller runs its whole transaction again. */
export class AgentTurnStarted extends Error {
  constructor() { super("A turn of this agent started while the agent was about to change."); }
}
/**
 * For a change to the agent itself while its turns may be reporting. Takes the locks of every running turn in the order
 * in which a turn's own reports take them: task, run, guard. Only then may the change lock the agent, its connection or
 * anything else that a report needs. NO KEY UPDATE lets the foreign key checks of a report pass.
 */
export async function withRunningTurnsHeld<T>(tx: ExternalAdmissionTransaction, companyId: string, agentId: string, action: () => Promise<T>): Promise<T> {
  const running = () => tx.select({ id: heartbeatRuns.id, issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running")));
  const turns = await running();
  const runIds = turns.map(turn => turn.id), issueIds = turns.flatMap(turn => turn.issueId ?? []);
  if (issueIds.length) await tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, companyId), inArray(issues.id, issueIds))).orderBy(issues.id).for("no key update");
  if (runIds.length) await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, runIds))).orderBy(heartbeatRuns.id).for("no key update");
  return withExternalAdmissionGuard(tx, companyId, agentId, async () => {
    // Queued runs are claimed under this guard, so no turn starts from here on. One that started before it is not locked yet.
    if ((await running()).some(turn => !runIds.includes(turn.id) || (turn.issueId && !issueIds.includes(turn.issueId)))) throw new AgentTurnStarted();
    return action();
  });
}
export function externalOverlapSubqueriesSql(companyId: string, agentId: string) {
  return sql`
    EXISTS (
      SELECT 1 FROM ${externalAgentHolds}
      WHERE ${externalAgentHolds.companyId} = ${companyId}
        AND ${externalAgentHolds.agentId} = ${agentId}
        AND ${externalAgentHolds.releasedAt} IS NULL
        AND (${externalAgentHolds.workerUnknown} = true OR ${externalAgentHolds.nativeEffectsUnknown} = true)
    ) AS "hasHold",
    EXISTS (
      SELECT 1 FROM ${museRunnerAssignments}
      WHERE ${museRunnerAssignments.companyId} = ${companyId}
        AND ${museRunnerAssignments.agentId} = ${agentId}
        AND ${museRunnerAssignments.status} IN ('offered', 'claimed', 'accepted')
    ) AS "hasMuse",
    (
      SELECT ${dotRunnerAssignments.bindingId} FROM ${dotRunnerAssignments}
      WHERE ${dotRunnerAssignments.companyId} = ${companyId}
        AND ${dotRunnerAssignments.agentId} = ${agentId}
        AND ${dotRunnerAssignments.status} IN ('offered', 'accepted')
      LIMIT 1
    ) AS "dotBindingId",
    EXISTS (
      SELECT 1 FROM ${heartbeatRuns}
      WHERE ${heartbeatRuns.companyId} = ${companyId}
        AND ${heartbeatRuns.agentId} = ${agentId}
        AND ${heartbeatRuns.status} = 'running'
        AND (
          ${heartbeatRuns.driverKind} IN ('openai_dot_mcp', 'grok_bot_mcp', 'muse_external')
          OR EXISTS (
            SELECT 1 FROM ${agents}
            WHERE ${agents.id} = ${agentId}::uuid
              AND ${agents.companyId} = ${companyId}::uuid
              AND ${agents.adapterConfig}->>'provider' IN ('openai_dot', 'grok_bot', 'muse', 'own_computer')
          )
        )
    ) AS "hasClaimed"
  `;
}

export async function resolveExternalOverlapCheck(
  tx: ExternalAdmissionTransaction,
  companyId: string,
  agentId: string,
  snapshot: { hasHold: boolean; hasMuse: boolean; dotBindingId: string | null; hasClaimed: boolean },
): Promise<void> {
  const { hasHold, hasMuse, dotBindingId, hasClaimed } = snapshot;
  if (!hasHold && !hasMuse && !hasClaimed && dotBindingId && await fenceTerminalDotAssignments(tx, { companyId, agentId, bindingId: dotBindingId, provider: "openai_dot" })) {
    const activeDot = and(eq(dotRunnerAssignments.companyId, companyId), eq(dotRunnerAssignments.agentId, agentId), inArray(dotRunnerAssignments.status, ["offered", "accepted"]));
    const [remaining] = await tx.select({ id: dotRunnerAssignments.id }).from(dotRunnerAssignments).where(activeDot).limit(1);
    if (!remaining) return;
  }
  if (hasHold || hasMuse || dotBindingId || hasClaimed) {
    throw conflict("External work is live or unresolved for this agent. Reconcile the exact assignment before starting another run.", { code: "external_agent_overlap" });
  }
}

export function extractSingleSqlRow<T>(rows: unknown, operation: string): T {
  const row = Array.isArray(rows)
    ? (rows[0] as T | undefined)
    : (rows as { rows?: T[] } | null | undefined)?.rows?.[0];
  if (row === undefined) {
    throw new Error(`${operation}: expected a single SQL result row`);
  }
  return row;
}

export async function assertNoExternalOverlap(tx: ExternalAdmissionTransaction, companyId: string, agentId: string): Promise<void> {
  const rows = await tx.execute<{
    hasHold: boolean;
    hasMuse: boolean;
    dotBindingId: string | null;
    hasClaimed: boolean;
  }>(sql`SELECT ${externalOverlapSubqueriesSql(companyId, agentId)}`);
  const row = extractSingleSqlRow<{
    hasHold: boolean;
    hasMuse: boolean;
    dotBindingId: string | null;
    hasClaimed: boolean;
  }>(rows, "assertNoExternalOverlap");
  await resolveExternalOverlapCheck(tx, companyId, agentId, {
    hasHold: Boolean(row.hasHold),
    hasMuse: Boolean(row.hasMuse),
    dotBindingId: row.dotBindingId ?? null,
    hasClaimed: Boolean(row.hasClaimed),
  });
}
