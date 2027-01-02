import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, statusDecisions, type Db } from "@paperclipai/db";
import { appendHeartbeatRunEventBatch } from "../heartbeat-run-events.js";

export interface NativeChildCompletionRecipient {
  companyId: string;
  issueId: string;
  agentId: string;
  runId: string;
  sourceIntentId: string | null;
}

export const CHILD_TASK_READ_EVENT = "child_task.read";

export async function recordChildTaskRead(db: Db, input: {
  companyId: string; agentId: string; runId: string; parentIssueId: string;
  children: ReadonlyArray<{ id: string; parentId: string | null; status: string; updatedAt: Date; lastStatusDecisionId?: string | null }>;
}): Promise<void> {
  const completed = input.children.filter(child => child.parentId === input.parentIssueId && child.status === "done");
  await recordChildTaskReads(db, { ...input, children: completed });
}

/** Group completed children by parent, then persist the existing receipt shape in one statement. */
export async function recordChildTaskReads(db: Db, input: {
  companyId: string; agentId: string; runId: string;
  children: ReadonlyArray<{ id: string; parentId: string | null; status: string; updatedAt: Date; lastStatusDecisionId?: string | null }>;
}): Promise<void> {
  const groups = new Map<string, Record<string, unknown>>();
  for (const child of input.children) {
    if (!child.parentId || child.status !== "done") continue;
    const children = groups.get(child.parentId) ?? {};
    children[child.id] = { status: child.status, updatedAt: child.updatedAt.toISOString(), statusDecisionId: child.lastStatusDecisionId ?? null };
    groups.set(child.parentId, children);
  }
  if (groups.size === 0) return;
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // Only a turn that can still do something with it has received it. A call that comes back after the turn's result, or after its end,
    // would otherwise take the child's report away from the next turn. Both are written under this row: lock it first, then look.
    const [run] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("no key update");
    if (run?.status !== "running") return;
    const [given] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, input.runId), eq(heartbeatRunEvents.eventType, "run.result.accepted"))).limit(1);
    if (given) return;
    await appendHeartbeatRunEventBatch(tx, [...groups].map(([parentIssueId, children]) => ({
      companyId: input.companyId, runId: input.runId, agentId: input.agentId,
      eventType: CHILD_TASK_READ_EVENT, stream: "system", level: "info", payload: { parentIssueId, children },
    })));
  });
}

type ParentScope = Pick<NativeChildCompletionRecipient, "companyId" | "issueId" | "agentId">;

function pendingChildReport(input: ParentScope) {
  return and(
    eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.agentId, input.agentId),
    or(eq(agentWakeupRequests.reason, "issue_children_completed"),
      and(eq(agentWakeupRequests.reason, "issue_execution_deferred"),
        sql`(${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'wakeReason' = 'issue_children_completed'
          or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeReasons' @> '["issue_children_completed"]'::jsonb)`)),
    eq(agentWakeupRequests.requestedByActorType, "system"),
    or(eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      sql`${agentWakeupRequests.requestedByActorId} like 'native-status-wake-dispatch:%'`),
    inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`nullif(${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'nativeChildCompletionDecisionId', '') is not null`,
  );
}

/** Before a turn starts, even a report older than the proposed removal run
 * still needs its own delivery. Don't count the run already editing the task. */
export async function hasUnstartedChildReport(db: Db, input: ParentScope) {
  const [report] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    pendingChildReport(input),
    or(isNull(agentWakeupRequests.runId), sql`exists (select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.id} = ${agentWakeupRequests.runId} and ${heartbeatRuns.companyId} = ${input.companyId}
        and ${heartbeatRuns.status} = 'queued' and ${heartbeatRuns.startedAt} is null)`),
  )).limit(1);
  return Boolean(report);
}

/** New child results belong to a fresh parent turn, including across a Done claim. */
export async function hasPendingNativeChildCompletion(db: Db, input: NativeChildCompletionRecipient) {
  const completedChildId = sql`coalesce(${agentWakeupRequests.payload}->>'completedChildIssueId',
    ${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'completedChildIssueId')`;
  const [pending] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    pendingChildReport(input),
    or(isNull(agentWakeupRequests.runId), ne(agentWakeupRequests.runId, input.runId)),
    sql`${agentWakeupRequests.createdAt} >= coalesce((select ${heartbeatRuns.startedAt} from ${heartbeatRuns}
      where ${heartbeatRuns.id} = ${input.runId} and ${heartbeatRuns.companyId} = ${input.companyId}), '-infinity'::timestamptz)`,
    sql`not exists (select 1 from ${heartbeatRunEvents} child_read
      where child_read.company_id = ${input.companyId} and child_read.run_id = ${input.runId}
        and child_read.event_type = ${CHILD_TASK_READ_EVENT}
        and child_read.payload->>'parentIssueId' = ${input.issueId}
        and child_read.payload->'children'->(${completedChildId})->>'status' = 'done'
        and (child_read.payload->'children'->(${completedChildId})->>'statusDecisionId'
            = ${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'nativeChildCompletionDecisionId'
          or (child_read.payload->'children'->(${completedChildId})->>'updatedAt')::timestamptz
            >= date_trunc('milliseconds', coalesce((select ${statusDecisions.createdAt} from ${statusDecisions}
              where ${statusDecisions.companyId} = ${input.companyId}
                and ${statusDecisions.id}::text = ${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'nativeChildCompletionDecisionId'),
              ${agentWakeupRequests.createdAt}))))`,
    input.sourceIntentId ? ne(agentWakeupRequests.id, input.sourceIntentId) : undefined,
  )).limit(1);
  return Boolean(pending);
}
