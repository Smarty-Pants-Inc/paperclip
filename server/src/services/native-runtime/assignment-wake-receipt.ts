import { agentWakeupRequests as wakes, heartbeatRuns, type Db } from "@paperclipai/db";
import { and, asc, eq, sql } from "drizzle-orm";
import { HttpError } from "../../errors.js";

type Assignment = {
  companyId: string;
  issueId: string;
  agentId: string;
  wakeId: string;
};

// The queue records every attempt under the assignment's own wake key. The first
// one is what the caller was told, whoever holds the task now and whatever a
// later attempt met. It says what happened, not whether Resume will start work.
async function firstAttempt(db: Db, { companyId, issueId, agentId, wakeId }: Assignment) {
  const wait = sql`${wakes.payload}->'executionWait'`;
  const [row] = await db.select({
    reason: wakes.reason,
    held: sql<boolean>`coalesce(${wakes.status} = 'skipped' and (${wakes.reason} = 'budget.blocked'
      or (${wakes.reason} = 'agent.not_invokable' and ${wait}->>'reason' = 'paused')), false)`,
  }).from(wakes).where(and(
    eq(wakes.companyId, companyId), eq(wakes.agentId, agentId),
    eq(wakes.source, "assignment"), eq(wakes.requestedByActorType, "agent"),
    eq(wakes.idempotencyKey, wakeId), sql`${wakes.payload}->>'issueId' = ${issueId}`,
  )).orderBy(asc(wakes.createdAt)).limit(1);
  if (!row) return undefined;
  return { wake: row.held ? {
    status: "not_started",
    reason: row.reason === "budget.blocked" ? "budget_blocked" : "assignee_paused",
  } as const : undefined };
}

export async function dispatchAssignmentWake(
  db: Db,
  assignment: Assignment & { replay: boolean },
  dispatch: () => Promise<unknown> | undefined,
) {
  // Asking again after a recorded stop can write a stale wait after a handoff,
  // or start work a second time after the stop ends. Any other retry asks the queue.
  if (assignment.replay) {
    const first = await firstAttempt(db, assignment);
    if (first?.wake) return first.wake;
  }
  try {
    await dispatch();
  } catch (error) {
    if (!(error instanceof HttpError) || error.status !== 409) throw error;
    const details = error.details as Record<string, unknown> | undefined;
    const paused = details?.status === "paused" && details.reason === "paused" && details.agentId === assignment.agentId;
    // The agent's, the project's or the company's: the queue checks them before the pause.
    const budget = typeof details?.scopeType === "string" && typeof details.scopeId === "string";
    if (!paused && !budget) throw error;
    // The queue saves the refusal before it throws. An earlier attempt that it
    // took keeps its answer: the stop came after that assignment.
    const first = await firstAttempt(db, assignment);
    if (!first) throw error;
    return first.wake;
  }
}

// A later run doesn't have the caller's in-run receipt. Only reuse the
// original snapshot for this actor, task, input-checked child and saved stop.
export async function heldCreateReceipt(
  db: Db,
  binding: { companyId: string; issueId: string; agentId: string },
  child: { id: string; originRunId: string | null },
  assignee: string,
  key: string,
) {
  if (!child.originRunId) return;
  const wakeId = `created-child:${child.id}`;
  const first = await firstAttempt(db, { companyId: binding.companyId, issueId: child.id, agentId: assignee, wakeId });
  if (!first?.wake) return;
  const [prior] = await db.select({
    result: sql<Record<string, unknown>>`${heartbeatRuns.resultJson}->'semanticToolReceipts'->${key}::text->'result'`,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, child.originRunId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.agentId, binding.agentId),
  ));
  if (prior?.result?.commandId === `create-task:${child.id}`) return { ...prior.result, scheduledWakeIds: [], wake: first.wake };
}
