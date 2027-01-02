// Fork: a provider crashed while it opened the saved conversation, and the server goes on there by itself (crash-start-owed.fork.ts). That start
// is bound to the task's status and its version. To do and In progress both say that the agent works on the task, so a move between them is
// no other decision: the start goes along with it. Without that the person's message, which the start brings, had no answer.
// The same for the other recorded restarts: carryRecordedRestart (saved-receipt-authority.ts).
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, type Db, type issues } from "@paperclipai/db";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { automaticCrashResume, crashDecisionCurrent, NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId" | "assigneeAgentId"
  | "executionRunId" | "checkoutRunId">;
const RUNNABLE = ["todo", "in_progress"];
const evidence = issueRecoveryActions.evidence;
const crashOf = (companyId: string) => and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
  eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.ownerType, "system"));

/** The caller holds the task lock and is about to give the task this status. True: the start has the task already, and keeps it. */
export async function carryCrashStart(tx: Db, task: Task, status: string): Promise<boolean> {
  if (!task.assigneeAgentId || status === task.status || ![status, task.status].every(one => RUNNABLE.includes(one))) return false;
  const [crash] = await tx.select({ id: issueRecoveryActions.id, evidence, status: issueRecoveryActions.status }).from(issueRecoveryActions)
    .where(and(crashOf(task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id), eq(issueRecoveryActions.returnOwnerAgentId, task.assigneeAgentId),
      or(eq(issueRecoveryActions.status, "active"), and(eq(issueRecoveryActions.status, "resolved"),
        sql`${evidence}->>'continuationDelivery' in ('pending', 'delivered')`))))
    .orderBy(desc(issueRecoveryActions.createdAt)).limit(1).for("update");
  if (!crash || !crashDecisionCurrent(task, crash.evidence, task.executionRunId)) return false;
  let startId: string | null = null;
  if (crash.evidence.continuationDelivery === "delivered") {
    // Its run waits in line or is being prepared. Once the turn has begun, a move is an ordinary one.
    const [start] = await tx.select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, task.assigneeAgentId),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${String(crash.evidence.continuationRunId)}::text`)),
      inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
      sql`${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted' is distinct from 'true'`));
    if (!start || !automaticCrashResume(start.contextSnapshot ?? {})) return false;
    startId = start.id;
  }
  const { crashTaskStatus: _before, ...rest } = crash.evidence;
  await tx.update(issueRecoveryActions).set({ evidence: { ...rest, crashStatusVersion: task.statusVersion + 1,
    ...(status === "todo" ? { crashTaskStatus: "todo" } : {}) } }).where(eq(issueRecoveryActions.id, crash.id));
  return startId !== null && task.executionRunId === startId;
}

/** What this automatic start is bound to now. Its own context holds the task as it was when the run was made; a later move stands on the crash. */
export async function currentCrashReceipt(db: Db, companyId: string, context: Record<string, unknown>): Promise<Record<string, unknown>> {
  if (!automaticCrashResume(context) || typeof context.recoveryActionId !== "string") return context;
  const [crash] = await db.select({ evidence }).from(issueRecoveryActions).where(and(crashOf(companyId),
    eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${context.recoveryActionId}::text`))));
  if (!(Number(crash?.evidence.crashStatusVersion) > Number(context.crashStatusVersion))) return context;
  const { crashTaskStatus: _before, ...rest } = context;
  const { crashStatusVersion, crashTaskStatus } = crash!.evidence;
  return { ...rest, crashStatusVersion, ...(crashTaskStatus ? { crashTaskStatus } : {}) };
}

/** The run with what it is bound to now, for automaticTurnStillOwned. */
export async function withCurrentCrashReceipt<R extends { companyId: string; contextSnapshot: Record<string, unknown> | null }>(db: Db, run: R): Promise<R> {
  return { ...run, contextSnapshot: await currentCrashReceipt(db, run.companyId, run.contextSnapshot ?? {}) };
}
