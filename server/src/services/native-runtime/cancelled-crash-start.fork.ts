import { and, desc, eq, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, type Db, type issues } from "@paperclipai/db";
import { crashDecisionCurrent, NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

type Task = Pick<typeof issues.$inferSelect, "status" | "statusVersion" | "lastStatusDecisionId">;
export type CancelledCrashStart = { id: string; evidence: Record<string, unknown>; runId: string; byPerson: boolean };

/** Fork: the one further start in the same conversation after a crash was given to a run that was cancelled while it still waited. That
 * run opened nothing, so the start is still to be had. This starts nothing: only a run that is made anyway asks. Caller holds the task lock. */
export async function cancelledCrashStart(tx: Db, input: { companyId: string; issueId: string; agentId: string }): Promise<CancelledCrashStart | null> {
  const evidence = issueRecoveryActions.evidence;
  const [row] = await tx.select({ id: issueRecoveryActions.id, evidence, runId: heartbeatRuns.id,
    byPerson: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->>'cancelledByActorType' = 'user', false)` })
    .from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.agentId, issueRecoveryActions.returnOwnerAgentId), sql`${heartbeatRuns.id}::text = ${evidence}->>'continuationRunId'`))
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, input.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.ownerType, "system"),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
      sql`${evidence}->>'continuationDelivery' = 'delivered'`,
      eq(heartbeatRuns.status, "cancelled"), isNull(heartbeatRuns.startedAt), isNull(heartbeatRuns.nativeSessionId),
      isNull(heartbeatRuns.runnerInstanceId), isNull(heartbeatRuns.sessionIdAfter)))
    .orderBy(desc(sql`${evidence}#>>'{freshContinuation,recordedAt}'`)).limit(1).for("update", { of: issueRecoveryActions });
  return row ?? null;
}

/** The Stop of a waiting run puts its task back to "todo" (stopped-waiting-task.ts). That is no other decision about the task. */
export function cancelledStartDecisionCurrent(task: Task, { evidence, byPerson }: CancelledCrashStart): boolean {
  return crashDecisionCurrent(task, evidence) || byPerson && task.status === "todo" &&
    task.statusVersion === Number(evidence.crashStatusVersion) + 1 && task.lastStatusDecisionId === evidence.crashStatusDecisionId;
}
