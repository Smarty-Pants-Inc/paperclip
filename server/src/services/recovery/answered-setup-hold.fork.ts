import { and, eq, inArray, isNull, lt, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { textAsUuid } from "../../database-id-filter.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { setupFailureBeforeProviderWorkSql } from "../continuation-cause.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { STRANDED_KIND } from "./stranded-hold-continuation.js";

/**
 * Fork: a start that fell in its setup leaves a hold with a card. The pass over open holds (reconcileActiveRecoveryActions) closes it only when it
 * happens to look while a newer run lives, and a short answer is over before that. So the run that ended well closes it itself, once the agent has
 * had every message that the fallen start was given. Only for a run of the Runner: another adapter's task can have work after a good run that an open
 * hold keeps back. The caller holds the task's lock.
 */
export async function closeAnsweredSetupHold(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "agentId" | "createdAt">, issueId: string) {
  const { companyId, agentId } = run;
  const [held] = await tx.select({ id: issueRecoveryActions.id,
    context: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["wakeCommentIds", "wakeCommentId"]),
    returned: sql<unknown>`${heartbeatRuns.resultJson}#>'{personStop,returned}'` })
    .from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.id, textAsUuid(sql`${issueRecoveryActions.evidence}->>'latestRunId'`))))
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), eq(issueRecoveryActions.kind, STRANDED_KIND),
      eq(issueRecoveryActions.cause, STRANDED_KIND), eq(issueRecoveryActions.ownerType, "board"), isNull(issueRecoveryActions.recoveryIssueId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "failed"), lt(heartbeatRuns.createdAt, run.createdAt),
      setupFailureBeforeProviderWorkSql("heartbeat_runs")))
    .for("update", { of: issueRecoveryActions }).limit(1);
  if (!held) return;
  // A message that the person took back with a Stop, or deleted, waits for nobody.
  const returned = Array.isArray(held.returned) ? held.returned : [];
  const given = [...new Set([...queuedCommentIdsFromRunContext(held.context), held.context?.wakeCommentId])]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id) && !returned.includes(id));
  const asked = given.length ? (await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, given), eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt))))
    .map(row => row.id) : [];
  const had = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId, commentIds: asked });
  if (asked.some(id => !had.has(id))) return;
  await issueRecoveryActionService(tx).resolveActiveForIssue({ companyId, sourceIssueId: issueId, actionId: held.id, status: "resolved",
    outcome: "restored", resolutionNote: "A later run took what this fallen start was given." }, tx);
}
