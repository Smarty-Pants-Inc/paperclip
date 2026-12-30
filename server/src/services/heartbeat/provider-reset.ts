import { and, desc, eq, gt, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { issueComments, heartbeatRuns, type Db } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { isProviderQuotaActionRequired } from "../provider-quota-reset.js";
import { recordedProviderLimit, recordedProviderQuotaScope } from "../native-runtime/native-startup-retry.js";

type Run = typeof heartbeatRuns.$inferSelect;
const HOUR = 60 * 60_000;
const HOURLY_AFTER = 6;

// A retry can inherit an earlier wake's snapshot. Only the release of this
// particular run resets its clock, not a copy made for a later retry.
function released(createdAt: Date, retryAt: unknown, recheckAt: unknown) {
  return [retryAt, recheckAt].some(at => typeof at === "string" && Date.parse(at) >= createdAt.getTime());
}

/**
 * A refusal can start a fresh status wake with no retry parent. Read real
 * turns on this task instead of counting scheduler attempts. Only seven
 * outcomes are needed to reach the final step. A hold is not a turn.
 */
export async function taskProviderReset(db: Db, run: Run, grantId: string | null, quotaScope: string | null) {
  if (!run.issueId) return null;
  const turns = await db.select({
    id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
    startedAt: heartbeatRuns.startedAt, observedAt: heartbeatRuns.finishedAt, createdAt: heartbeatRuns.createdAt,
    errorCode: heartbeatRuns.errorCode,
    failure: sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'`,
    retryNotBefore: sql<string | null>`${heartbeatRuns.resultJson}->>'retryNotBefore'`,
    grantId: sql<string | null>`${heartbeatRuns.contextSnapshot}#>>'{aiConnection,grantId}'`,
    scope: recordedProviderQuotaScope(),
    retryAt: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'retryNowRequestedAt'`,
    recheckAt: sql<string | null>`${heartbeatRuns.contextSnapshot}#>>'{providerLimitRecheck,requestedAt}'`,
  }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.issueId, run.issueId),
      inArray(heartbeatRuns.status, ["failed", "succeeded"])))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(HOURLY_AFTER + 1);

  if (turns.length < 2) return null;
  // A board comment may supersede the scheduled run instead of releasing
  // it. Use the saved message, not the reason on the replacement wake.
  const [reply] = await db.select({ at: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, run.issueId),
    gt(issueComments.createdAt, turns[turns.length - 1]!.createdAt),
    isNotNull(issueComments.authorUserId), isNull(issueComments.authorAgentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.derivedAuthorAgentId), isNull(issueComments.deletedAt),
  )).orderBy(desc(issueComments.createdAt)).limit(1);
  const newReply = Boolean(reply && turns[0]?.startedAt && reply.at > turns[0].startedAt);
  let nextStart: Date | null = null;
  let misses = 0;
  for (const turn of turns) {
    if (turn.status === "succeeded" || turn.agentId !== run.agentId || !turn.startedAt || !turn.observedAt ||
        turn.grantId !== grantId || turn.scope !== quotaScope) break;
    const failure = readProviderFailure(turn.failure);
    if (failure?.provider === "antigravity" || isProviderQuotaActionRequired({ resultJson: { providerFailure: failure } }, turn.observedAt)) break;
    const limit = recordedProviderLimit({ ...turn, observedAt: turn.observedAt }, failure);
    if (!limit) break;
    if (!newReply && reply && reply.at > turn.startedAt) break;
    if (nextStart && nextStart.getTime() >= limit.resetAt) misses++;
    if (released(turn.createdAt, turn.retryAt, turn.recheckAt)) break;
    nextStart = turn.startedAt;
  }
  const floorMs = misses >= HOURLY_AFTER ? HOUR : misses >= 3 ? HOUR / 4 : 0;
  const ctx = run.contextSnapshot;
  const recheck = ctx?.providerLimitRecheck as { requestedAt?: string } | undefined;
  const startNow = released(run.createdAt, ctx?.retryNowRequestedAt, recheck?.requestedAt) || newReply;
  return { misses, floorMs, startNow: floorMs > 0 && startNow };
}
