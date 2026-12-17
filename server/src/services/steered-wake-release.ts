import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
const record = (value: unknown): Record<string, unknown> => (value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {});

/**
 * A person's message steered into a running chat turn is acknowledged by the provider, and the ACK cancels the message's own wake (queued-comment-board-postgres.ts: nothing else
 * owns it any more, the live turn does). The turn owns it only until the run ends: when the run ends without a reply that COVERS the message, the message would be left with no reply
 * and no wake.
 *
 * Covered means: the run's exact reply receipt names it (continuousReplies), or one reply the run saved AFTER the acknowledgement answers it (steered-reply-coverage.ts: a reply bound to a final
 * the model wrote after the message entered its turn; a progress note, a final written before the entry, or a suppressed final covers nothing).
 *
 * For each acknowledged message that is not covered, its cancelled wake is released ONCE: the wake goes back to `deferred_issue_execution` and the release drain that follows the run's end
 * promotes it as any deferred wake, in the kept conversation (the next run reads the session, including the cut turn's tool results). The run records the release
 * (`steeredWakeReleases`), so a second end of the same run releases nothing. Returns the comment ids released.
 */
export async function releaseUncoveredSteeredWakes(db: Db, input: { companyId: string; runId: string; now?: Date }): Promise<string[]> {
  const now = input.now ?? new Date();
  return db.transaction(async tx => {
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, resultJson: heartbeatRuns.resultJson })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("update");
    if (!run) return [];
    const result = record(run.resultJson);
    const acknowledgements = Object.entries(record(result.queuedSteeringAcknowledgements))
      .flatMap(([commentId, value]) => { const ack = record(value); return ack.status === "acknowledged" ? [{ commentId, queueId: typeof ack.queueId === "string" ? ack.queueId : null,
        acknowledgedAt: typeof ack.acknowledgedAt === "string" ? new Date(ack.acknowledgedAt) : null }] : []; });
    const settleFailureMark = async () => {
      if (!result.steeredWakeReleaseFailure) return;
      const { steeredWakeReleaseFailure: _settled, ...kept } = result;
      await tx.update(heartbeatRuns).set({ resultJson: kept, updatedAt: now }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    };
    if (acknowledgements.length === 0) { await settleFailureMark(); return []; }
    const released = record(result.steeredWakeReleases);
    const replyReceipts = Object.values(record(result.continuousReplies)).map(value => record(value).questionCommentIds);
    const done: string[] = [];
    const byWake = new Map<string, { wake: { id: string; status: string; payload: unknown }; ids: string[] }>();
    for (const ack of acknowledgements) {
      if (released[ack.commentId] || !ack.queueId || !ack.acknowledgedAt || Number.isNaN(ack.acknowledgedAt.getTime())) continue;
      if (replyReceipts.some(ids => Array.isArray(ids) && ids.includes(ack.commentId))) continue;
      const [message] = await tx.select({ id: issueComments.id, issueId: issueComments.issueId }).from(issueComments).where(and(
        eq(issueComments.id, ack.commentId), eq(issueComments.companyId, input.companyId), isNull(issueComments.deletedAt),
        sql`${issueComments.authorUserId} is not null`, isNull(issueComments.authorAgentId)));
      if (!message) continue;
      const covered = await tx.execute(sql`select ${steeredReplyCoversSql({ companyId: sql`${input.companyId}::uuid`, issueId: sql`${message.issueId}::uuid`, runId: sql`${run.id}::uuid`,
        agentId: sql`${run.agentId}::uuid`, commentId: sql`${ack.commentId}::text`, ackAt: sql`${ack.acknowledgedAt.toISOString()}::timestamptz` })} as covered`);
      if ((covered as unknown as Array<{ covered: boolean }>)[0]?.covered === true) continue;
      const [wake] = await tx.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, ack.queueId), eq(agentWakeupRequests.companyId, input.companyId))).for("update");
      // A wake that was cancelled by the ACK, or one that is still deferred, can take the message back; a wake that was already promoted into a run belongs to that run.
      if (!wake || (wake.status !== "cancelled" && wake.status !== "deferred_issue_execution")) continue;
      const group = byWake.get(wake.id) ?? { wake, ids: [] as string[] };
      group.ids.push(ack.commentId);
      byWake.set(wake.id, group);
      released[ack.commentId] = { wakeId: wake.id, at: now.toISOString() };
      done.push(ack.commentId);
    }
    // The release is per MESSAGE and the wake gets every released id back, in the order they were saved. The ACK writer rewrites a merged wake to its REMAINING ids as each message is
    // acknowledged, so a cancelled wake names only the last one: without the ids written back, the earlier messages would have a release marker and no wake or run naming them.
    for (const { wake, ids } of byWake.values()) {
      const wakeContext = record(record(wake.payload)._paperclipWakeContext);
      const existing = wake.status === "deferred_issue_execution"
        ? (Array.isArray(wakeContext.wakeCommentIds) ? wakeContext.wakeCommentIds.filter((id): id is string => typeof id === "string")
          : typeof record(wake.payload).commentId === "string" ? [record(wake.payload).commentId as string] : [])
        : [];
      const wanted = [...new Set([...existing, ...ids])];
      const saved = wanted.length > 1 ? await tx.select({ id: issueComments.id }).from(issueComments)
        .where(and(eq(issueComments.companyId, input.companyId), inArray(issueComments.id, wanted))).orderBy(issueComments.createdAt, issueComments.id) : [];
      const ordered = wanted.length > 1 ? [...saved.map(row => row.id), ...wanted.filter(id => !saved.some(row => row.id === id))] : wanted;
      await tx.update(agentWakeupRequests).set({
        status: "deferred_issue_execution", finishedAt: null, error: null, updatedAt: now,
        payload: withQueuedCommentIdsInWakePayload({ ...record(wake.payload), steeredWakeReleasedFromRun: run.id }, ordered),
      }).where(eq(agentWakeupRequests.id, wake.id));
    }
    if (done.length > 0 || result.steeredWakeReleaseFailure) {
      const { steeredWakeReleaseFailure: _settled, ...kept } = result;
      await tx.update(heartbeatRuns).set({ resultJson: { ...kept, steeredWakeReleases: released }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    }
    return done;
  });
}

/** A release that failed is visible on the run, not only in a log: the run's result names it, so a person or a sweeper can find the message that was left without an owner. */
export async function recordSteeredWakeReleaseFailure(db: Db, input: { companyId: string; runId: string; error: unknown; now?: Date }): Promise<void> {
  const now = input.now ?? new Date();
  const message = (input.error instanceof Error ? input.error.message : String(input.error)).slice(0, 300);
  await db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ steeredWakeReleaseFailure: { at: now.toISOString(), message } })}::jsonb`,
    updatedAt: now,
  }).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
}

/**
 * A release that failed is retried: every run end first re-runs the release of the runs that recorded a failure (the release is idempotent: its own marker keeps it from releasing a
 * message twice), and a run whose release now succeeds drops the failure key. A bounded number per call; the oldest failures first.
 */
export async function retryFailedSteeredWakeReleases(db: Db, input: { companyId?: string; now?: Date; limit?: number }): Promise<string[]> {
  const now = input.now ?? new Date();
  // Bounded to the last day (the key has no index of its own; the update time keeps the scan small).
  const failed = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId }).from(heartbeatRuns).where(and(input.companyId ? eq(heartbeatRuns.companyId, input.companyId) : undefined,
    sql`${heartbeatRuns.updatedAt} > ${new Date(now.getTime() - 24 * 3_600_000).toISOString()}::timestamptz`,
    sql`${heartbeatRuns.resultJson} ? 'steeredWakeReleaseFailure'`)).orderBy(heartbeatRuns.updatedAt).limit(input.limit ?? 5);
  const retried: string[] = [];
  for (const run of failed) {
    try { await releaseUncoveredSteeredWakes(db, { companyId: run.companyId, runId: run.id, now: input.now }); retried.push(run.id); }
    catch (error) { await recordSteeredWakeReleaseFailure(db, { companyId: run.companyId, runId: run.id, error }).catch(markError => logger.error({ error: markError, runId: run.id }, "could not record a steered wake release failure")); }
  }
  return retried;
}
