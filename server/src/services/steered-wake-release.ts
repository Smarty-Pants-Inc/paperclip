import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, databaseClientErrorCode, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { notifySteeredWakeRelease } from "./steered-wake-release-notifications.js";
const record = (value: unknown): Record<string, unknown> => (value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {});

/**
 * A message the run's Stop path already owns: it went back to the stopper's input box (personStop.returned / returnedProvider), was admitted again as its own wake (personStopReadmitted,
 * pauseReturnedReadmitted), or is held for a Resume (treeHoldReturned). And every message a run with a person's Stop (pending or confirmed) had already taken: it stays in the thread and
 * is not run again (the Stop's product rule), whatever status the run ends with (a confirmed Pi Stop can end it succeeded). The release never reopens it.
 */
function stopOwns(result: Record<string, unknown>, commentId: string): boolean {
  const stop = record(result.personStop);
  if (typeof stop.requestedAt === "string") return true;
  const lists = [stop.returned, stop.returnedProvider, result.treeHoldReturned];
  return lists.some(list => Array.isArray(list) && list.some(id => typeof id === "string" && id.toLowerCase() === commentId.toLowerCase()))
    || Boolean(record(result.personStopReadmitted)[commentId]) || Boolean(record(result.pauseReturnedReadmitted)[commentId]);
}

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
export async function releaseUncoveredSteeredWakes(db: Db, input: { companyId: string; runId: string; now?: Date;
  /** The presentation grace: a succeeded run with no presentation decision is decided once this long has passed since it finished, read under the run's lock. */
  graceMs?: number }): Promise<string[]> {
  const now = input.now ?? new Date();
  return db.transaction(async tx => {
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson,
      finishedAt: heartbeatRuns.finishedAt })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("update");
    if (!run) return [];
    const result = record(run.resultJson);
    if (steeredWakeReleaseGaveUp(result)) return [];
    const acknowledgements = Object.entries(record(result.queuedSteeringAcknowledgements))
      .flatMap(([commentId, value]) => { const ack = record(value); return ack.status === "acknowledged" ? [{ commentId, queueId: typeof ack.queueId === "string" ? ack.queueId : null,
        acknowledgedAt: typeof ack.acknowledgedAt === "string" ? new Date(ack.acknowledgedAt) : null }] : []; });
    // Settlement keeps every recorded failure.
    const openFailure = record(result.steeredWakeReleaseFailure);
    const failureOpen = result.steeredWakeReleaseFailure != null && openFailure.settledAt == null;
    const settledFailure = failureOpen ? { steeredWakeReleaseFailure: { ...openFailure, settledAt: now.toISOString() } } : {};
    const settleFailureMark = async () => {
      if (!failureOpen) return;
      await tx.update(heartbeatRuns).set({ resultJson: { ...result, ...settledFailure }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    };
    if (acknowledgements.length === 0) { await settleFailureMark(); return []; }
    if (result.steeredWakeReviewed) return [];
    // One eligibility rule, read under the run's lock before any wake changes: a succeeded run is decided only after its reply is presented (its presentation decision is recorded), or when the
    // caller's grace has passed since the run finished, as read HERE under the lock (a caller's earlier read may be stale: the run's end can be recorded again in between). Until then
    // nothing is released: a reply still being written, or one whose decision write failed, would otherwise be answered a second time by the released wake. The scheduler's work decides
    // it when the decision is recorded or after the grace.
    const terminal = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status);
    const graceOver = input.graceMs !== undefined && run.finishedAt != null && run.finishedAt.getTime() + input.graceMs <= now.getTime();
    const decided = terminal && (run.status !== "succeeded" || result.presentationDecision != null || graceOver);
    if (run.status === "succeeded" && !decided) {
      // Not decidable yet: the run's end (the live completion path ends through here, not through the terminal projection) tells the work, in this transaction, so the run is decided
      // when its presentation is recorded or its grace ends, without waiting for the next server start.
      await notifySteeredWakeRelease(tx, { companyId: input.companyId, runId: run.id });
      return [];
    }
    const released = record(result.steeredWakeReleases);
    const replyReceipts = Object.values(record(result.continuousReplies)).map(value => record(value).questionCommentIds);
    const done: string[] = [];
    const byWake = new Map<string, { wake: { id: string; status: string; payload: unknown }; ids: string[] }>();
    for (const ack of acknowledgements) {
      if (released[ack.commentId] || !ack.queueId || !ack.acknowledgedAt || Number.isNaN(ack.acknowledgedAt.getTime())) continue;
      if (replyReceipts.some(ids => Array.isArray(ids) && ids.includes(ack.commentId))) continue;
      if (stopOwns(result, ack.commentId)) continue;
      // Only a bound chat's message gets its wake back: an ordinary task's run can answer its input without a prose final (an accepted semantic summary), so a restored wake there
      // could deliver answered input again.
      const [message] = await tx.select({ id: issueComments.id, issueId: issueComments.issueId }).from(issueComments)
        .innerJoin(issues, and(eq(issues.id, issueComments.issueId), eq(issues.companyId, issueComments.companyId), eq(issues.conversationAgentId, run.agentId)))
        .where(and(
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
      // Rebuilt from the messages that still exist: a deleted one (a pending id the wake kept after its message was discarded) is never put back; the released ones are live (read above).
      const saved = await tx.select({ id: issueComments.id }).from(issueComments)
        .where(and(eq(issueComments.companyId, input.companyId), inArray(issueComments.id, wanted), isNull(issueComments.deletedAt))).orderBy(issueComments.createdAt, issueComments.id);
      const ordered = saved.map(row => row.id);
      await tx.update(agentWakeupRequests).set({
        status: "deferred_issue_execution", finishedAt: null, error: null, updatedAt: now,
        payload: withQueuedCommentIdsInWakePayload({ ...record(wake.payload), steeredWakeReleasedFromRun: run.id }, ordered),
      }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, input.companyId)));
      // The wake is a saved row again: tell the deferred-wake worker in this same transaction, or an idle chat keeps it until unrelated work happens to look.
      await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: wake.id });
    }
    // Every acknowledged message of a finished run is decided once: released, covered, or owned by the Stop path (the rule above).
    if (done.length > 0 || decided || failureOpen) {
      await tx.update(heartbeatRuns).set({ resultJson: { ...result, ...settledFailure, ...(done.length > 0 ? { steeredWakeReleases: released } : {}),
        ...(decided ? { steeredWakeReviewed: now.toISOString() } : {}) }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    }
    return done;
  });
}

/** Maximum failed releases before automatic recovery stops and the chat gets a notice. */
export const STEERED_WAKE_RELEASE_MAX_FAILURES = 5;

/**
 * A failed release's stored reason: a fixed code, never an error's text (a driver's message can quote a connection string or
 * a value). Only an attested database SQLSTATE or a known internal failure can supply a more specific code.
 */
export function steeredWakeReleaseFailureCode(error: unknown): string {
  for (let current: unknown = error, depth = 0; current && depth < 4; current = (current as { cause?: unknown }).cause, depth += 1) {
    const code = databaseClientErrorCode(current);
    if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) return `sqlstate_${code}`;
  }
  const message = error instanceof Error ? error.message : "";
  return message === "lock_timeout" || message === "connection_reset" ? message : "steered_wake_release_failed";
}

/** Whether the run's open failure record says the work gave up on it (a person or a repair takes it from there). */
export function steeredWakeReleaseGaveUp(resultJson: unknown): boolean {
  const failure = record(record(resultJson).steeredWakeReleaseFailure);
  return (typeof failure.gaveUpAt === "string" && failure.settledAt == null)
    || typeof record(record(resultJson).steeredWakeReleaseBudget).stoppedAt === "string";
}

/** Under the run lock, in the same commit that stops retries. Like a card-wait notice this is a system
 * comment, not an agent reply, and it never copies the person's message or the error. */
async function notifyReleaseStopped(db: Db, tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "resultJson">) {
  const result = record(run.resultJson);
  const ids = Object.entries(record(result.queuedSteeringAcknowledgements))
    .filter(([id, ack]) => record(ack).status === "acknowledged" && !stopOwns(result, id) && !record(result.steeredWakeReleases)[id])
    .map(([id]) => id);
  if (!ids.length) return;
  const [chat] = await tx.select({ id: issues.id }).from(issues)
    .innerJoin(issueComments, and(eq(issueComments.companyId, issues.companyId), eq(issueComments.issueId, issues.id)))
    .where(and(eq(issues.companyId, run.companyId), eq(issues.conversationAgentId, run.agentId),
      inArray(issueComments.id, ids), isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId),
      sql`${issueComments.authorUserId} is not null`)).limit(1);
  if (!chat) return;
  const body = "We couldn't confirm delivery of your follow-up. Automatic retries have stopped. If you still need an answer, please send it again.";
  const { issueService } = await import("./issues.js");
  await issueService(db).addComment(chat.id, body, {}, {
    authorType: "system", clientRequestId: `steered-release-stopped:${run.id}`,
    presentation: { kind: "system_notice", tone: "warning", title: body, detailsDefaultOpen: true, density: "compact" },
  }, tx);
}

/** A failed diagnostic write cannot refund a release. At the limit (including a restart after
 * the last reservation), finish only the notice, independently of the failed diagnostic field. */
export async function stopExhaustedSteeredWakeRelease(db: Db, scope: { companyId: string; runId: string }) {
  await db.transaction(async tx => {
    const where = and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId));
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(where).for("update");
    if (!run || run.resultJson?.steeredWakeReviewed || steeredWakeReleaseGaveUp(run.resultJson)) return;
    const budget = record(run.resultJson?.steeredWakeReleaseBudget);
    if (budget.count !== STEERED_WAKE_RELEASE_MAX_FAILURES) return;
    await notifyReleaseStopped(db, tx, run);
    const now = new Date();
    await tx.update(heartbeatRuns).set({ updatedAt: now, resultJson: { ...run.resultJson,
      steeredWakeReleaseBudget: { ...budget, stoppedAt: now.toISOString() } } }).where(where);
  });
}

/** Keep an append-only history alongside the summary. A failed notice rolls back the stop, never silently retiring the work. */
export async function recordSteeredWakeReleaseFailure(db: Db, input: { companyId: string; runId: string; error: unknown; now?: Date; notify?: boolean }): Promise<boolean> {
  const now = input.now ?? new Date();
  const code = steeredWakeReleaseFailureCode(input.error);
  return db.transaction(async tx => {
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("update");
    if (!run || run.resultJson?.steeredWakeReviewed) return true;
    const previous = record(record(run.resultJson).steeredWakeReleaseFailure);
    // A settled record starts a new episode; its history is kept under the new one.
    const open = Object.keys(previous).length > 0 && previous.settledAt == null;
    const count = (open && typeof previous.count === "number" ? previous.count : 0) + 1;
    const gaveUp = count >= STEERED_WAKE_RELEASE_MAX_FAILURES
      || record(run.resultJson?.steeredWakeReleaseBudget).count === STEERED_WAKE_RELEASE_MAX_FAILURES;
    const failure = {
      firstAt: open && typeof previous.firstAt === "string" ? previous.firstAt : now.toISOString(),
      firstCode: open && typeof previous.firstCode === "string" ? previous.firstCode : code,
      lastAt: now.toISOString(), lastCode: code, count,
      ...(gaveUp ? { gaveUpAt: open && typeof previous.gaveUpAt === "string" ? previous.gaveUpAt : now.toISOString() } : {}),
      history: [...(open && Array.isArray(previous.history) ? previous.history : []), { at: now.toISOString(), code }],
      episode: (typeof previous.episode === "number" ? previous.episode : Object.keys(previous).length > 0 ? 1 : 0) + (open ? 0 : 1),
      earlier: open ? previous.earlier : Object.keys(previous).length ? previous : undefined,
    };
    await tx.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ steeredWakeReleaseFailure: failure })}::jsonb`,
      updatedAt: now,
    }).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    if (gaveUp && !steeredWakeReleaseGaveUp(run.resultJson)) await notifyReleaseStopped(db, tx, run);
    if (input.notify !== false && !gaveUp) await notifySteeredWakeRelease(tx, { companyId: input.companyId, runId: input.runId });
    return gaveUp;
  });
}
