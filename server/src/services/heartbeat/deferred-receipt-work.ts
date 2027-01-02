import { hostname } from "node:os";
import { PROCESS_IDENTITY_RECORDED } from "../native-process-start-events.js";
import { currentProcessSpaceHash } from "../controller-process-identity.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { notStopHeldAnswer } from "../../lib/person-stop-answer-hold.js";
import { PersistedExecutionWaitRefusal } from "../deferred-execution-wait.js";
import { pendingSteeredWakeReleases } from "../pending-steered-wake-release.js";
import { and, asc, eq, gt, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { systemWaitSql, assignmentWakePayloadSql, nativeStatusWakeNotHeldByCompanyPauseSql, type DeferredExecutionScope, type DeferredReceiptRecoveryOptions } from "../deferred-execution-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { dependencyResolvedWakePayloadSql } from "../issue-dependency-wakeups.js";
import { DEFERRED_CHAT_WAKE_RETRY_KEY, deferredChatWakeNextAttemptAt } from "../durable-chat-wakeup.js";

type Entry = { id: string; companyId: string; steeredRunId?: string; dueAt: number; immediate: boolean; operatorRetry?: boolean; forced?: boolean; gateCleared?: boolean };
type NativeIntentOptions = DeferredExecutionScope & {
  onDeferredDeadline(at: number): void;
  onError(error: unknown): void;
};

export function registerDeferredReceiptWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  owner: {
    resume(scope: DeferredReceiptRecoveryOptions): Promise<unknown>;
    settleTaskChat(scope: DeferredExecutionScope): Promise<unknown>;
    createNativeBatch(): (scope: NativeIntentOptions) => Promise<unknown>;
    schedulingSuppressed(): Promise<boolean>;
    subscribeRefresh?(refresh: () => void): () => void;
  },
  canRun: () => boolean,
) {
  let unsubscribeRefresh: (() => void) | undefined;
  function releaseRefresh() {
    unsubscribeRefresh?.();
    unsubscribeRefresh = undefined;
  }
  function register(kind: "deferred" | "task_chat" | "native") {
    const cursors = new Map<string, string>();
    let enabled = false;
    let dispatchNative: ReturnType<typeof owner.createNativeBatch>;
    const queue = kind === "deferred" ? DELIVERY_QUEUES.deferredExecutionReceipts
      : kind === "task_chat" ? DELIVERY_QUEUES.taskRetryReceiptSettlement : DELIVERY_QUEUES.nativeStatusWakeIntents;
    return registerScopedDeadlineWork<Entry, DeferredExecutionScope>(coordinator, {
      queue,
      resetScan: () => cursors.clear(),
      // Fork: a saved wait can need the source host's process proof. Use the same run keys
      // as execution-blocker, then let ordinary admission recheck the blocker and identity.
      localHints: kind !== "deferred" ? undefined : async () => {
        const rows = await db.execute<{ companyId: string; requestId: string }>(sql`
          select w.company_id as "companyId", w.id as "requestId" from agent_wakeup_requests w
          where w.status = 'deferred_issue_execution' and exists (
            select from (select ${canonicalExecutionUuid(sql`coalesce(a.evidence->>'runId', a.evidence->>'sourceRunId')`)} as id
              from issue_recovery_actions a where a.company_id = w.company_id
                and a.source_issue_id = ${canonicalExecutionUuid(sql`w.payload->>'issueId'`)}
              union all select ${canonicalExecutionUuid(sql`w.payload#>>'{taskRetry,sourceRunId}'`)}) src
            join heartbeat_runs r on r.id = src.id where r.company_id = w.company_id and r.agent_id = w.agent_id
              and (r.process_pid is not null or r.process_group_id is not null)
              and (r.process_host_hash = ${currentProcessSpaceHash()} or (r.process_host_hash is null and exists (
                select from heartbeat_run_events e where e.run_id = r.id and e.source_event_id is null
                  and e.event_type = ${PROCESS_IDENTITY_RECORDED} and e.payload->>'targetKind' = 'local'
                  and e.payload->>'hostname' = ${hostname()}))))`);
        return rows.map(row => JSON.stringify(row));
      },
      batchSize: kind === "native" ? 100 : undefined,
      reconstructionIntervalMs: 30_000,
      beforePass: async () => {
        enabled = !(await owner.schedulingSuppressed());
        if (kind === "native") dispatchNative = owner.createNativeBatch();
      },
      decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint),
      matches: (entry, scope) => !scope || entry.companyId === scope.companyId && (!scope.requestId || entry.id === scope.requestId)
        && (!scope.steeredRunId || entry.steeredRunId === scope.steeredRunId),
      // A busy company can invalidate a paginated scan before the pending
      // batch drains. Keep unread ready receipts ahead of freshly reloaded
      // receipts already checked; actual wait/claim deadlines still replace
      // unless a gate-cleared targeted hint already promoted this receipt.
      mergeEntry: (pending, loaded) => pending.gateCleared && !loaded.gateCleared
        ? { ...loaded, dueAt: Math.min(pending.dueAt, loaded.dueAt), immediate: true, forced: true, gateCleared: true }
        : pending.immediate && loaded.immediate
          ? { ...loaded, dueAt: Math.min(pending.dueAt, loaded.dueAt) } : loaded,
      priority: entry => entry.operatorRetry ? 2 : entry.gateCleared ? 1 : 0,
      onStop: releaseRefresh,
      load: async scope => {
        // A note has its own key. Recheck just that row, not every receipt of the company.
        if (kind === "deferred" && scope?.steeredRunId) return enabled ? [{ id: `release:${scope.steeredRunId}`,
          companyId: scope.companyId, steeredRunId: scope.steeredRunId, dueAt: Date.now(), immediate: true }] : [];
        const key = scope ? JSON.stringify({ companyId: scope.companyId, requestId: scope.requestId }) : "*";
        if (!enabled) { cursors.delete(key); return []; }
        const cursor = cursors.get(key);
        const operatorRetry = sql`coalesce(${agentWakeupRequests.reason}, '') = 'task_retry'
          and coalesce(${agentWakeupRequests.requestedByActorType}, '') = 'user'`;
        const columns = { id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId,
          status: agentWakeupRequests.status, updatedAt: agentWakeupRequests.updatedAt,
          claimedAt: agentWakeupRequests.claimedAt, error: agentWakeupRequests.error,
          operatorRetry: sql<boolean>`${operatorRetry}`,
          chatRetryAt: sql<string | null>`${agentWakeupRequests.payload} #>> ${`{${DEFERRED_CHAT_WAKE_RETRY_KEY},nextAttemptAt}`}`,
          delayed: sql<boolean>`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null
            or ${agentWakeupRequests.payload}->'executionWait' is not null`,
          executionWait: sql<unknown>`${agentWakeupRequests.payload}->'executionWait'`,
          interruptedLegacy: kind === "deferred"
            ? sql<boolean>`(${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null
              or ${agentWakeupRequests.payload}->'executionWait' is not null)
              and exists (select 1 from heartbeat_runs r
                where r.company_id = ${agentWakeupRequests.companyId} and r.agent_id = ${agentWakeupRequests.agentId}
                  and r.runtime_mode = 'legacy' and r.status = 'cancelled'
                  and r.result_json->>'queuedCommentInterruptQueueId' = ${agentWakeupRequests.id}::text)`
            : sql<boolean>`false`,
          queuedCommentInterrupt: sql<boolean>`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
        };
        const eligible = and(
          scope ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
          scope?.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
          sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
          kind === "native" ? and(
            eq(agentWakeupRequests.requestedByActorType, "system"),
            eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
            sql`${agentWakeupRequests.status} IN ('queued', 'claimed')`,
            isNull(agentWakeupRequests.runId),
            nativeStatusWakeNotHeldByCompanyPauseSql,
          ) : and(sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, notStopHeldAnswer,
            kind === "task_chat" ? and(eq(agentWakeupRequests.reason, "task_retry"),
              sql`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' is not null`) : or(
              eq(agentWakeupRequests.reason, "task_retry"),
              sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
              sql`${agentWakeupRequests.payload}->'executionWait' is not null`,
              sql`jsonb_typeof(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}') = 'array'
                and ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' <> '[]'::jsonb`,
              sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
              sql`${agentWakeupRequests.payload}->>'mutation' = 'annotation_reaction'`,
              dependencyResolvedWakePayloadSql,
              assignmentWakePayloadSql, systemWaitSql,
              sql`exists (select 1 from heartbeat_runs r where r.company_id = ${agentWakeupRequests.companyId}
                and r.runtime_mode = 'legacy' and r.status = 'cancelled'
                and r.result_json->>'queuedCommentInterruptQueueId' = ${agentWakeupRequests.id}::text)`,
              // A failed turn's retry saved behind its run's lock: released or closed out once the hold that run's
              // release opened settles (resumeDeferredExecutionReceipts, the settled-hold pass).
              sql`${agentWakeupRequests.requestedByActorId} like 'native-status-wake-dispatch:%'`,
            )),
        );
        const prioritized = kind === "deferred" && !cursor
          ? await db.select(columns).from(agentWakeupRequests).where(and(eligible, operatorRetry))
            .orderBy(asc(agentWakeupRequests.id)).limit(100)
          : [];
        const rows = await db.select(columns).from(agentWakeupRequests).where(and(eligible,
          cursor ? gt(agentWakeupRequests.id, cursor) : undefined))
          .orderBy(asc(agentWakeupRequests.id)).limit(100);
        const complete = rows.length < 100;
        if (complete) cursors.delete(key); else cursors.set(key, rows.at(-1)!.id);
        // Reconstruct on startup and company hints even when all the turn's wakes are cancelled.
        const releases = kind === "deferred" && !scope?.requestId && !cursor ? await pendingSteeredWakeReleases(db, scope) : [];
        const now = Date.now();
        const receipts: Entry[] = [...prioritized, ...rows].map(row => {
          const forced = kind === "deferred" && scope?.requestId === row.id;
          const gateCleared = forced && scope?.immediate === true;
          const chatRetryAt = kind === "deferred" && !forced && row.chatRetryAt ? Date.parse(row.chatRetryAt) : NaN;
          const deadline = kind === "native" && row.status === "claimed" && row.claimedAt ? row.claimedAt.getTime() + 60_000
            : kind === "native" && row.error ? row.updatedAt.getTime() + 30_000
            : kind === "deferred" && !gateCleared && row.delayed && !row.interruptedLegacy
              && !(!row.queuedCommentInterrupt && expeditedSinceLastUpdate(row.executionWait, row.updatedAt))
              ? Math.max(row.updatedAt.getTime() + 30_000, chatRetryAt || 0)
            : Number.isFinite(chatRetryAt) ? chatRetryAt
            : null;
          const immediate = deadline === null || deadline <= now;
          return { id: row.id, companyId: row.companyId, dueAt: immediate ? now : deadline, immediate,
            operatorRetry: kind === "deferred" && row.operatorRetry, forced, gateCleared };
        });
        for (const run of releases) receipts.push({ id: `release:${run.id}`, companyId: run.companyId, steeredRunId: run.id, immediate: true, dueAt: now });
        return { rows: receipts, complete };
      },
      check: async entry => {
        if (!enabled) return null;
        if (kind !== "task_chat" && !entry.steeredRunId) {
          const [current] = await db.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload,
            updatedAt: agentWakeupRequests.updatedAt, claimedAt: agentWakeupRequests.claimedAt, error: agentWakeupRequests.error,
            interruptedLegacy: kind === "deferred"
              ? sql<boolean>`${agentWakeupRequests.status} = 'deferred_issue_execution'
                and (${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null
                  or ${agentWakeupRequests.payload}->'executionWait' is not null)
                and exists (select 1 from heartbeat_runs r
                  where r.company_id = ${agentWakeupRequests.companyId} and r.agent_id = ${agentWakeupRequests.agentId}
                    and r.runtime_mode = 'legacy' and r.status = 'cancelled'
                    and r.result_json->>'queuedCommentInterruptQueueId' = ${agentWakeupRequests.id}::text)`
              : sql<boolean>`false`,
          }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, entry.companyId),
            eq(agentWakeupRequests.id, entry.id), kind === "native" ? nativeStatusWakeNotHeldByCompanyPauseSql : notStopHeldAnswer));
          if (!current) return null;
          const chatRetryAt = kind === "deferred" && !entry.forced && current.status === "deferred_issue_execution"
            ? deferredChatWakeNextAttemptAt(current.payload) : null;
          const delayedDue = kind === "native" && current.status === "claimed" && current.claimedAt
            ? current.claimedAt.getTime() + 60_000
            : kind === "native" && current.status === "queued" && current.error ? current.updatedAt.getTime() + 30_000
              : kind === "deferred" && !entry.gateCleared && current.status === "deferred_issue_execution" && !current.interruptedLegacy
                && (current.payload?.queuedCommentInterrupt
                  || (current.payload?.executionWait && !expeditedSinceLastUpdate(current.payload.executionWait, current.updatedAt)))
                ? current.updatedAt.getTime() + 30_000 : null;
          const due = chatRetryAt === null ? delayedDue : Math.max(delayedDue ?? 0, chatRetryAt);
          if (due !== null && due > Date.now()) return { ...entry, dueAt: due, immediate: false };
        }
        const errors: unknown[] = [];
        let next: number | null = null;
        const scope = { companyId: entry.companyId, requestId: entry.id };
        if (kind === "native") await dispatchNative({ ...scope,
          onDeferredDeadline: at => { next = next === null ? at : Math.min(next, at); },
          onError: error => { errors.push(error); },
        });
        else if (kind === "task_chat") await owner.settleTaskChat(scope);
        else {
          const failed = (error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) errors.push(error); };
          const target = entry.steeredRunId ? { companyId: entry.companyId, steeredRunId: entry.steeredRunId } : scope;
          try { await owner.resume({ ...target, onError: failed,
            onDeferredDeadline: at => { next = next === null ? at : Math.min(next, at); } }); }
          catch (error) { failed(error); }
        }
        if (errors.length) throw new AggregateError(errors, `Deferred receipt ${entry.id} could not settle`);
        return next === null ? null : { ...entry, dueAt: next, immediate: false, forced: false, gateCleared: false };
      },
    }, canRun);
  }
  const workers = [register("deferred"), register("task_chat"), register("native")];
  unsubscribeRefresh = owner.subscribeRefresh?.(() => { for (const worker of workers) worker.refresh(); });
  return { ready: Promise.all(workers.map(worker => worker.ready)),
    wake() { for (const worker of workers) worker.invalidate(); },
    async stop() { await Promise.all(workers.map(worker => worker.stop())); } };
}

/** A wait whose hold was settled for a person's input is due at once, for the
 * one pass after it was marked; any later update brings the spacing back. */
function expeditedSinceLastUpdate(wait: unknown, updatedAt: Date) {
  const expediteAt = wait && typeof wait === "object" ? (wait as { expediteAt?: unknown }).expediteAt : undefined;
  return typeof expediteAt === "number" && expediteAt >= updatedAt.getTime();
}
