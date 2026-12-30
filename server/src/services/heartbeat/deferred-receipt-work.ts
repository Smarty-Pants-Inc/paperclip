import { PersistedExecutionWaitRefusal } from "../deferred-execution-wait.js";
import { and, asc, eq, gt, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, issueComments, issues, issueWatchdogs, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { assignmentWakePayloadSql, nativeStatusWakeNotHeldByCompanyPauseSql, type DeferredExecutionScope, type DeferredReceiptRecoveryOptions } from "../deferred-execution-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { dependencyResolvedWakePayloadSql } from "../issue-dependency-wakeups.js";
import { DEFERRED_CHAT_WAKE_RETRY_KEY, deferredChatWakeNextAttemptAt } from "../durable-chat-wakeup.js";

type Entry = { id: string; companyId: string; dueAt: number; immediate: boolean; operatorRetry?: boolean; forced?: boolean; gateCleared?: boolean };
type NativeIntentOptions = DeferredExecutionScope & {
  onDeferredDeadline(at: number): void;
  onError(error: unknown): void;
};

/** A start on hold that this many tries in a row left as it was is tried less often. */
const VAIN_TRIES = 3;
const VAIN_TRY_PAUSES_MS = [5 * 60_000, 15 * 60_000, 30 * 60_000];

/** What a start on hold is remembered by: its own content and its task's row, and
 * only while the task is done or cancelled and a release could do no more than close
 * the start out. Null for every other start, which is tried at every pass.
 * PLAIN_START lists what may pause; a kind that isn't in it keeps being tried. Left
 * out because a release can begin them while the closed task's row stands still, as
 * soon as what they wait behind is gone: an agent's message sent to take the task up
 * again (resumeIntent), a reopening by a comment, whatever carries a person's message
 * or answer, the report of the first onboarding task, and a mention of an agent who
 * isn't the task's own. A release goes through all that waits on the task, so one of
 * these keeps the others beside it going too. Chats stay out as a whole, and so does
 * a company with a task watchdog: its review of a finished task (or of one above it)
 * waits until no start is saved there, so closing one out late would hold it up.
 * The one plain kind is an agent's message to the task's own agent. If the task is
 * reopened while it rests, the next turn takes it along. A system's start, a mention
 * or an assignment would stay saved behind that turn, a later message would be joined
 * into it, and when the turn closes the task again the message would be closed out too. */
const heldStartState = (() => {
  const wake = agentWakeupRequests;
  const PLAIN_START = sql`line.requested_by_actor_type = 'agent' and line.agent_id = task.assignee_agent_id
        and line.reason in ('issue_commented', 'issue_execution_deferred')
        and coalesce(line.payload#>>'{_paperclipWakeContext,wakeReason}', line.reason) = 'issue_commented'
        and line.payload#>'{_paperclipWakeContext,wakeCommentIds}' <> '[]'::jsonb
        and coalesce(line.payload->>'mutation', 'comment') in ('comment', 'update')
        and coalesce(line.payload#>>'{executionWait,reason}', 'execution_recovery') = 'execution_recovery'
        and line.payload#>'{_paperclipWakeContext,resumeIntent}' is null and line.payload->'queuedCommentInterrupt' is null
        and line.payload->'preDispatchInputOnly' is null and coalesce(line.idempotency_key, '') not like 'chat-inbound:%'`;
  // PostgreSQL unpacks a payload at each use, which can be once for every comment it is compared with: so once, first.
  const state = sql`(select concat_ws('|', task.xmin, own.content)
    from (select ${wake.payload}->>'issueId' as task_id, md5(${wake.payload}::text) as content offset 0) own, ${issues} task
    where task.company_id = ${wake.companyId}
      and task.id = case when own.task_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then own.task_id::uuid end
      and task.status in ('done', 'cancelled') and task.conversation_agent_id is null
      and task.origin_kind not in ('onboarding_first_task', 'chat_channel')
      and not exists (select 1 from ${issueWatchdogs} watch where watch.company_id = ${wake.companyId} and watch.status = 'active')
      and not exists (select 1 from ${wake} line cross join lateral (select line.payload::text as body offset 0) saved
        where line.company_id = ${wake.companyId} and line.status = 'deferred_issue_execution'
          and line.payload->>'issueId' = own.task_id and ((${PLAIN_START}) is not true
            or exists (select 1 from ${issueComments} said where said.company_id = ${wake.companyId} and said.issue_id = task.id
              and said.author_user_id is not null and position(said.id::text in saved.body) > 0))))`;
  // Nested once: a select from one table drops the table's name from the columns of its own fields.
  return sql<string | null>`${state}`;
})();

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
    /** The tries in a row that changed nothing, by company and saved start; this process's own memory. */
    const vain = new Map<string, { state: string; tries: number; until: number }>();
    const memoryKey = (start: { companyId: string; id: string }) => `${start.companyId}:${start.id}`;
    let enabled = false;
    let dispatchNative: ReturnType<typeof owner.createNativeBatch>;
    const queue = kind === "deferred" ? DELIVERY_QUEUES.deferredExecutionReceipts
      : kind === "task_chat" ? DELIVERY_QUEUES.taskRetryReceiptSettlement : DELIVERY_QUEUES.nativeStatusWakeIntents;
    return registerScopedDeadlineWork<Entry, DeferredExecutionScope>(coordinator, {
      queue,
      batchSize: kind === "native" ? 100 : undefined,
      reconstructionIntervalMs: 30_000,
      beforePass: async () => {
        enabled = !(await owner.schedulingSuppressed());
        if (kind === "native") dispatchNative = owner.createNativeBatch();
      },
      decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint),
      matches: (entry, scope) => !scope || entry.companyId === scope.companyId && (!scope.requestId || entry.id === scope.requestId),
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
          ) : and(sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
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
              assignmentWakePayloadSql,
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
        const now = Date.now();
        return { rows: [...prioritized, ...rows].map(row => {
          const forced = kind === "deferred" && scope?.requestId === row.id;
          const gateCleared = forced && scope?.immediate === true;
          // Something named this start: it is tried at once, whatever came of the last tries.
          if (forced) vain.delete(memoryKey(row));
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
        }), complete };
      },
      check: async entry => {
        if (!enabled) return null;
        let state: string | null = null;
        if (kind !== "task_chat") {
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
            held: kind === "deferred" ? heldStartState : sql<null>`null`,
          }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, entry.companyId),
            eq(agentWakeupRequests.id, entry.id), kind === "native" ? nativeStatusWakeNotHeldByCompanyPauseSql : undefined));
          if (!current || current.status !== "deferred_issue_execution") vain.delete(memoryKey(entry));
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
          state = current.held;
          const last = vain.get(memoryKey(entry));
          if (last && last.state === state && last.until > Date.now()) return { ...entry, dueAt: last.until, immediate: false };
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
          try { await owner.resume({ ...scope, onError: failed,
            onDeferredDeadline: at => { next = next === null ? at : Math.min(next, at); } }); }
          catch (error) { failed(error); }
        }
        if (errors.length) throw new AggregateError(errors, `Deferred receipt ${entry.id} could not settle`);
        if (state === null) vain.delete(memoryKey(entry));
        else {
          const last = vain.get(memoryKey(entry)), tries = last?.state === state ? last.tries + 1 : 1;
          if (vain.size >= 5_000) vain.clear();
          vain.set(memoryKey(entry), { state, tries, until: tries < VAIN_TRIES ? 0
            : Date.now() + VAIN_TRY_PAUSES_MS[Math.min(tries - VAIN_TRIES, VAIN_TRY_PAUSES_MS.length - 1)]! });
        }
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
