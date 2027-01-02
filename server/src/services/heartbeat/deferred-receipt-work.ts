import { hostname } from "node:os";
import { PROCESS_IDENTITY_RECORDED } from "../native-process-start-events.js";
import { currentProcessSpaceHash } from "../controller-process-identity.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { notStopHeldAnswer } from "../../lib/person-stop-answer-hold.js";
import { PersistedExecutionWaitRefusal } from "../deferred-execution-wait.js";
import { pendingSteeredWakeReleases } from "../pending-steered-wake-release.js";
import { and, asc, eq, gt, isNull, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, agents, companies, issueComments, issues, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { processExists } from "../controller-process-identity.js";
import { systemWaitSql, assignmentWakePayloadSql, nativeStatusWakeNotHeldByCompanyPauseSql, type DeferredExecutionScope, type DeferredReceiptRecoveryOptions } from "../deferred-execution-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { dependencyResolvedWakePayloadSql } from "../issue-dependency-wakeups.js";
import { DEFERRED_CHAT_WAKE_RETRY_KEY, deferredChatWakeNextAttemptAt } from "../durable-chat-wakeup.js";

type Entry = { id: string; companyId: string; steeredRunId?: string; dueAt: number; immediate: boolean; operatorRetry?: boolean; forced?: boolean; gateCleared?: boolean };
type NativeIntentOptions = DeferredExecutionScope & {
  onDeferredDeadline(at: number): void;
  onError(error: unknown): void;
};

/** A start on hold that this many tries in a row left as it was is tried less often. */
const VAIN_TRIES = 3;
const VAIN_TRY_PAUSES_MS = [5 * 60_000, 15 * 60_000, 30 * 60_000];

/** What decides whether a saved start can go: while it reads the same, another
 * try ends as the last one did. Null, so tried at every pass, for whatever a
 * person waits for (their request, answer, Retry or interrupt, a wake that
 * carries their message, or one beside their saved request on the same task)
 * and for a wait on another gate than execution recovery. With it the task's
 * last runs: only this server knows whether it still works on an ended one, and
 * only a look at this machine whether its process still lives.
 * Many writers of a hold, a lease or a completion record leave updated_at alone,
 * and other code reads that time, so what was written counts here: every write of
 * the last two, and a hold's content without the marks that a waiting hold's own
 * checks renew. */
type LastRun = [id: string, version: string | null, leased: boolean | null, pid: number | null, group: number | null];
const heldStartState = (() => {
  const wake = agentWakeupRequests, task = sql`saved.task`;
  // PostgreSQL unpacks the payload at each use, which can be once for every row it compares: so use it once, first.
  const saved = sql`select body, issue_id, case when issue_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then issue_id::uuid end as task
    from (select ${wake.payload}::text as body, ${wake.payload}->>'issueId' as issue_id) payload`;
  const latest = (table: string, column: string, on: SQL) =>
    sql`(select max(t.${sql.identifier(column)}) from ${sql.identifier(table)} t where t.company_id = ${wake.companyId} and ${on})`;
  const written = (table: string) => sql`(select md5(string_agg(t.xmin::text, ',' ORDER BY t.xmin::text)) from ${sql.identifier(table)} t
        where t.company_id = ${wake.companyId} and t.issue_id = ${task})`;
  // Named once here as well: each use of the evidence unpacks it.
  const renewed = ["freshContinuationCheck,checks", "freshContinuationCheck,checkedAt", "freshContinuationCheck,nextCheckAt", "freshContinuationCheck,progressAt",
    "retainedSourceFallbackCheck,checks", "retainedSourceFallbackCheck,checkedAt", "retainedSourceFallbackCheck,nextCheckAt", "systemRecoveryActiveAt",
    "continuationDeliveryAttemptedAt", "continuationDeliveryRetryAt", "continuationDeliveryAgentWaits"];
  const holds = sql`(select md5(string_agg(concat_ws('|', t.id, t.updated_at, t.status, t.outcome,
          t.evidence ${sql.raw(renewed.map(path => `#- '{${path}}'`).join(" "))}), ',' ORDER BY t.id))
        from issue_recovery_actions t where t.company_id = ${wake.companyId} and t.source_issue_id = ${task})`;
  const state = sql`(with saved as materialized (${saved}) select case when ${wake.requestedByActorType} in ('agent', 'system')
      and coalesce(${wake.idempotencyKey}, '') not like 'chat-inbound:%' and coalesce(${wake.reason}, '') <> 'task_retry'
      and coalesce(${wake.payload}->>'mutation', '') not in ('interaction', 'annotation_reaction')
      and ${wake.payload}->'queuedCommentInterrupt' is null
      and coalesce(${wake.payload}#>>'{executionWait,reason}', 'execution_recovery') = 'execution_recovery'
      and not exists (select 1 from ${wake} other where other.company_id = ${wake.companyId}
        and other.status = 'deferred_issue_execution' and other.payload->>'issueId' = saved.issue_id
        and (other.requested_by_actor_type is distinct from 'agent' and other.requested_by_actor_type is distinct from 'system'
          or other.idempotency_key like 'chat-inbound:%'))
      and not exists (select 1 from ${issueComments} c where c.company_id = ${wake.companyId} and c.issue_id = ${task}
        and c.author_user_id is not null and position(c.id::text in saved.body) > 0)
    then jsonb_build_array(concat_ws('|', md5(saved.body),
      (select i.xmin::text from ${issues} i where i.company_id = ${wake.companyId} and i.id = ${task}),
      (select concat_ws(',', a.status, a.lifecycle_state, md5(a.runtime_config::text)) from ${agents} a where a.company_id = ${wake.companyId} and a.id = ${wake.agentId}),
      (select co.status from ${companies} co where co.id = ${wake.companyId}),
      ${holds},
      ${latest("issue_comments", "created_at", sql`t.issue_id = ${task}`)},
      ${written("environment_leases")},
      ${written("native_run_finalizations")},
      ${latest("issue_tree_holds", "updated_at", sql`true`)}),
      (select jsonb_agg(jsonb_build_array(r.id, r.version, r.leased, r.process_pid, r.process_group_id)) from (
        select t.id, case when t.finished_at is not null then t.xmin::text end as version, t.controller_lease_expires_at > now() as leased, t.process_pid, t.process_group_id
        from heartbeat_runs t where t.company_id = ${wake.companyId} and t.issue_id = ${task} ORDER BY t.created_at DESC LIMIT 20) r)) end from saved)`;
  // Nested once: a select from one table drops the table's name from the columns of its own fields.
  return sql<[string, LastRun[] | null] | null>`${state}`;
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
    worksOn?(runId: string): boolean;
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
      // Fork: a gate that opened names one receipt, which is read by its id. A second gate can open seconds after the first (the stopped
      // run ends, then its agent is ready), and the message must not wait for the rest of the interval then.
      reconstructionIntervalMs: scope => scope?.requestId && scope.immediate ? 0 : 30_000,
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
        });
        for (const run of releases) receipts.push({ id: `release:${run.id}`, companyId: run.companyId, steeredRunId: run.id, immediate: true, dueAt: now });
        return { rows: receipts, complete };
      },
      check: async entry => {
        if (!enabled) return null;
        let state: string | null = null;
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
            held: kind === "deferred" ? heldStartState : sql<null>`null`,
          }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, entry.companyId),
            eq(agentWakeupRequests.id, entry.id), kind === "native" ? nativeStatusWakeNotHeldByCompanyPauseSql : notStopHeldAnswer));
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
          const mayStillWork = ([id, version, , pid, group]: LastRun) => version !== null
            && (owner.worksOn?.(id) || pid !== null && processExists(pid) || group !== null && processExists(-group));
          state = current.held && !current.held[1]?.some(mayStillWork) ? JSON.stringify(current.held) : null;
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
          const target = entry.steeredRunId ? { companyId: entry.companyId, steeredRunId: entry.steeredRunId } : scope;
          try { await owner.resume({ ...target, onError: failed,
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
