import { and, eq, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { outsideAgentDispatch } from "../agent-start-lock.js";
import { notifyQueuedRunDispatch, notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";
import { checkpointWait, fetching, notice } from "./checkpoint-notices.fork.js";
import { UnreadCheckpoint } from "./checkpoint-file.fork.js";
import { bounded, movedRuns, restoreMovedRun } from "./checkpoint-restore.fork.js";

type Run = typeof heartbeatRuns.$inferSelect;

// A start is still queued (including its original wake and session pointer)
// during every GET. A killed server leaves the exact same start dispatchable.
// Never spend the generic storage retry budget or produce a history entry.
const fetchingRuns = new WeakMap<Db, Set<string>>();

export async function prepareQueuedConversation(db: Db, run: Run, issueId: string,
  progress: (message: string) => Promise<void>, requeue: () => void) {
  const jobs = fetchingRuns.get(db) ?? new Set<string>();
  if (jobs.has(run.id)) return "fetching";
  fetchingRuns.set(db, jobs);
  jobs.add(run.id);
  // A dispatch pass owns a cross-server agent lock and sometimes a server
  // start slot. Give the entire batch one budget, never one per piece.
  const work = outsideAgentDispatch(() => prepare(db, run, issueId, progress))
    .finally(() => jobs.delete(run.id));
  let timer: NodeJS.Timeout | undefined;
  try {
    const result = await Promise.race([work, new Promise<"fetching">(resolve => {
      timer = setTimeout(() => resolve("fetching"), 1_000);
    })]);
    if (result === "fetching") {
      const wake = async () => {
        try { await db.transaction(tx => notifyQueuedRunDispatch(tx, { companyId: run.companyId, agentId: run.agentId })); }
        finally { requeue(); }
      };
      outsideAgentDispatch(() => { void work.then(wake, wake).catch(() => {}); });
    }
    return result;
  } finally { clearTimeout(timer); }
}

async function prepare(db: Db, run: Run, issueId: string, progress: (message: string) => Promise<void>) {
  const previous = run.resultJson?.checkpointWait as { attempt: number; since: number; due: string | null } | undefined;
  const where = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.status, "queued"), sql`${heartbeatRuns.resultJson}->'checkpointWait'->>'due' is not distinct from ${previous?.due ?? null}::text`);
  // Follow the selected session pointer, never an inventory of this
  // agent's past conversations. Native admission fences the final choice.
  const context = run.contextSnapshot;
  const pin = context?.preTurnRetrySession as { receivingRunId?: string; sessionId?: string } | undefined;
  const selected = run.nativeSessionId ?? (pin?.receivingRunId === run.id ? pin.sessionId : null)
    ?? (context?.resumeSessionParams as { sessionId?: string } | undefined)?.sessionId;
  const session = typeof selected === "string" && isUuidLike(selected) ? sql`${selected}::uuid` : sql`(
    select case when s.session_params_json->>'sessionId' ~* '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      then (s.session_params_json->>'sessionId')::uuid end
    from agent_task_sessions s where s.company_id=${run.companyId}::uuid and s.agent_id=${run.agentId}::uuid
      and s.adapter_type='paperclip_runner' and s.task_key=${issueId} and s.last_run_id is not null)`;
  const runs = context?.forceFreshSession === true && !selected ? [] : await bounded(db, tx =>
    movedRuns(tx, sql`r.company_id=${run.companyId}::uuid and r.native_session_id=${session}
      and r.agent_id=${run.agentId}::uuid and r.native_issue_id=${issueId}::uuid`));
  if (runs.length) {
    if (previous && previous.attempt >= 36) return "exhausted";
    const fetchingTimer = setTimeout(() => void progress(fetching).catch(() => {}), 3_000);
    try {
      for (const source of runs) await restoreMovedRun(db, source);
    } catch (error) {
      const kind = error instanceof UnreadCheckpoint ? error.kind : "away";
      const now = Date.now(), since = previous?.since ?? now;
      const brief = kind === "away" && now - since < 300_000;
      const attempt = (previous?.attempt ?? 0) + (brief ? 0 : 1);
      if (attempt >= 36) {
        // A slow failure can outlive its dispatch pass. The next claimant
        // must see exhaustion, not start another unbounded download.
        const [ended] = await db.update(heartbeatRuns).set({
          resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{checkpointWait,attempt}', '36'::jsonb)`,
        }).where(where).returning({ id: heartbeatRuns.id });
        return ended ? "exhausted" : "waiting";
      }
      const minutes = attempt <= 10 ? 1 : [5, 15, 30][attempt - 11] ?? 60;
      const due = new Date(now + (brief ? 10_000 : minutes * 60_000));
      const state = { attempt, since, due: due.toISOString(), original: previous ? undefined : run.scheduledRetryAt };
      const message = notice(kind, brief);
      const parked = await db.transaction(async tx => {
        await notifyScheduledRetryDispatch(tx, { companyId: run.companyId, runId: run.id });
        const [saved] = await tx.update(heartbeatRuns).set({
          status: "scheduled_retry", scheduledRetryAt: due, updatedAt: new Date(),
          error: message, errorCode: checkpointWait,
          resultJson: sql`jsonb_set(coalesce(${heartbeatRuns.resultJson},'{}'::jsonb), '{checkpointWait}',
            coalesce(${heartbeatRuns.resultJson}->'checkpointWait','{}'::jsonb) || ${JSON.stringify(state)}::jsonb)`,
        }).where(where).returning({ id: heartbeatRuns.id });
        return saved;
      });
      if (parked) await progress(message);
      return "waiting";
    } finally { clearTimeout(fetchingTimer); }
  }
  if (previous) {
    const [ready] = await db.update(heartbeatRuns).set({ error: null, errorCode: null,
      scheduledRetryAt: sql`(${heartbeatRuns.resultJson} #>> '{checkpointWait,original}')::timestamptz`,
      resultJson: sql`nullif(${heartbeatRuns.resultJson} - 'checkpointWait', '{}'::jsonb)`,
    }).where(where).returning();
    if (!ready) return "waiting";
    Object.assign(run, ready);
  }
  return "ready";
}
