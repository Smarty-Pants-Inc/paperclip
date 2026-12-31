import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";
import { checkpointWait, fetching, notice } from "./checkpoint-notices.fork.js";
import { UnreadCheckpoint } from "./checkpoint-file.fork.js";
import { bounded, movedRuns, restoreMovedRun } from "./checkpoint-restore.fork.js";

type Run = typeof heartbeatRuns.$inferSelect;

// A start is still queued (including its original wake and session pointer)
// during every GET. A killed server leaves the exact same start dispatchable.
// Never spend the generic storage retry budget or produce a history entry.
export async function prepareQueuedConversation(db: Db, run: Run, issueId: string, progress: (message: string) => Promise<void>) {
  const previous = run.resultJson?.checkpointWait as { attempt: number; since: number; due: string | null } | undefined;
  const where = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.status, "queued"), sql`${heartbeatRuns.resultJson}->'checkpointWait'->>'due' is not distinct from ${previous?.due ?? null}::text`);
  // Before environment selection even a warm-only source must be available.
  // Include other tasks with the same session; the exact selected id is
  // fenced again at native admission (including restart and same-run retry).
  const runs = await bounded(db, tx => movedRuns(tx, sql`r.company_id=${run.companyId}::uuid and r.native_session_id in (
    select native_session_id from heartbeat_runs where company_id=${run.companyId}::uuid
    and native_issue_id=${issueId}::uuid and agent_id=${run.agentId}::uuid and native_session_id is not null)`));
  if (runs.length) {
    const fetchingTimer = setTimeout(() => void progress(fetching).catch(() => {}), 3_000);
    try {
      for (const source of runs) await restoreMovedRun(db, source);
    } catch (error) {
      const kind = error instanceof UnreadCheckpoint ? error.kind : "away";
      const now = Date.now(), since = previous?.since ?? now;
      const brief = kind === "away" && now - since < 300_000;
      const attempt = (previous?.attempt ?? 0) + (brief ? 0 : 1);
      if (attempt >= 36) return "exhausted";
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
