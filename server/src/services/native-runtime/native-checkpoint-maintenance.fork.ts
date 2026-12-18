import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import type { Config } from "../../config.js";
import { logger } from "../../middleware/logger.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { readRunControllerReadiness } from "../run-start-handover.js";
import { readTaskDrain } from "../task-admission.js";
import { NATIVE_HARNESS_BACKUP_EXPIRATION_INTERVAL_MS, nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { compactSettledNativeRunnerCheckpoints } from "./native-runner-checkpoint-compaction.js";
import { loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";

const INTERVAL_MS = 60_000;

type Options = Pick<Config, "nativeCheckpointCompactionEnabled" | "nativeCheckpointCompactionMaxRuns"
  | "nativeCheckpointCompactionMaxBytes" | "nativeCheckpointCompactionMaxHeaders" | "nativeHarnessBackupExpirationEnabled"
  | "nativeHarnessBackupPeriodicExpirationEnabled" | "nativeHarnessBackupExpirationDays" | "nativeHarnessBackupExpirationDryRun">;

// Same election as agent timers. A different controller may take the next page;
// safety comes from the run locks, not from the in-memory scan position.
function ownsTimer() {
  if (!crossProcessWorkEnabled()) return true;
  const { self, peers } = readRunControllerReadiness();
  return self && !peers.some(p => p.epoch < self.epoch || (p.epoch === self.epoch && p.bootId < self.bootId));
}

async function compactRun(db: Db, runId: string, maxBytes: number, budget: { remaining: number }, signal: AbortSignal) {
  return db.transaction(async tx => {
    const [run] = await tx.execute<{ companyId: string; issueId: string; session: string }>(sql`
      select r.company_id as "companyId", f.issue_id as "issueId", r.native_session_id as session
      from native_run_finalizations f join heartbeat_runs r on r.id = f.run_id
      join issues i on i.id = f.issue_id and i.company_id = r.company_id
      where f.run_id = ${runId} and i.execution_run_id is null and r.native_session_id is not null
      for update of f skip locked for share of r, i skip locked`);
    if (!run) return;
    // A successor can retain authority over this journal. Check the session,
    // not just the target, after taking the same fence as the checkpoint writer.
    const [held] = await tx.execute(sql`
      with siblings as materialized (
        select r.id, coalesce(r.native_issue_id, r.issue_id) as issue_id, r.status, r.finished_at,
          r.runner_profile_json, f.phase, f.lease_owner, f.recovery_state
        from heartbeat_runs r left join native_run_finalizations f on f.run_id = r.id
        where r.company_id = ${run.companyId} and r.native_session_id = ${run.session}
      ) select 1 where exists (
        select 1 from siblings s left join issues i on i.id = s.issue_id
        where s.finished_at is null or s.status not in ('succeeded','failed','cancelled')
          or i.id is null or i.execution_run_id is not null or s.phase is null or s.phase not in ('committed','terminal_failure')
          or s.lease_owner is not null or s.recovery_state is not null
          or s.runner_profile_json ? 'nativeHarnessFilesystemIndependence'
      ) or exists (
        select 1 from agent_task_sessions t where t.company_id = ${run.companyId}
          and (t.last_run_id in (select id from siblings) or t.session_params_json->>'sessionId' = ${run.session})
      ) or exists (
        select 1 from environment_leases l where l.company_id = ${run.companyId}
          and l.status in ('active','released','retained','pending_cleanup')
          and (l.heartbeat_run_id in (select id from siblings) or l.issue_id in (select issue_id from siblings)
            or l.metadata->'nativeHarnessBackup'->>'normalizedSessionId' = ${run.session})
      )`);
    if (held) return;
    // Never pass a partial set to the helper's SKIP LOCKED read. Size first,
    // without detoasting the encrypted journal or loading any command body.
    const parts = await tx.execute<{ part: string; bytes: number }>(sql`
      select part, pg_column_size(material) as bytes from native_runner_checkpoints where run_id = ${runId} for update nowait`);
    const bytes = parts.reduce((n, p) => n + p.bytes, 0);
    if (parts.some(p => p.part === "run-attach-template")) return;
    if (bytes > maxBytes) return "oversize" as const;
    if (bytes > budget.remaining) return "defer" as const;
    const header = await loadNativeRunnerCheckpointHeader(tx, { ...run, runId });
    if (!header) return;
    const legacy = JSON.parse(header);
    if (legacy.schema !== "paperclip.runner.controller-checkpoint.v2" || !legacy.state?.runAttachTemplate) return;
    // The helper's transaction is a savepoint. It verifies decoded equality;
    // the outer transaction also requires a shrink and every old physical key.
    budget.remaining -= bytes; // Count the attempt even if the savepoint rolls back.
    const result = await compactSettledNativeRunnerCheckpoints(tx as unknown as Db, { runId, signal });
    if (!result.compactedRuns) return { ...result, rows: 0 };
    const keys = await tx.execute<{ part: string }>(sql`select part from native_runner_checkpoints where run_id = ${runId}`);
    const after = new Set(keys.map(row => row.part));
    if (result.beforeBytes !== bytes || result.afterBytes >= bytes || after.size !== parts.length + 1
      || !after.has("run-attach-template") || parts.some(p => !after.has(p.part))) {
      throw new Error("checkpoint_maintenance_verification_failed");
    }
    return { ...result, rows: parts.length };
  });
}

export function registerNativeCheckpointMaintenance(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, db: Db, config: Options,
  canRun: () => boolean, now = Date.now,
) {
  const maxHeaders = Math.min(config.nativeCheckpointCompactionMaxHeaders ?? 32, 500);
  const maxRuns = config.nativeCheckpointCompactionMaxRuns ?? 2;
  const maxBytes = config.nativeCheckpointCompactionMaxBytes ?? 2 * 1024 * 1024;
  const compact = config.nativeCheckpointCompactionEnabled && maxHeaders > 0 && maxRuns > 0 && maxBytes > 0;
  const expire = config.nativeHarnessBackupExpirationEnabled && config.nativeHarnessBackupPeriodicExpirationEnabled;
  if (!compact && !expire) return;
  // Do not share pagination state with the existing one-shot startup sweep.
  const expiry = expire && nativeHarnessBackupExpirationService(db, {
    duty: "backups", dryRun: config.nativeHarnessBackupExpirationDryRun, closedForDays: config.nativeHarnessBackupExpirationDays,
  });
  let cursor: string | undefined;
  let nextCompact = compact ? now() + INTERVAL_MS : Infinity;
  let nextExpiry = expiry ? now() + NATIVE_HARNESS_BACKUP_EXPIRATION_INTERVAL_MS : Infinity;
  return coordinator.register(DELIVERY_QUEUES.nativeCheckpointMaintenance, {
    retryMs: INTERVAL_MS, pausePassiveMaintenance: true, hasPending: async () => false,
    nextRunAt: () => Math.min(nextCompact, nextExpiry),
    run: async signal => {
      const allowed = () => !signal.aborted && canRun() && readTaskDrain(new Date()) === null && !!ownsTimer();
      if (expiry && now() >= nextExpiry) {
        try {
          if (allowed()) await expiry.tickCheckpoints({ shouldContinue: allowed });
        } finally { nextExpiry = now() + NATIVE_HARNESS_BACKUP_EXPIRATION_INTERVAL_MS; }
      }
      if (now() < nextCompact) return;
      try {
        if (!allowed()) return;
        // Limit BEFORE filtering by size or eligibility, including when nothing qualifies.
        const page = await db.execute<{ runId: string; bytes: number }>(sql`
          select run_id as "runId", pg_column_size(material) as bytes from native_runner_checkpoints
          where part = 'header' ${cursor ? sql`and run_id > ${cursor}` : sql``} order by run_id limit ${maxHeaders}`);
        const budget = { remaining: maxBytes };
        let runs = 0, rows = 0, beforeBytes = 0, afterBytes = 0, failures = 0, oversize = 0;
        for (const row of page) {
          if (!allowed() || runs + failures >= maxRuns) break;
          if (row.bytes > 2048) {
            try {
              const result = await compactRun(db, row.runId, maxBytes, budget, signal);
              if (result === "defer") break;
              if (result === "oversize") oversize++;
              else if (result) {
                runs += result.compactedRuns;
                rows += result.rows;
                beforeBytes += result.beforeBytes;
                afterBytes += result.afterBytes;
                failures += result.failedRuns;
              }
            } catch {
              failures++;
              // The transaction rolled back. Do not let one locked or damaged
              // journal block the rest of the table, or log journal contents.
            }
          }
          cursor = row.runId;
        }
        if (!page.length || (page.length < maxHeaders && cursor === page.at(-1)?.runId)) cursor = undefined;
        logger.info({ runs, rows, beforeBytes, afterBytes, failures, oversize }, "native checkpoint compaction page");
      } finally { nextCompact = now() + INTERVAL_MS; }
    },
  });
}
