import { and, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { pluginJobs, pluginJobRuns, processWorkClaims, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "./controller-process-identity.js";
import { nextCronTick, parseCron, validateCron } from "./cron.js";
import { pluginJobStore } from "./plugin-job-store.js";
import { processStartedAt, processWorkOwnerGone, releaseProcessWorkClaim } from "./process-work-claims.js";

type Interrupted = { runId: string; jobId: string; trigger: string; dueBy: Date | null };
const unclaimed = sql`not exists (select 1 from ${processWorkClaims} where ${processWorkClaims.pluginJobRunId} = ${pluginJobRuns.id})`;

const ownerStopped = "Job interrupted: its controller stopped before recording the outcome. Effects may have occurred.";

/** Standalone databases need not have the optional split-process claim table. */
export async function readSplitJobClaims(db: Pick<Db, "execute" | "select">, runIds: string[], lock = false) {
  const claims = new Map<string, { id: string; bootId: string }>();
  if (!runIds.length) return claims;
  const [table] = await db.execute(sql`select to_regclass('process_work_claims') is not null as present`);
  if (!table?.present) return claims;
  const query = db.select({ id: processWorkClaims.id, bootId: processWorkClaims.bootId, runId: processWorkClaims.pluginJobRunId })
    .from(processWorkClaims).where(inArray(processWorkClaims.pluginJobRunId, runIds));
  // A settling owner deletes its claim before locking the run. Never wait in the opposite order.
  for (const claim of await (lock ? query.for("update", { noWait: true }) : query)) claims.set(claim.runId!, claim);
  return claims;
}

/** Under the job lock, fail without replaying and move a spent scheduled occurrence on. */
async function finishInterrupted(tx: Db, run: Interrupted, job: typeof pluginJobs.$inferSelect, error: string) {
  await pluginJobStore(tx).completeRun(run.runId, { status: "failed", durationMs: null, error });
  // Split dispatch first finds a due tick by the DB clock, then opens the transaction
  // that stamps createdAt. Host startedAt may precede that tick or exceed a replacement.
  // Changing the cron clears nextRunAt; a later deadline is not this run's to spend.
  if (run.trigger === "schedule" && job.nextRunAt && run.dueBy && job.nextRunAt <= run.dueBy) {
    const [clock] = await tx.execute<{ now: Date | string }>(sql`select clock_timestamp() as now`);
    const now = new Date(clock!.now);
    const after = now > job.nextRunAt ? now : job.nextRunAt;
    await tx.update(pluginJobs).set({ updatedAt: now, nextRunAt: job.schedule && !validateCron(job.schedule)
      ? nextCronTick(parseCron(job.schedule), after) : null }).where(eq(pluginJobs.id, job.id));
  }
}

/** The standalone scanner already holds the run and the exact claim it proved stopped. */
export async function settleStoppedSplitJob(tx: Db, run: typeof pluginJobRuns.$inferSelect, claimId: string) {
  const [job] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, run.jobId)).for("update", { noWait: true });
  if (!job || !await releaseProcessWorkClaim(tx, { pluginJobRunId: run.id }, claimId)) return false;
  await finishInterrupted(tx, { runId: run.id, jobId: job.id, trigger: run.trigger, dueBy: run.createdAt }, job, ownerStopped);
  return true;
}

async function failInterrupted(db: Db, run: Interrupted, error: string, settle: (tx: Db) => Promise<boolean>) {
  await db.transaction(async tx => {
    const [job] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, run.jobId)).for("update");
    if (!job || !await settle(tx as unknown as Db)) return;
    await finishInterrupted(tx as unknown as Db, run, job, error);
  });
}

export async function reconcilePluginJobClaims(db: Db, jobId?: string): Promise<boolean> {
  const claims = await db.select({ owner: processWorkClaims, runId: pluginJobRuns.id, jobId: pluginJobRuns.jobId,
    trigger: pluginJobRuns.trigger, dueBy: pluginJobRuns.createdAt })
    .from(processWorkClaims).innerJoin(pluginJobRuns, eq(pluginJobRuns.id, processWorkClaims.pluginJobRunId))
    .where(and(isNotNull(processWorkClaims.pluginJobRunId), eq(pluginJobRuns.status, "running"),
      jobId ? eq(pluginJobRuns.jobId, jobId) : undefined));
  let watching = false;
  for (const claim of claims) {
    if (claim.owner.bootId === currentControllerBootId()) continue;
    if (!await processWorkOwnerGone(claim.owner)) { watching = true; continue; }
    await failInterrupted(db, claim, ownerStopped,
      tx => releaseProcessWorkClaim(tx, { pluginJobRunId: claim.runId }, claim.owner.id));
  }
  // A run left without a claim by a server without cross-process work (see processStartedAt).
  // Manual requests wait as pending without a claim by design and are not adopted.
  const startedBefore = sql`coalesce(${pluginJobRuns.startedAt}, ${pluginJobRuns.createdAt}) < ${processStartedAt.toISOString()}::timestamptz`;
  const orphans = await db.select({ runId: pluginJobRuns.id, jobId: pluginJobRuns.jobId, trigger: pluginJobRuns.trigger,
    dueBy: pluginJobRuns.startedAt }).from(pluginJobRuns)
    .where(and(inArray(pluginJobRuns.status, ["queued", "running"]), startedBefore, unclaimed,
      jobId ? eq(pluginJobRuns.jobId, jobId) : undefined));
  for (const orphan of orphans) {
    await failInterrupted(db, orphan,
      "Job interrupted: a server without cross-process work started it and stopped before recording the outcome. Effects may have occurred.",
      async tx => (await tx.select({ id: pluginJobRuns.id }).from(pluginJobRuns).where(and(eq(pluginJobRuns.id, orphan.runId),
        inArray(pluginJobRuns.status, ["queued", "running"]), startedBefore, unclaimed)).for("update")).length > 0);
  }
  return watching;
}
