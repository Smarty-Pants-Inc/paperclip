import { and, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { pluginJobs, pluginJobRuns, processWorkClaims, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "./controller-process-identity.js";
import { nextCronTick, parseCron, validateCron } from "./cron.js";
import { pluginJobStore } from "./plugin-job-store.js";
import { processStartedAt, processWorkOwnerGone, releaseProcessWorkClaim } from "./process-work-claims.js";

type Interrupted = { runId: string; jobId: string; trigger: string; startedAt: Date | null };
const unclaimed = sql`not exists (select 1 from ${processWorkClaims} where ${processWorkClaims.pluginJobRunId} = ${pluginJobRuns.id})`;

/** Fails an interrupted run without replaying it, and moves a spent scheduled occurrence on. */
async function failInterrupted(db: Db, run: Interrupted, error: string, settle: (tx: Db) => Promise<boolean>) {
  await db.transaction(async tx => {
    const [job] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, run.jobId)).for("update");
    if (!job || !await settle(tx as unknown as Db)) return;
    await pluginJobStore(tx).completeRun(run.runId, { status: "failed", durationMs: null, error });
    if (run.trigger === "schedule" && job.nextRunAt && run.startedAt && job.nextRunAt <= run.startedAt) {
      const now = new Date();
      await tx.update(pluginJobs).set({ updatedAt: now, nextRunAt: job.schedule && !validateCron(job.schedule)
        ? nextCronTick(parseCron(job.schedule), now) : null }).where(eq(pluginJobs.id, job.id));
    }
  });
}

export async function reconcilePluginJobClaims(db: Db, jobId?: string): Promise<boolean> {
  const claims = await db.select({ owner: processWorkClaims, runId: pluginJobRuns.id, jobId: pluginJobRuns.jobId,
    trigger: pluginJobRuns.trigger, startedAt: pluginJobRuns.startedAt })
    .from(processWorkClaims).innerJoin(pluginJobRuns, eq(pluginJobRuns.id, processWorkClaims.pluginJobRunId))
    .where(and(isNotNull(processWorkClaims.pluginJobRunId), eq(pluginJobRuns.status, "running"),
      jobId ? eq(pluginJobRuns.jobId, jobId) : undefined));
  let watching = false;
  for (const claim of claims) {
    if (claim.owner.bootId === currentControllerBootId()) continue;
    if (!await processWorkOwnerGone(claim.owner)) { watching = true; continue; }
    await failInterrupted(db, claim, "Job interrupted: its controller stopped before recording the outcome. Effects may have occurred.",
      tx => releaseProcessWorkClaim(tx, { pluginJobRunId: claim.runId }, claim.owner.id));
  }
  // A run left without a claim by a server without cross-process work (see processStartedAt).
  // Manual requests wait as pending without a claim by design and are not adopted.
  const startedBefore = sql`coalesce(${pluginJobRuns.startedAt}, ${pluginJobRuns.createdAt}) < ${processStartedAt.toISOString()}::timestamptz`;
  const orphans = await db.select({ runId: pluginJobRuns.id, jobId: pluginJobRuns.jobId, trigger: pluginJobRuns.trigger,
    startedAt: pluginJobRuns.startedAt }).from(pluginJobRuns)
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
