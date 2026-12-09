import { and, eq, isNotNull } from "drizzle-orm";
import { pluginJobs, pluginJobRuns, processWorkClaims, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "./controller-process-identity.js";
import { nextCronTick, parseCron, validateCron } from "./cron.js";
import { pluginJobStore } from "./plugin-job-store.js";
import { processWorkOwnerGone, releaseProcessWorkClaim } from "./process-work-claims.js";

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
    await db.transaction(async tx => {
      const [job] = await tx.select().from(pluginJobs).where(eq(pluginJobs.id, claim.jobId)).for("update");
      if (!job || !await releaseProcessWorkClaim(tx as unknown as Db, { pluginJobRunId: claim.runId }, claim.owner.id)) return;
      await pluginJobStore(tx).completeRun(claim.runId, { status: "failed", durationMs: null,
        error: "Job interrupted: its controller stopped before recording the outcome. Effects may have occurred." });
      if (claim.trigger === "schedule" && job.nextRunAt && claim.startedAt && job.nextRunAt <= claim.startedAt) {
        const now = new Date();
        await tx.update(pluginJobs).set({ updatedAt: now, nextRunAt: job.schedule && !validateCron(job.schedule)
          ? nextCronTick(parseCron(job.schedule), now) : null }).where(eq(pluginJobs.id, job.id));
      }
    });
  }
  return watching;
}
