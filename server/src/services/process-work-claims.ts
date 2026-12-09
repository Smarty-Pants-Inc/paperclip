import { and, eq } from "drizzle-orm";
import { processWorkClaims, type Db } from "@paperclipai/db";
import { currentControllerProcess } from "./controller-process-identity.js";
import { currentProcessProbe, proveOwnerGone } from "./owner-proof.js";

type Claim = typeof processWorkClaims.$inferSelect;

/**
 * Every process with cross-process work claims what it executes, so in-progress work without a
 * claim was started by a server without it. Only work last written before this process started is
 * adopted (failed as interrupted, never replayed): later claimless work means such a server still runs.
 */
export const processStartedAt = new Date(Date.now() - Math.round(process.uptime() * 1000));
type Work = { transferRunId: string } | { pluginJobRunId: string };

export async function recordProcessWorkClaim(tx: Db, work: Work, id?: string) {
  const owner = await currentControllerProcess();
  await tx.insert(processWorkClaims).values({ ...work, id, bootId: owner.bootId,
    pid: owner.pid, processSpace: owner.hostHash, processStartedAt: owner.processStartedAt });
}

export async function releaseProcessWorkClaim(tx: Db, work: Work, id: string) {
  const [released] = await tx.delete(processWorkClaims).where(and(eq(processWorkClaims.id, id),
    "transferRunId" in work ? eq(processWorkClaims.transferRunId, work.transferRunId)
      : eq(processWorkClaims.pluginJobRunId, work.pluginJobRunId))).returning({ id: processWorkClaims.id });
  return Boolean(released);
}

/**
 * In the recorded PID space the owner's process decides. Elsewhere (another host, container or
 * kernel boot) the owner's instance lease decides: a stopped boot, or one fenced after its lease
 * lapsed past the claim, is gone, and a fenced boot can no longer commit.
 */
export async function processWorkOwnerGone(claim: Claim) {
  const result = await proveOwnerGone({ kind: "local", scope: claim.transferRunId ? "import_apply" : "plugin_job",
    generation: null, host: null, bootId: claim.bootId, pid: claim.pid, processSpace: claim.processSpace,
    processStartedAt: claim.processStartedAt, touchedAt: claim.claimedAt.toISOString() }, currentProcessProbe());
  return result.verdict === "gone";
}
