import { and, eq } from "drizzle-orm";
import { processWorkClaims, type Db } from "@paperclipai/db";
import { currentControllerProcess } from "./controller-process-identity.js";
import { currentProcessProbe, proveOwnerGone } from "./owner-proof.js";

type Claim = typeof processWorkClaims.$inferSelect;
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

export async function processWorkOwnerGone(claim: Claim) {
  const probe = currentProcessProbe();
  const result = await proveOwnerGone({ kind: "local", scope: claim.transferRunId ? "import_apply" : "plugin_job",
    generation: null, host: null, bootId: claim.bootId, pid: claim.pid, processSpace: claim.processSpace,
    processStartedAt: claim.processStartedAt }, { ...probe, controllerInstance: undefined });
  return result.verdict === "gone";
}
