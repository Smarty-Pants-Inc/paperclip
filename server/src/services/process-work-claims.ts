import { and, eq } from "drizzle-orm";
import { processWorkClaims, type Db } from "@paperclipai/db";
import { currentControllerProcess } from "./controller-process-identity.js";
import {
  holdOwnControllerInstanceForClaim, proveControllerInstance, registeredControllerInstanceDb, type ApiProcessClaim,
} from "./controller-instance-lease.js";
import { processMayOwnRuns } from "./server-process-role.js";
import { currentProcessProbe, proveOwnerGone } from "./owner-proof.js";

type Claim = typeof processWorkClaims.$inferSelect;

/**
 * Every process with cross-process work claims what it executes, so in-progress work without a
 * claim was started by a server without it. Only work last written before this process started is
 * adopted (failed as interrupted, never replayed): later claimless work means such a server still runs.
 */
export const processStartedAt = new Date(Date.now() - Math.round(process.uptime() * 1000));
type Work = { transferRunId: string } | { pluginJobRunId: string };

/** A fenced or stopped boot may not claim work: the claim and the work's state change roll back. */
export class ProcessWorkClaimRefusedError extends Error {
  constructor() { super("This server boot is fenced or stopped; it cannot claim work"); }
}

/**
 * The claim names this boot, so the boot's instance row (the proof a peer in another PID space
 * uses) is created or held in the same transaction, whether or not an earlier stamp created it,
 * and the claim records the boot's role. Throws, rolling the claim back, when the boot is fenced
 * or stopped.
 */
export async function recordProcessWorkClaim(tx: Db, work: Work, id?: string) {
  const owner = await currentControllerProcess();
  if (!await holdOwnControllerInstanceForClaim(tx)) throw new ProcessWorkClaimRefusedError();
  await tx.insert(processWorkClaims).values({ ...work, id, bootId: owner.bootId,
    pid: owner.pid, processSpace: owner.hostHash, processStartedAt: owner.processStartedAt,
    claimantRole: processMayOwnRuns() ? "controller" : "api" });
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
 * lapsed past the claim, is gone, and a fenced boot can no longer commit. The fence decision locks
 * this exact claim: while it still names an api owner, a ready controller may fence that owner.
 */
export async function processWorkOwnerGone(claim: Claim) {
  const apiClaim: ApiProcessClaim = claim.transferRunId ? { id: claim.id, transferRunId: claim.transferRunId }
    : { id: claim.id, pluginJobRunId: claim.pluginJobRunId! };
  const result = await proveOwnerGone({ kind: "local", scope: claim.transferRunId ? "import_apply" : "plugin_job",
    generation: null, host: null, bootId: claim.bootId, pid: claim.pid, processSpace: claim.processSpace,
    processStartedAt: claim.processStartedAt, touchedAt: claim.claimedAt.toISOString() }, {
    ...currentProcessProbe(),
    controllerInstance: async (bootId, touchedAt) => {
      const db = registeredControllerInstanceDb();
      return db ? proveControllerInstance(db, bootId, touchedAt, { apiClaim }) : null;
    },
  });
  return result.verdict === "gone";
}
