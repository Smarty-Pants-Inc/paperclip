import { and, eq, gt, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { retryTransientLockContention } from "../transient-lock-contention.js";
import type { NativeToolCatalogStartup } from "./native-tool-catalog-fallback.js";

// "This run's provider was offered read_previous_session." The controller that opens the conversation saves it on the
// run's own row before the open, and each later controller of the run reads it there. It gives no access: every read
// checks that again. A later run of the same conversation has its own row, so it is not offered the reader.
const schema = "paperclip.previous-session-read.v1";

/** What the model gets for a read this run was not offered. It never says whether a previous session exists. */
export const PREVIOUS_SESSION_NOT_OFFERED = { outcome: "failed", code: "reader_not_offered",
  message: "The previous-session reader is not available to this run. Continue from the task's current state." } as const;

/** A missing, malformed or other run's value means "not offered", never an error: it costs a refused read, not the run. */
export function previousSessionOffered(profile: Record<string, unknown> | null | undefined, runId: string): boolean {
  const saved = profile?.previousSessionRead as Record<string, unknown> | null | undefined;
  return saved?.schema === schema && saved.runId === runId;
}

/** Save the offer under this controller's claim. False means that the claim is lost or its lease has run out: nothing was
 * written, and this controller must not open the conversation. An offer that is already saved needs the claim as well. */
export function savePreviousSessionOffer(db: Db, binding: { companyId: string; issueId: string; runId: string; agentId: string },
  claim: NativeToolCatalogStartup["claim"]): Promise<boolean> {
  const held = and(
    eq(nativeRunFinalizations.runId, binding.runId), eq(nativeRunFinalizations.companyId, binding.companyId),
    eq(nativeRunFinalizations.issueId, binding.issueId), eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner),
    eq(nativeRunFinalizations.controllerBootId, claim.controllerBootId),
    eq(nativeRunFinalizations.controllerGeneration, claim.controllerGeneration), eq(nativeRunFinalizations.attempt, claim.attempt),
    gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
    eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId));
  const thisRun = and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.runtimeMode, "native"));
  return retryTransientLockContention(() => db.transaction(async tx => {
    // Coordinator before run row, as every claim locks them.
    const claimed = () => tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(held);
    if (!(await claimed().for("update")).length) return false;
    const [run] = await tx.select({ previousSessionRead: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'previousSessionRead'` })
      .from(heartbeatRuns).where(thisRun).for("update");
    // The lease can run out while either lock is awaited, so read the clock again under both.
    if (!run || !(await claimed()).length) return false;
    if (previousSessionOffered(run, binding.runId)) return true;
    const profile = sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb)`;
    const saved = await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`${profile} || ${JSON.stringify({ previousSessionRead: { schema, runId: binding.runId } })}::jsonb`,
      updatedAt: new Date(),
    }).where(and(thisRun, sql`jsonb_typeof(${profile}) = 'object'`)).returning({ id: heartbeatRuns.id });
    return saved.length === 1;
  }));
}
