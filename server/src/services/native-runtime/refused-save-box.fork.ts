// Fork: a stopped sandbox lets its warm owner go. When the files of that owner's finished turn could never be saved, the
// sandbox holds their only copy and has just refused to give it out: the next turn there would be lost the same way, and
// its message put to the model again elsewhere.
import { and, eq, isNotNull, isNull, sql } from "drizzle-orm";
import { environmentLeases, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { runPreparationSignal } from "../adapter-execution-control.js";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA, type ReplaceBeforeReuseMarker } from "./predecessor-retirement.js";

type Owner = { companyId: string; issueId: string; runId: string; providerLeaseId?: string | null };

/**
 * Before a warm owner is let go because its sandbox was stopped. True: keep it, since a run this server prepares for the
 * task may have taken the sandbox already; that run retires the owner itself, and then asks for another sandbox. False: let
 * it go. The sandbox of a finished turn that could not be saved is marked first, so that the next run leaves it alone.
 */
export async function keepOwnerOfRefusedSave(db: Db, owner: Owner): Promise<boolean> {
  if (!owner.providerLeaseId) return false;
  const [spent] = await db.select({ holder: issues.executionRunId }).from(nativeRunFinalizations)
    .innerJoin(issues, and(eq(issues.companyId, nativeRunFinalizations.companyId), eq(issues.id, nativeRunFinalizations.issueId)))
    .where(and(eq(nativeRunFinalizations.companyId, owner.companyId), eq(nativeRunFinalizations.issueId, owner.issueId),
      eq(nativeRunFinalizations.runId, owner.runId), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, "native_workspace_sync_out_retry_exhausted"),
      isNotNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner)));
  if (!spent) return false;
  if (spent.holder && spent.holder !== owner.runId && runPreparationSignal(spent.holder)) return true;
  const marker: ReplaceBeforeReuseMarker = { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: owner.runId,
    predecessorRunId: owner.runId, recordedAt: new Date().toISOString() };
  // An earlier mark stays: its time is the one that counts.
  await db.update(environmentLeases).set({
    metadata: sql`${JSON.stringify({ [REPLACE_BEFORE_REUSE_KEY]: marker })}::jsonb || coalesce(${environmentLeases.metadata}, '{}'::jsonb)`,
  }).where(and(eq(environmentLeases.companyId, owner.companyId), eq(environmentLeases.issueId, owner.issueId),
    eq(environmentLeases.heartbeatRunId, owner.runId), eq(environmentLeases.providerLeaseId, owner.providerLeaseId)));
  return false;
}
