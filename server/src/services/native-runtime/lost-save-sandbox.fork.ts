// Fork: the last save of a conversation is really gone or damaged (unread-saved-conversation.fork.ts), and the task goes on in a new
// conversation. The sandbox that the save came from holds the only copy of the old one.
import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";

/**
 * Once a new save is the current one, nothing else says that this sandbox holds an only copy. So it gets the mark of a replaced sandbox with
 * one (replaced-sandbox-cleanup.ts): no start gets it, the cleanup stops it and never destroys it, and its lease keeps its record. The new
 * conversation begins in another sandbox. `replacementLeaseId` is no lease here: nobody tries the sandbox once more.
 * It is found by the stamp on its leases. The lease of a sandbox that replaced another one carries that one's stamp on, and the stamp
 * still names the other: such a sandbox never held this conversation.
 */
export async function keepSandboxOfLostSave(db: Db, run: { companyId: string; runId: string }): Promise<void> {
  const [own] = await db.select({ sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  if (!own?.sessionId) return;
  const leases = await db.select({ id: environmentLeases.id, providerLeaseId: environmentLeases.providerLeaseId, metadata: environmentLeases.metadata }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId), eq(heartbeatRuns.id, nativeHarnessBackups.runId), eq(heartbeatRuns.nativeSessionId, own.sessionId)))
    .innerJoin(environmentLeases, and(eq(environmentLeases.companyId, nativeHarnessBackups.companyId), eq(environmentLeases.issueId, nativeHarnessBackups.issueId),
      sql`${environmentLeases.metadata}#>>'{nativeHarnessBackup,manifestSha256}' = ${nativeHarnessBackups.manifestSha256}`))
    .where(and(eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.status, "current")));
  const held = leases.filter(lease => lease.providerLeaseId && readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId)).map(lease => lease.id);
  if (!held.length) return;
  const mark = JSON.stringify({ runId: run.runId, recordedAt: new Date().toISOString(), disposition: "retire", onlyCopy: true, replacementLeaseId: "lost-save" });
  await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || jsonb_build_object(${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}::text,
    coalesce(${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, '{}'::jsonb) || ${mark}::jsonb)` })
    .where(and(eq(environmentLeases.companyId, run.companyId), inArray(environmentLeases.id, held), inArray(environmentLeases.status, ["active", "retained", "released", "pending_cleanup"])));
}
