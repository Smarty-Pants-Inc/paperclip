import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, nativeHarnessBackups, type Db } from "@paperclipai/db";
import type { NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";

/**
 * Up to when a stamped backup is known to hold everything its sandbox does. That is the time it was captured. A close
 * that kept it, because nothing had changed since (native-turn-end-backup.ts), proves it for the later time in its note.
 * Ask here, and not the stamp's completedAt, whether a backup covers the end of a run: a kept one is captured just before.
 */
export async function backupSavedThrough(db: Pick<Db, "select">, companyId: string, stamp: NativeHarnessBackupStamp): Promise<number> {
  const [kept] = await db.select({ at: sql<string | null>`max(${nativeHarnessBackups.reference}#>>'{close,at}')` }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.scopeDigest, stamp.sessionScopeSha256),
      eq(nativeHarnessBackups.manifestSha256, stamp.manifestSha256)));
  return Math.max(Date.parse(stamp.completedAt), kept?.at ? Date.parse(kept.at) : 0);
}

/** The same for the stamp on an environment_leases row in a query. Null when the row carries none. */
export function leaseBackupSavedThroughSql() {
  const stamp = sql`${environmentLeases.metadata}->'nativeHarnessBackup'`;
  return sql`case when ${stamp}->>'completedAt' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z$' then greatest((${stamp}->>'completedAt')::timestamptz,
    (select max((kept.reference#>>'{close,at}')::timestamptz) from native_harness_backups kept where kept.company_id = ${environmentLeases.companyId}
      and kept.scope_digest = ${stamp}->>'sessionScopeSha256' and kept.manifest_sha256 = ${stamp}->>'manifestSha256')) end`;
}
