/*
 * Puts the event rows of the given runs back from their files into a scratch table, and compares every column with the
 * rows in heartbeat_run_events. It never writes to that table: the scratch table is a temporary one, and everything after
 * its creation runs in a read-only transaction.
 *
 *   DATABASE_URL=... node_modules/.bin/tsx scripts/restore-run-event-copies.ts <run id> [<run id> ...]
 *
 * The file store is the one of the server's own configuration. One line of JSON per run says whether it is equal; no
 * line holds content. The exit code is 1 when a run is not equal or has no copy that counts.
 */
import { pipeline } from "node:stream/promises";
import { sql } from "drizzle-orm";
import { createDb, heartbeatRunEventCopies, heartbeatRuns, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { runEventCopyCountsSql } from "../src/services/run-event-copies/copies.js";
import { privateCopy, inSnapshot, uncompress } from "../src/services/run-event-copies/file.js";
import { createCopyCheck, restoreRunEventLines, RunEventCopyError } from "../src/services/run-event-copies/lines.js";
import { getStorageService } from "../src/storage/index.js";

const runIds = process.argv.slice(2);
if (!process.env.DATABASE_URL) throw new Error("Set DATABASE_URL to the intended instance");
if (runIds.length === 0 || runIds.some(id => !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id))) {
  throw new Error("Usage: restore-run-event-copies.ts <run id> [<run id> ...]");
}

async function checkRun(db: Db, runId: string) {
  const [note] = await db.execute<{ companyId: string; objectKey: string; objectVersion: string | null; storeId: string; counts: boolean }>(sql`
    select note.store_id as "storeId", note.company_id::text as "companyId", note.object_key as "objectKey", note.object_version as "objectVersion",
      ${runEventCopyCountsSql("note", "run")} as counts
    from ${heartbeatRunEventCopies} note join ${heartbeatRuns} run on run.id = note.run_id where note.run_id = ${runId}::uuid`);
  if (!note?.counts) return { equal: false, reason: "no_copy_that_counts" };
  const storage = getStorageService();
  if (!note.storeId || storage.objectStoreId !== note.storeId) throw new RunEventCopyError("run_event_copy_store_changed");
  const file = await privateCopy();
  try {
    const object = await storage.getObject(note.companyId, note.objectKey, note.objectVersion ? { versionId: note.objectVersion } : {});
    await pipeline(object.stream, file.sink);
    const size = await file.size();
    const { columns: _columns, ...comparison } = await inSnapshot(db, tx =>
      restoreRunEventLines(tx, { companyId: note.companyId, runId }, uncompress(file.body(size))));
    return comparison;
  } finally { await file.close(); }
}

const db = createDb(process.env.DATABASE_URL);
try {
  await withDedicatedDbConnection(db, async session => {
    await session.execute(createCopyCheck);
    for (const runId of runIds) {
      const result = await checkRun(session, runId).catch((error: unknown) => {
        // Only a code of its own: another error's text may carry content.
        if (error instanceof RunEventCopyError) return { equal: false, reason: error.code };
        return { equal: false, reason: (error as { code?: unknown } | null)?.code ?? (error as Error | null)?.name ?? "unknown" };
      });
      console.log(JSON.stringify({ runId, ...result }));
      if (!result.equal) process.exitCode = 1;
    }
  });
} finally {
  await db.$client.end();
}
process.exit();
