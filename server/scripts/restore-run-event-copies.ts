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
import { sql } from "drizzle-orm";
import { createDb, heartbeatRunEventCopies, heartbeatRuns, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { runEventCopyCountsSql } from "../src/services/run-event-copies/copies.js";
import { inSnapshot, uncompress } from "../src/services/run-event-copies/file.js";
import { createCopyCheck, restoreRunEventLines, RunEventCopyError } from "../src/services/run-event-copies/lines.js";
import { openCommandStore, type CopyStore } from "../src/services/run-event-copies/store.js";
import { downloadOriginal } from "../src/services/run-event-copies/shortened.js";

const runIds = process.argv.slice(2);
if (!process.env.DATABASE_URL) throw new Error("Set DATABASE_URL to the intended instance");
if (runIds.length === 0 || runIds.some(id => !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id))) {
  throw new Error("Usage: restore-run-event-copies.ts <run id> [<run id> ...]");
}

async function checkRun(db: Db, store: CopyStore, runId: string) {
  const [note] = await db.execute<{ companyId: string; objectKey: string; wrappedKey: Record<string, unknown>;
    storeId: string; counts: boolean; contentSha256: string }>(sql`
    select note.store_id as "storeId", note.company_id::text as "companyId", note.object_key as "objectKey",
      note.wrapped_key as "wrappedKey", note.content_sha256 as "contentSha256", ${runEventCopyCountsSql("note", "run")} as counts
    from ${heartbeatRunEventCopies} note join ${heartbeatRuns} run on run.id = note.run_id where note.run_id = ${runId}::uuid`);
  if (!note?.counts) return { equal: false, reason: "no_copy_that_counts" };
  const run = { ...note, runId: runId.toLowerCase() };
  const file = await downloadOriginal(store, run, 600_000);
  try {
    const { columns: _columns, ...comparison } = await inSnapshot(db, tx =>
      restoreRunEventLines(tx, run, uncompress(file.body()), note.contentSha256));
    return comparison;
  } finally { await file.close(); }
}

const db = createDb(process.env.DATABASE_URL);
let store: CopyStore | undefined;
try {
  const verified = await openCommandStore(db);
  store = verified;
  await withDedicatedDbConnection(db, async session => {
    await session.execute(createCopyCheck);
    for (const runId of runIds) {
      const result = await checkRun(session, verified, runId).catch((error: unknown) => {
        // Only a code of its own: another error's text may carry content.
        if (error instanceof RunEventCopyError) return { equal: false, reason: error.code };
        return { equal: false, reason: (error as { code?: unknown } | null)?.code ?? (error as Error | null)?.name ?? "unknown" };
      });
      console.log(JSON.stringify({ runId, ...result }));
      if (!result.equal) process.exitCode = 1;
    }
  });
} catch (error) {
  console.log(JSON.stringify({ equal: false, reason: error instanceof RunEventCopyError ? error.code : "operation_failed" }));
  process.exitCode = 1;
} finally {
  store?.close();
  await db.$client.end();
}
process.exit();
