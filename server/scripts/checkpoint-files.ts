// Run with tsx. Requires the server's database, file store and instance key.
import { sql } from "drizzle-orm";
import { createDb, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { loadConfig } from "../src/config.js";
import { createStorageProviderFromConfig } from "../src/storage/provider-registry.js";
import { UnreadCheckpoint } from "../src/services/native-runtime/checkpoint-file.fork.js";
import { bounded, readMovedRun } from "../src/services/native-runtime/checkpoint-restore.fork.js";

const [command, company, extra] = process.argv.slice(2);
const manual = command === "dry" || command === "move";
if (!manual && (!command || !["restore", "check", "tidy"].includes(command) || extra || (company && !isUuidLike(company)))) {
  throw new Error("Usage: checkpoint-files.ts check|restore|tidy [company-uuid] | dry company | move company --archive-check file [--apply]");
}
const config = loadConfig();
if (!config.databaseUrl) throw new Error("A PostgreSQL database is required");
const db: Db = createDb(config.databaseUrl);
let inspected = 0, failed = 0, unreferenced = 0;

async function visit() {
  const scope = company ? sql`and company_id=${company}::uuid` : sql``;
  let after: string | undefined;
  for (;;) {
    const page = await bounded(db, tx => tx.execute<{ companyId: string; issueId: string; runId: string }>(sql`
      select company_id as "companyId", issue_id as "issueId", run_id as "runId" from native_runner_checkpoints
      where part='moved' ${scope} ${after ? sql`and run_id>${after}::uuid` : sql``} order by run_id limit 100`));
    if (!page.length) break;
    for (const run of page) {
      after = run.runId;
      inspected++;
      try {
        await readMovedRun(db, run, command === "check", (file, reason) => {
          failed++;
          console.error(run.runId, file, reason);
        });
      }
      catch (error) {
        failed++;
        console.error(run.runId, error instanceof UnreadCheckpoint ? error.kind : "database or file read failed");
      }
    }
  }
  if (command === "restore") {
    const remaining = await bounded(db, tx => tx.execute<{ id: string }>(sql`
      select run_id as id from native_runner_checkpoints where part='moved' ${scope}`));
    for (const row of remaining) console.error(row.id, "still moved");
    if (remaining.length) process.exitCode = 1;
  }
}

// Absence of a live header does not rule out a reference in a restorable
// database backup. Report candidates only, regardless of object age.
async function tidy() {
  const provider = createStorageProviderFromConfig(config);
  if (!provider.listObjects) throw new Error("Listing not supported");
  const companies = await bounded(db, tx => tx.execute<{ id: string }>(sql`select id from companies
    ${company ? sql`where id=${company}::uuid` : sql``}`));
  for (const { id } of companies) {
    const prefix = id + "/runner-checkpoints/";
    let token: string | undefined;
    try {
      do {
        const page = await provider.listObjects({ prefix, continuationToken: token, signal: AbortSignal.timeout(30_000) });
        for (const key of page.keys) {
          const [runId, name, rest] = key.slice(prefix.length).split("/");
          if (!key.startsWith(prefix) || !runId || !isUuidLike(runId) || !name || rest !== undefined
            || !/^[a-f0-9-]{36}-[0-9]+$/.test(name)) { failed++; continue; }
          inspected++;
          const [header] = await bounded(db, tx => tx.execute(sql`select 1 from native_runner_checkpoints
            where run_id=${runId}::uuid and company_id=${id}::uuid and part='header'`));
          if (!header) { unreferenced++; console.log(runId, name, "no live header; retained"); }
        }
        if (token && token === page.continuationToken) throw new Error("Listing cursor did not advance");
        token = page.continuationToken;
      } while (token);
    } catch { console.error(id, "could not inspect the object list"); failed++; }
  }
}

try {
  if (manual) {
    const { checkpointMove } = await import("./checkpoint-move.js");
    await checkpointMove(db, command, process.argv.slice(3));
  } else if (command === "tidy") await tidy();
  else await visit();
} catch (error) {
  console.error(manual ? "Checkpoint command refused: check arguments, manifest and configured store" : "Checkpoint inspection interrupted");
  failed++;
} finally { await db.$client.end(); }
if (failed) process.exitCode = 1;
if (!manual) console.log(command, process.exitCode ? "failed" : "complete", { inspected, failed,
  ...(command === "tidy" ? { reportOnly: true, unreferenced } : {}) });
