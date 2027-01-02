// Run with tsx. Requires the server's database, file store and instance key.
import { sql } from "drizzle-orm";
import { createDb, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { loadConfig } from "../src/config.js";
import { createStorageProviderFromConfig } from "../src/storage/provider-registry.js";
import { UnreadCheckpoint, type SavedRun } from "../src/services/native-runtime/checkpoint-file.fork.js";
import { bounded, readMovedRun } from "../src/services/native-runtime/checkpoint-restore.fork.js";

const [command, company, ...options] = process.argv.slice(2);
const manual = command === "dry" || command === "move";
const listed = command === "restore" && options.length > 0;
if (!manual && (!command || !["restore", "check", "tidy"].includes(command) || (company !== undefined && !isUuidLike(company))
  || (options.length && (!listed || !company || options.length !== 2 || options[0] !== "--archive-check" || !options[1])))) {
  throw new Error("Usage: checkpoint-files.ts check|restore|tidy [company-uuid] | restore company --archive-check file | dry company | move company --archive-check file [--apply] [--servers-ended-before time]");
}
const config = loadConfig();
if (!config.databaseUrl) throw new Error("A PostgreSQL database is required");
const db: Db = createDb(config.databaseUrl);
let inspected = 0, failed = 0, unreferenced = 0;

async function inspect(run: SavedRun) {
  inspected++;
  try {
    await readMovedRun(db, run, command === "check", (file, reason) => {
      failed++;
      console.error(run.runId, file, reason);
    });
  } catch (error) {
    failed++;
    console.error(run.runId, error instanceof UnreadCheckpoint ? error.kind : "database or file read failed");
  }
}

async function restoreListed(companyId: string, file: string) {
  const { readArchiveCheck } = await import("./checkpoint-move.js");
  const entries = await readArchiveCheck(companyId, file, (id, error) => {
    failed++;
    console.error(id, error.message);
  });
  const ids = new Set(entries.map(e => e.runId.trim().toLowerCase()));
  if (!ids.size) return 0;
  const scope = sql`company_id=${companyId}::uuid and run_id in ${[...ids]}`;
  const moved = await bounded(db, tx => tx.execute<SavedRun>(sql`
    select company_id as "companyId", issue_id as "issueId", run_id as "runId"
    from native_runner_checkpoints where ${scope} and part='moved'`));
  for (const run of moved) await inspect(run);

  // A retry can find some journals already back. Don't count a missing or
  // retired journal as restored, or a different batch's marker as a failure.
  const final = await bounded(db, tx => tx.execute<{ id: string; part: string }>(sql`
    select run_id as id, part from native_runner_checkpoints where ${scope}
      and (part='moved' or (part='header' and coalesce(material->>'schema','') not like 'paperclip.native-runner-checkpoint-retirement.%'))`));
  let remaining = 0;
  for (const row of final) {
    ids.delete(row.id);
    if (row.part === "moved") { console.error(row.id, "still moved"); remaining++; }
  }
  for (const id of ids) { console.error(id, "no live checkpoint"); failed++; }
  if (remaining) process.exitCode = 1;
  return remaining;
}

// Bound even an empty search by ranges of the partial header index.
// Use headers only as boundaries, not a join: a marker whose header is
// missing must still be reported. Both passes use the same company scope.
async function* markers(): AsyncGenerator<SavedRun> {
  const scope = company ? sql`and company_id=${company}::uuid` : sql``;
  const batchSize = 100;
  let after: string | undefined;
  for (;;) {
    const lower = after ? sql`and run_id>${after}::uuid` : sql``;
    const { page, end } = await bounded(db, async tx => {
      const [end] = await tx.execute<{ id: string }>(sql`
        select run_id as id from native_runner_checkpoints
        where part='header' ${lower} order by run_id offset 2047 limit 1`);
      const page = await tx.execute<SavedRun>(sql`
        select company_id as "companyId", issue_id as "issueId", run_id as "runId"
        from native_runner_checkpoints where part='moved' ${scope} ${lower}
          ${end ? sql`and run_id<=${end.id}::uuid` : sql``} order by run_id limit ${batchSize}`);
      return { page, end };
    });
    yield* page;
    after = page.length === batchSize ? page.at(-1)!.runId : end?.id;
    if (!after) return;
  }
}

async function visit() {
  for await (const run of markers()) await inspect(run);
  if (command === "restore") {
    for await (const run of markers()) {
      console.error(run.runId, "still moved");
      process.exitCode = 1;
    }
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

let stillMoved: number | undefined;
try {
  if (manual) {
    const { checkpointMove } = await import("./checkpoint-move.js");
    await checkpointMove(db, command, process.argv.slice(3));
  } else if (command === "tidy") await tidy();
  else if (listed) stillMoved = await restoreListed(company!, options[1]!);
  else await visit();
} catch (error) {
  if (manual || listed) {
    const { Refused, checkpointTimeout } = await import("../src/services/native-runtime/checkpoint-move.fork.js");
    const specific = listed || options.includes("--servers-ended-before");
    const timeout = command === "dry" ? checkpointTimeout(error) : undefined;
    console.error("Checkpoint command refused:", timeout ??
      (specific && error instanceof Refused ? error.message : "check arguments, manifest and configured store"));
  } else console.error("Checkpoint inspection interrupted");
  failed++;
} finally { await db.$client.end(); }
if (failed) process.exitCode = 1;
if (!manual) console.log(command, process.exitCode ? "failed" : "complete", { inspected, failed,
  ...(stillMoved !== undefined ? { stillMoved } : {}),
  ...(command === "tidy" ? { reportOnly: true, unreferenced } : {}) });
