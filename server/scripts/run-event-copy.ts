// Manual, alongside the server. After restoring the database, finish at
// least an hour before restarting servers. Never enable content deletion.
import { connectionContentDeletionDisabled } from "../src/services/tool-access/connections/content-deletion-policy.js";
import { parseArgs } from "node:util";
import { closeFileStorageDb, createDb } from "@paperclipai/db";
import { endLog } from "../src/middleware/logger.js";
import { copyRuns, type Options } from "../src/services/run-event-copies/copies.js";
import { RunEventCopyError } from "../src/services/run-event-copies/lines.js";
import { shortenOptions, shortenRuns } from "../src/services/run-event-copies/shorten.js";
import { putBack } from "../src/services/run-event-copies/shortened.js";
import { openCommandStore } from "../src/services/run-event-copies/store.js";

function options() {
  const { values, positionals } = parseArgs({ allowPositionals: true, options: {
    days: { type: "string", default: "3" }, minutes: { type: "string", default: "60" }, tries: { type: "string", default: "100" },
  } });
  const [action, companyId, runId] = positionals;
  const uuid = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
  if (action === "put-back" && positionals.length === 3 && uuid.test(companyId!) && uuid.test(runId!)) {
    return { action, run: { companyId: companyId!.toLowerCase(), runId: runId!.toLowerCase() } } as const;
  }
  if (action !== "copy" || (positionals.length !== 1 &&
      (positionals.length !== 3 || !uuid.test(companyId!) || !uuid.test(runId!)))) throw new RunEventCopyError("usage");
  function number(value: string, min = 1) {
    if (!/^\d+$/.test(value) || Number(value) < min || Number(value) > 1_000_000) throw new RunEventCopyError("usage");
    return Number(value);
  }
  return { action, options: { days: number(values.days, 2), tries: number(values.tries), minutes: number(values.minutes),
    only: companyId && runId ? { companyId, runId } : undefined } satisfies Options } as const;
}

let line: string;
try {
  if (!connectionContentDeletionDisabled()) throw new RunEventCopyError("content_deletion_enabled");
  if (!process.env.DATABASE_URL) throw new RunEventCopyError("database_required");
  const db = createDb(process.env.DATABASE_URL);
  try {
    const store = await openCommandStore(db);
    try {
      const args = process.argv[2] === "shorten"
        ? { action: "shorten", options: await shortenOptions(process.argv.slice(3)) } as const
        : options();
      if (args.action === "shorten") {
        const result = await shortenRuns(db, store, args.options);
        line = JSON.stringify(result);
        if (result.reason) process.exitCode = 1;
      } else if (args.action === "put-back") {
        line = JSON.stringify(await putBack(db, store, args.run));
      } else {
        const result = await copyRuns(db, store, args.options);
        line = JSON.stringify(result);
        if (result.errors || result.reported) process.exitCode = 1;
      }
    } finally { store.close(); }
  } finally { await Promise.allSettled([closeFileStorageDb(db, 1), db.$client.end({ timeout: 5 })]); }
} catch (error) {
  line = JSON.stringify({ outcome: "error", reason: error instanceof RunEventCopyError ? error.code : "operation_failed" });
  process.exitCode = 1;
}
await endLog();
console.log(line);
