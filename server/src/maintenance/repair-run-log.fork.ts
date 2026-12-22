// Fork-only operator entry: adds to the closed log of an ended run the committed events that it lacks. See doc/run-evidence-storage.md.
//
//   node server/dist-runtime/repair-run-log.mjs --company COMPANY_ID RUN_ID [RUN_ID ...]            says what is missing
//   node server/dist-runtime/repair-run-log.mjs --apply --company COMPANY_ID RUN_ID [RUN_ID ...]    adds it at the end of the log
//
// Run it with the server's own environment (database, storage and master key). It prints one JSON line for each run, with event numbers,
// sizes and digests, never content, and of a failure only its code. Exit 0: every log is whole now. 2: some are short or open, and
// --apply was not given. 1: some failed.
import { createDb } from "@paperclipai/db";
import { cloudRuntimeConfigService } from "../services/cloud-runtime-config.js";
import { setCloudRuntimeConfigSnapshot } from "../services/cloud-runtime-config-snapshot.js";
import { isCloudManagedInstance } from "../services/cloud-instance.js";
import { runLogFailureCode } from "../services/native-runtime/native-run-log-export.js";
import { repairClosedNativeRunLog } from "../services/native-runtime/native-run-log-repair.fork.js";
import { getRunLogStore } from "../services/run-log-store.js";

const args = process.argv.slice(2);
const apply = args.includes("--apply");
const [companyFlag, companyId, ...runIds] = args.filter(arg => arg !== "--apply");
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
if (!process.env.DATABASE_URL) throw new Error("Set DATABASE_URL to the intended instance");
if (companyFlag !== "--company" || !companyId || !runIds.length || ![companyId, ...runIds].every(id => uuid.test(id)))
  throw new Error("Usage: repair-run-log.mjs [--apply] --company COMPANY_ID RUN_ID [RUN_ID ...]");
const db = createDb(process.env.DATABASE_URL);
try {
  if (isCloudManagedInstance()) {
    const stored = await cloudRuntimeConfigService(db).inspectStored();
    if (!stored) throw new Error("cloud_runtime_configuration_missing");
    setCloudRuntimeConfigSnapshot(stored);
  }
  const store = getRunLogStore();
  let failed = false, unfinished = false;
  for (const runId of runIds) {
    try {
      const result = await repairClosedNativeRunLog(db, store, companyId, runId, { apply });
      unfinished ||= result.state === "short" || result.state === "open";
      console.log(JSON.stringify(result));
    } catch (error) {
      failed = true;
      console.log(JSON.stringify({ runId, state: "failed", reason: runLogFailureCode(error) }));
    }
  }
  process.exitCode = failed ? 1 : unfinished ? 2 : 0;
} finally {
  await db.$client.end();
}
