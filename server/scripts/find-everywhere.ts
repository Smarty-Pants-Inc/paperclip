/**
 * From server/: pnpm find-everywhere --company UUID --run UUID --out NEW_FILE
 * Other roots: --issue, --comment, --attachment (link id), --document (document id).
 * Use the server's DATABASE_URL, storage settings and mounted directories on a
 * quiet target. Each page has a separate read-only snapshot, not a global lock.
 *
 * v1: { content, sha256 }, SHA-256 of UTF-8 JSON.stringify(content) in emitted
 * field order, lowercase hex. Never accept FAILED, a hash mismatch or an unknown
 * version. A successful file covers this server only; outside[] is NOT evidence
 * of absence. Each group is independent, and sessions[] is context, not ownership.
 * Database bytes are pg_column_size(row); version is xmin. Opaque ids are SHA-256
 * of exact, unprefixed store keys, relative paths or individual text key parts.
 * Resolve by repeating the same read, not by trusting paths supplied in a file.
 */
import { writeFile } from "node:fs/promises";
import { createDb } from "@paperclipai/db";
import { cloudRuntimeConfigService } from "../src/services/cloud-runtime-config.js";
import { setCloudRuntimeConfigSnapshot } from "../src/services/cloud-runtime-config-snapshot.js";
import { isCloudManagedInstance } from "../src/services/cloud-instance.js";
import { Reader, read } from "./find-everywhere/database.js";
import { collectFiles } from "./find-everywhere/files.js";
import { collectRows } from "./find-everywhere/places.js";
import { Report, roots, uuid, type Target } from "./find-everywhere/report.js";
import { collectRuns, discover } from "./find-everywhere/scope.js";

function argumentsFor(args: string[]) {
  const flags = new Map<string, string>();
  for (let i = 0; i < args.length; i += 2) flags.set(args[i]!, args[i + 1]!);
  const kind = (Object.keys(roots) as Target["kind"][]).find(key => flags.has("--" + key));
  const company = flags.get("--company")?.toLowerCase();
  const id = flags.get("--" + kind)?.toLowerCase();
  const out = flags.get("--out");
  if (args.length !== 6 || !company || !id || !kind || !uuid.test(company) || !uuid.test(id) || !out || out.startsWith("--")) {
    throw new Error("invalid arguments");
  }
  return { target: { company, kind, id }, out };
}

async function main() {
  const { target, out } = argumentsFor(process.argv.slice(2));
  const report = new Report(target);
  let failed = true;
  try {
    report.step = "database";
    if (!process.env.DATABASE_URL) throw new Error("missing database");
    const db = createDb(process.env.DATABASE_URL, { maxConnections: 1 });
    try {
      const reader = new Reader(db, report);
      await reader.catalog();
      const groups = await discover(reader);
      for (const links of groups) {
        await collectRuns(reader, links);
        await collectRows(reader, links);
      }
      report.step = "storage configuration";
      if (isCloudManagedInstance()) {
        const stored = await read(db, tx => cloudRuntimeConfigService(tx).inspectStored());
        if (!stored) throw new Error("missing configuration");
        setCloudRuntimeConfigSnapshot(stored);
      }
      await collectFiles(report, groups);
    } finally {
      await db.$client.end();
    }
    failed = false;
  } catch {
    // Database and storage errors may carry request text, object names or credentials.
    console.error("FAILED:", report.step);
    process.exitCode = 1;
  }
  const result = report.finish(failed);
  await writeFile(out, JSON.stringify(result) + "\n", { flag: "wx", mode: 0o600 });
  if (!failed) console.log(result.sha256);
}

main().catch(() => {
  console.error("FAILED: check arguments and use a new output file");
  process.exitCode = 1;
});
