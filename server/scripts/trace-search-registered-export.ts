/**
 * The exporter for the trace-search ingest's registered-values check (packages/trace-search/src/registered-values.ts):
 * an authenticated, fresh, complete export of the secret values the product registered for EVERY run of one company,
 * under BOTH registries (context_snapshot.paperclipSecretRedactions and paperclipOutputSecretRedactions), read and
 * decrypted by the product's own code, and expanded into the product's own redaction forms (run-secret-redaction.ts
 * redactionForms: the values and their secretOutputForms lines, each JSON-escaped up to twice).
 *
 * Run on the host that holds the product's secrets, as the server would read them (DATABASE_URL, read-only, and the
 * secret provider's key env):
 *   tsx scripts/trace-search-registered-export.ts --company <uuid> --out <path> --key-pipe <fifo>
 * The one-time key (64 hex) arrives on the named pipe (the opened handle must be a pipe), never on disk or argv, and the
 * same key goes to the ingest on its own pipe. The export is created new (O_EXCL), mode 0600; it holds only keyed
 * digests and run ids, and it expires an hour after it is made. Prints counts only; any failure exits nonzero with a
 * fixed code. Nothing is written to the database.
 */
import { closeSync, fstatSync, openSync, readFileSync, writeSync } from "node:fs";
import { and, eq, or, sql } from "drizzle-orm";
import { createDb, heartbeatRuns } from "@paperclipai/db";
import { buildRegisteredExport } from "@paperclipai/trace-search";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../src/services/run-secret-redaction.js";
import { secretOutputForms } from "../src/services/agent-identity-redaction.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const fail = (code: string): never => {
  process.stderr.write(`${code}\n`);
  process.exit(6);
};

function arg(name: string): string | undefined {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : undefined;
}

async function main() {
  const companyId = arg("company");
  const out = arg("out");
  const keyPipe = arg("key-pipe");
  if (!companyId || !UUID.test(companyId) || !out || !keyPipe) return fail("trace_search_registered_export_usage");
  // The key first, so the process writing it to the pipe never waits on a run that stops early.
  let keyHex = "";
  try {
    const fd = openSync(keyPipe, "r");
    try {
      if (!fstatSync(fd).isFIFO()) return fail("trace_search_registered_key_not_a_pipe");
      keyHex = readFileSync(fd, "utf8").split("\n")[0]?.trim() ?? "";
    } finally { closeSync(fd); }
  } catch { return fail("trace_search_registered_key_unreadable"); }
  if (!/^[0-9a-fA-F]{64}$/.test(keyHex)) return fail("trace_search_registered_key_invalid");
  if (!process.env.DATABASE_URL) return fail("trace_search_registered_export_no_database");

  const db = createDb(process.env.DATABASE_URL);
  // EVERY run of the company (so a passage of any run is covered), and the ones with a non-empty registry under either key.
  const all = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
  const nonEmpty = (key: string) => sql`jsonb_typeof(${heartbeatRuns.contextSnapshot} -> ${key}) = 'array'
    and jsonb_array_length(${heartbeatRuns.contextSnapshot} -> ${key}) > 0`;
  const withValues = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), or(nonEmpty("paperclipSecretRedactions"), nonEmpty("paperclipOutputSecretRedactions"))));
  const registry = createRunSecretRedactionRegistry(db);
  const output = createRunOutputSecretStore(db);
  const values = new Set<string>();
  for (const { id } of withValues) {
    for (const v of await registry.redactionValuesForRun(companyId, id)) values.add(v);
    for (const v of await output.valuesForRun(companyId, id)) values.add(v);
  }
  // The product's redactionForms (run-secret-redaction.ts): the values and their secretOutputForms, each JSON-escaped
  // up to twice.
  const escaped = (form: string) => JSON.stringify(form).slice(1, -1);
  const forms = [...new Set([...values, ...secretOutputForms([...values])].flatMap(f => [f, escaped(f), escaped(escaped(f))]))];
  const text = buildRegisteredExport({ companyId, runIds: all.map(r => r.id), forms, oneTimeKeyHex: keyHex });
  keyHex = "";
  values.clear();
  let fd: number;
  try { fd = openSync(out, "wx", 0o600); } catch { return fail("trace_search_registered_export_out_exists_or_unwritable"); }
  try { writeSync(fd, text); } finally { closeSync(fd); }
  process.stdout.write(`runs=${all.length} runs_with_values=${withValues.length} forms=${forms.length}\n`);
  process.exit(0);
}

main().catch(() => fail("trace_search_registered_export_failed"));
