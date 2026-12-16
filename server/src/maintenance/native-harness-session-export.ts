// Finite operator entry: export the parent Pi session.jsonl of pinned native
// harness backups. See doc/native-harness-session-export.md.
//
//   PAPERCLIP_NATIVE_HARNESS_SESSION_EXPORT=true node native-harness-session-export.mjs REQUEST_JSON REQUEST_SHA256 OUT_DIR
//
// The mode gate, the user and the arguments are checked before any server
// module loads; the server's configuration module (with its dotenv and
// worktree side effects) is never loaded. The database URL, the S3 settings
// and the master-key binding come from this process's inherited environment.
// The key is used in place: read-only from the approved file, or from the
// inherited environment, never copied into another variable, argument, child,
// report or log. Output: stdout JSONL (one record per row, then a summary),
// stderr only `{"state":"blocked","failure":<fixed code>}`.
// Exit 0 all exported; 2 some rows failed; 3 publication incomplete (do not
// consume the output); 1 refused before any row.
import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";

const SCHEMA = "paperclip.native-harness-session-export.v1";
const SETUP_CODES = new Set([
  "export_mode_required", "export_root_user_refused", "export_arguments_invalid", "export_request_pin", "export_request_invalid",
  "export_request_duplicate", "export_output_invalid", "export_database_unset", "export_database_not_read_only",
  "export_storage_not_s3", "export_managed_cloud_unsupported", "export_key_binding_unset", "export_key_file_unsafe",
  "export_key_unavailable", "export_stopped", "export_failed",
]);
const MAX_REQUEST_BYTES = 1024 * 1024;
const ROW_DOWNLOAD_IDLE_MS = 300_000, ROW_MAX_MS = 30 * 60_000;

// Nothing a dependency logs may reach the operator's terminal or report.
const stdout = process.stdout.write.bind(process.stdout), stderr = process.stderr.write.bind(process.stderr);
for (const level of ["log", "info", "warn", "error", "debug", "trace"] as const) console[level] = () => undefined;
let blocked = false;
const block = (code: string) => {
  process.exitCode = 1;
  if (blocked) return;
  blocked = true;
  stderr(`${JSON.stringify({ schema: SCHEMA, state: "blocked", failure: SETUP_CODES.has(code) ? code : "export_failed" })}\n`);
};
process.on("uncaughtException", () => { block("export_failed"); process.exit(1); });
process.on("unhandledRejection", () => { block("export_failed"); process.exit(1); });

class Refusal extends Error { constructor(readonly code: string) { super(code); } }
const refuse = (code: string): never => { throw new Refusal(code); };

async function readPinnedRequest(path: string, pin: string, euid: number) {
  try {
    if (await realpath(path) !== path) return refuse("export_request_pin");
    const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const stat = await handle.stat();
      if (!stat.isFile() || stat.uid !== euid || (stat.mode & 0o022) || stat.size <= 0 || stat.size > MAX_REQUEST_BYTES) {
        return refuse("export_request_pin");
      }
      const bytes = Buffer.alloc(stat.size);
      for (let at = 0; at < bytes.length;) {
        const { bytesRead } = await handle.read(bytes, at, bytes.length - at, at);
        if (!bytesRead) return refuse("export_request_pin");
        at += bytesRead;
      }
      if (createHash("sha256").update(bytes).digest("hex") !== pin) return refuse("export_request_pin");
      return bytes;
    } finally { await handle.close(); }
  } catch (error) {
    if (error instanceof Refusal) throw error;
    return refuse("export_request_pin");
  }
}

/** The key file must be the approved binding as it is: a private regular file of this user, no alias. */
async function checkKeyFile(path: string, euid: number) {
  try {
    if (!isAbsolute(path) || await realpath(path) !== path) return refuse("export_key_file_unsafe");
    const stat = await lstat(path);
    if (!stat.isFile() || stat.uid !== euid || (stat.mode & 0o077) || stat.nlink !== 1) return refuse("export_key_file_unsafe");
  } catch (error) {
    if (error instanceof Refusal) throw error;
    return refuse("export_key_file_unsafe");
  }
}

async function main() {
  if (process.env.PAPERCLIP_NATIVE_HARNESS_SESSION_EXPORT !== "true") return refuse("export_mode_required");
  const euid = process.geteuid?.();
  if (euid === undefined || euid === 0) return refuse("export_root_user_refused");
  const args = process.argv.slice(2);
  if (args.length !== 3) return refuse("export_arguments_invalid");
  const [requestPath, requestSha256, outDir] = args as [string, string, string];
  if (!isAbsolute(requestPath) || !/^[a-f0-9]{64}$/.test(requestSha256) || !isAbsolute(outDir)) return refuse("export_arguments_invalid");
  const env = process.env;
  if (env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN?.trim() || env.PAPERCLIP_MANAGED_CONFIG !== undefined) {
    return refuse("export_managed_cloud_unsupported");
  }
  const databaseUrl = env.DATABASE_URL?.trim();
  if (!databaseUrl) return refuse("export_database_unset");
  const bucket = env.PAPERCLIP_STORAGE_S3_BUCKET?.trim(), region = env.PAPERCLIP_STORAGE_S3_REGION?.trim();
  if (env.PAPERCLIP_STORAGE_PROVIDER !== "s3" || !bucket || !region) return refuse("export_storage_not_s3");
  if (!env.PAPERCLIP_SECRETS_MASTER_KEY?.trim()) {
    const keyFile = env.PAPERCLIP_SECRETS_MASTER_KEY_FILE?.trim();
    if (!keyFile) return refuse("export_key_binding_unset");
    await checkKeyFile(keyFile, euid);
  }
  const requestBytes = await readPinnedRequest(requestPath, requestSha256, euid);

  const [{ createDb, closeRegisteredClients }, { sql }, { createLocalEncryptedCipher }, { createS3StorageProvider }, { createStorageService },
    exporter] = await Promise.all([
    import("@paperclipai/db/client"), import("drizzle-orm"), import("../secrets/local-encrypted-provider.js"),
    import("../storage/s3-provider.js"), import("../storage/service.js"),
    import("../services/native-runtime/native-harness-session-export.js"),
  ]);
  let request: ReturnType<typeof exporter.parseNativeHarnessSessionExportRequest>;
  try { request = exporter.parseNativeHarnessSessionExportRequest(requestBytes); }
  catch (error) {
    return refuse(error instanceof exporter.NativeHarnessSessionExportError ? error.code : "export_request_invalid");
  }
  let cipher: ReturnType<typeof createLocalEncryptedCipher>;
  try { cipher = createLocalEncryptedCipher("read", { readOnly: true }); } catch { return refuse("export_key_unavailable"); }

  const url = exporter.nativeHarnessSessionExportDatabaseUrl(databaseUrl);
  const cancellation = new AbortController();
  const stop = () => cancellation.abort(new Error("export_stopped"));
  process.once("SIGINT", stop); process.once("SIGTERM", stop);
  try {
    const db = createDb(url, { maxConnections: 2, connectTimeoutSeconds: 10 });
    let readOnly = false;
    try {
      const [row] = await db.execute<{ default_transaction_read_only: string }>(sql`show default_transaction_read_only`);
      readOnly = row?.default_transaction_read_only === "on";
    } catch { readOnly = false; }
    if (!readOnly) return refuse("export_database_not_read_only");
    const storage = createStorageService(createS3StorageProvider({ bucket, region,
      endpoint: env.PAPERCLIP_STORAGE_S3_ENDPOINT?.trim() || undefined, prefix: env.PAPERCLIP_STORAGE_S3_PREFIX ?? "",
      forcePathStyle: env.PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE === "true" }));
    let result: Awaited<ReturnType<typeof exporter.exportNativeHarnessPiSessions>>;
    try {
      result = await exporter.exportNativeHarnessPiSessions({ db, storage, cipher, request, requestSha256, outDir,
        signal: cancellation.signal, rowStatuses: ["current"], downloadIdleTimeoutMs: ROW_DOWNLOAD_IDLE_MS, rowMaxMs: ROW_MAX_MS,
        onRow: record => { stdout(`${JSON.stringify(record)}\n`); } });
    } catch (error) {
      return refuse(error instanceof exporter.NativeHarnessSessionExportError ? error.code : "export_failed");
    }
    stdout(`${JSON.stringify(result.summary)}\n`);
    process.exitCode = result.summary.publication === "incomplete" ? 3 : result.summary.failed ? 2 : 0;
  } finally {
    process.off("SIGINT", stop); process.off("SIGTERM", stop);
    await closeRegisteredClients(url, { scope: "database" }).catch(() => undefined);
  }
}

await main().catch(error => block(error instanceof Refusal ? error.code : "export_failed"));
