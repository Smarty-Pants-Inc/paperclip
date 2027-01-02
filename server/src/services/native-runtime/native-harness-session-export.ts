// Project the parent Pi conversation (session.jsonl) out of verified native
// harness backups, for the historical import. It reads each object with the
// same reference, unwrap, AAD and decipher code as restore
// (native-harness-object.ts) and applies restore's per-entry archive rules
// (nativeHarnessArchiveGuard), but it never restores: it writes no other
// member, fetches no provider artifacts, touches no restore cache and
// publishes nothing to a harness. It only reads the database and the store.
//
// Plaintext is never written before authentication: the first pass deciphers
// the privately held ciphertext into a hash and needs the GCM tag and the
// recorded plaintext size and digest to pass. Only then does a second pass,
// over the same unchanged ciphertext file, stage the one selected member.
//
// Output is add-only. Every row is staged under the private output directory
// first; collisions and binding drift are resolved before anything is
// published; publication creates each file with a hard link that never
// replaces an existing name, then reads it back.
//
// Never log, return or keep an error message from this path: the key unwrap
// error carries a master-key fingerprint, and a JSON parse error quotes the
// text it failed on. Only the fixed codes below leave this module.
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { link, lstat, mkdir, mkdtemp, open, readdir, realpath, rmdir, unlink, type FileHandle } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable, Transform, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import tar from "tar-stream";
import { and, eq, inArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns } from "@paperclipai/db/schema/heartbeat_runs";
import { nativeHarnessBackups } from "@paperclipai/db/schema/native_harness_backups";
import type { GetObjectResult, StorageService } from "../../storage/types.js";
import { HttpError } from "../../errors.js";
import { assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher, receiveObject, reference, unwrapNativeHarnessObjectKey,
  type NativeHarnessObjectKeyRecord, type NativeHarnessObjectReference } from "./native-harness-object.js";
import { MAX_NATIVE_HARNESS_BYTES, nativeHarnessArchiveGuard } from "./native-harness-backup-archive.js";
import { canonicalProviderPackJson } from "./provider-pack-compatibility.js";

export const NATIVE_HARNESS_SESSION_EXPORT_SCHEMA = "paperclip.native-harness-session-export.v1";
export const NATIVE_HARNESS_SESSION_EXPORT_REQUEST_SCHEMA = "paperclip.native-harness-session-export-request.v1";
export const NATIVE_HARNESS_SESSION_COVERAGE_SCHEMA = "paperclip.native-harness-session-coverage.v1";
/** The external importer's per-file limit. */
export const NATIVE_HARNESS_SESSION_EXPORT_MAX_SESSION_BYTES = 64 * 1024 * 1024;
const MAX_MANIFEST_BYTES = 1024 * 1024;
const HEADER_SCAN_BYTES = 65_536;
const MAX_REQUEST_ROWS = 1000;
const MAX_REQUEST_RUNS = 10_000;

/** Codes a row can end with. Nothing else is ever reported. */
export const NATIVE_HARNESS_SESSION_EXPORT_ROW_CODES = [
  "ok", "export_row_not_found", "export_row_status_invalid", "export_row_changed", "export_run_missing",
  "export_run_binding_mismatch", "export_reference_invalid", "export_object_pin_mismatch", "export_object_version_mismatch",
  "export_object_version_unavailable", "export_key_unwrap_failed", "export_binding_mismatch", "export_key_invalid",
  "export_object_size_mismatch", "export_object_hash_mismatch", "export_download_stalled", "export_deadline",
  "export_storage_unavailable", "export_decrypt_failed", "export_plaintext_mismatch", "export_scratch_changed",
  "export_archive_invalid", "export_archive_order_unexpected", "export_manifest_mismatch", "export_manifest_unsupported",
  "export_not_pi", "export_session_identity_conflict", "export_session_missing", "export_session_not_regular",
  "export_session_too_large", "export_session_header_invalid", "export_session_mapping_conflict",
  "export_duplicate_session", "export_publication_incomplete", "export_stopped", "export_failed",
] as const;
export type NativeHarnessSessionExportRowCode = typeof NATIVE_HARNESS_SESSION_EXPORT_ROW_CODES[number];
/** Codes that refuse the whole run before any row is attempted. */
export const NATIVE_HARNESS_SESSION_EXPORT_SETUP_CODES = [
  "export_request_invalid", "export_request_duplicate", "export_root_user_refused", "export_output_invalid",
] as const;
type Code = NativeHarnessSessionExportRowCode | typeof NATIVE_HARNESS_SESSION_EXPORT_SETUP_CODES[number];

export class NativeHarnessSessionExportError extends Error {
  constructor(readonly code: Code) { super(code); this.name = "NativeHarnessSessionExportError"; }
}
const refuse = (code: Code): never => { throw new NativeHarnessSessionExportError(code); };

const PI_ID = /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const HEX64 = /^[a-f0-9]{64}$/;
const isPiId = (value: unknown): value is string => typeof value === "string" && PI_ID.test(value);
// The external importer's rule (1-1024 bytes, no controls or spaces), narrowed so a
// signed URL or other credential-bearing link cannot pass as evidence.
const isAccessRef = (value: unknown): value is string => typeof value === "string" && value.length > 0 && value.length <= 1024
  && !/[\x00-\x20\x7f?&=%@]/.test(value) && !/^[a-z][a-z0-9+.-]*:\/\/[^/]*:/i.test(value);
const isVersionId = (value: unknown): value is string => typeof value === "string" && /^[A-Za-z0-9._-]{1,1024}$/.test(value);
const PI_SESSION_MEMBER = /^runner\/pi-sessions\/[a-f0-9]{64}\/session\.jsonl$/;
const fatalText = (bytes: Uint8Array) => new TextDecoder("utf-8", { fatal: true }).decode(bytes);

export type NativeHarnessSessionExportRequestRow = {
  backupId: string; scopeDigest: string; manifestSha256: string;
  /** The store version and size the operator pinned for this object (from HeadObject). */
  objectVersionId: string; objectBytes: number;
  /** The operator's independent mapping of this backup to its original agent and Pi session. */
  agent: string; sessionId: string;
};
export type NativeHarnessSessionExportRequestRun = {
  runId: string; backupId: string; agent: string; sessionId: string;
  /** When the run's last session entry was recorded (the operator's run map). */
  lastEntryAt: string;
};
export type NativeHarnessSessionExportRequest = {
  v: 1; schema: typeof NATIVE_HARNESS_SESSION_EXPORT_REQUEST_SCHEMA; company: string; accessRef: string;
  rows: NativeHarnessSessionExportRequestRow[]; runs: NativeHarnessSessionExportRequestRun[];
};

const exactKeys = (value: unknown, keys: string[]) => !!value && typeof value === "object" && !Array.isArray(value)
  && Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));

/** Parse and check an operator request. It names one company, distinct rows and pairs, and only runs of those rows. */
export function parseNativeHarnessSessionExportRequest(bytes: Uint8Array): NativeHarnessSessionExportRequest {
  let value: unknown;
  try { value = JSON.parse(fatalText(bytes)); } catch { return refuse("export_request_invalid"); }
  if (!exactKeys(value, ["v", "schema", "company", "accessRef", "rows", "runs"])) return refuse("export_request_invalid");
  const request = value as NativeHarnessSessionExportRequest;
  if (request.v !== 1 || request.schema !== NATIVE_HARNESS_SESSION_EXPORT_REQUEST_SCHEMA || !isPiId(request.company)
    || !isAccessRef(request.accessRef) || !Array.isArray(request.rows) || request.rows.length === 0
    || request.rows.length > MAX_REQUEST_ROWS || !Array.isArray(request.runs) || request.runs.length === 0
    || request.runs.length > MAX_REQUEST_RUNS) return refuse("export_request_invalid");
  const backups = new Map<string, NativeHarnessSessionExportRequestRow>(), scopes = new Set<string>(), pairs = new Set<string>();
  for (const row of request.rows) {
    if (!exactKeys(row, ["backupId", "scopeDigest", "manifestSha256", "objectVersionId", "objectBytes", "agent", "sessionId"])
      || !isPiId(row.backupId) || typeof row.scopeDigest !== "string" || !HEX64.test(row.scopeDigest)
      || typeof row.manifestSha256 !== "string" || !/^sha256:[a-f0-9]{64}$/.test(row.manifestSha256)
      || !isVersionId(row.objectVersionId) || !Number.isSafeInteger(row.objectBytes) || row.objectBytes <= 0
      || !isPiId(row.agent) || !isPiId(row.sessionId)) return refuse("export_request_invalid");
    const pair = `${row.agent}/${row.sessionId}`;
    if (backups.has(row.backupId) || scopes.has(row.scopeDigest) || pairs.has(pair)) return refuse("export_request_duplicate");
    backups.set(row.backupId, row); scopes.add(row.scopeDigest); pairs.add(pair);
  }
  const runs = new Set<string>();
  for (const run of request.runs) {
    if (!exactKeys(run, ["runId", "backupId", "agent", "sessionId", "lastEntryAt"]) || !isPiId(run.runId)
      || typeof run.lastEntryAt !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z$/.test(run.lastEntryAt)
      || !Number.isFinite(Date.parse(run.lastEntryAt))) return refuse("export_request_invalid");
    const row = backups.get(run.backupId);
    if (!row || row.agent !== run.agent || row.sessionId !== run.sessionId) return refuse("export_request_invalid");
    if (runs.has(run.runId)) return refuse("export_request_duplicate");
    runs.add(run.runId);
  }
  return request;
}

/** Only a GET of one pinned object version. The exporter holds no other storage capability. */
type PinnedRead = (signal: AbortSignal) => Promise<GetObjectResult>;
export function pinnedNativeHarnessObjectRead(storage: Pick<StorageService, "getObject">, pin: {
  companyId: string; objectKey: string; versionId: string;
}): PinnedRead {
  const get = storage.getObject.bind(storage);
  return signal => get(pin.companyId, pin.objectKey, { signal, versionId: pin.versionId });
}

type RowStatus = "current" | "superseded";
type Binding = {
  status: string; manifestSha256: string; issueId: string; runId: string; reference: string;
  agentId: string; nativeIssueId: string | null; nativeSessionId: string | null; runnerInstanceId: string | null;
};
type Staged = {
  row: NativeHarnessSessionExportRequestRow; rowStatus: RowStatus; binding: Binding; staged: string;
  agent: string; sessionId: string; bytes: number; sha256: string; lastEntryAt: string | null; entries: number;
};
export type NativeHarnessSessionExportRowRecord = {
  type: "row"; backupId: string; status: "exported" | "failed"; code: NativeHarnessSessionExportRowCode;
  rowStatus: RowStatus | null; agent: string | null; sessionId: string | null; bytes: number | null; sha256: string | null;
};
export type NativeHarnessSessionCoverageRun = {
  runId: string; backupId: string; agent: string; sessionId: string; runLastEntryAt: string;
  sessionLastEntryAt: string | null; sessionEntries: number | null;
  status: "covered" | "stale" | "unknown"; reason: "ok" | "session_earlier" | "session_not_exported" | "run_binding_mismatch" | "timestamp_unavailable";
};
export type NativeHarnessSessionExportSummary = {
  type: "summary"; schema: typeof NATIVE_HARNESS_SESSION_EXPORT_SCHEMA; requestSha256: string; company: string;
  total: number; exported: number; failed: number; codes: Record<string, number>;
  publication: "complete" | "incomplete" | "none";
  inventorySha256: string | null; coverageSha256: string | null;
  coverage: { runs: number; covered: number; stale: number; unknown: number };
};
export type NativeHarnessSessionExportResult = {
  rows: NativeHarnessSessionExportRowRecord[]; coverage: NativeHarnessSessionCoverageRun[]; summary: NativeHarnessSessionExportSummary;
};

function rowCode(error: unknown): NativeHarnessSessionExportRowCode {
  if (error instanceof NativeHarnessSessionExportError) {
    return (NATIVE_HARNESS_SESSION_EXPORT_ROW_CODES as readonly string[]).includes(error.code)
      ? error.code as NativeHarnessSessionExportRowCode : "export_failed";
  }
  const message = error instanceof Error ? error.message : "";
  switch (message) {
    case "native_harness_storage_reference_invalid": return "export_reference_invalid";
    case "native_harness_storage_binding_mismatch": return "export_binding_mismatch";
    case "native_harness_storage_size_mismatch": return "export_object_size_mismatch";
    case "native_harness_storage_hash_mismatch": return "export_object_hash_mismatch";
    case "native_harness_storage_plaintext_mismatch": return "export_plaintext_mismatch";
    case "native_harness_storage_key_invalid": return "export_key_invalid";
    case "native_harness_archive_invalid": return "export_archive_invalid";
    default: return "export_failed";
  }
}

/** The server's database URL with read-only sessions and short lock and statement bounds. */
export function nativeHarnessSessionExportDatabaseUrl(source: string) {
  const url = new URL(source);
  url.searchParams.set("default_transaction_read_only", "on");
  url.searchParams.set("lock_timeout", "5000");
  url.searchParams.set("statement_timeout", "30000");
  url.searchParams.set("idle_in_transaction_session_timeout", "30000");
  return url.href;
}

/** Short explicit read-only transactions, as the other finite maintenance entries use. */
const readOnly = <T>(db: Db, action: (tx: Db) => Promise<T>) => db.transaction(async tx => {
  await tx.execute(sql`set transaction read only`);
  await tx.execute(sql`set local statement_timeout='15s'`);
  await tx.execute(sql`set local lock_timeout='2s'`);
  return action(tx as unknown as Db);
}, { accessMode: "read only" });

async function selectBinding(db: Db, company: string, row: Pick<NativeHarnessSessionExportRequestRow, "backupId" | "scopeDigest" | "manifestSha256">) {
  return readOnly(db, async tx => {
    // The exact tuple first, then the status, so "not found" and "wrong status" stay distinct.
    const [backup] = await tx.select().from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, company), eq(nativeHarnessBackups.id, row.backupId),
      eq(nativeHarnessBackups.scopeDigest, row.scopeDigest), eq(nativeHarnessBackups.manifestSha256, row.manifestSha256)));
    if (!backup) return null;
    const [run] = await tx.select({ agentId: heartbeatRuns.agentId, nativeIssueId: heartbeatRuns.nativeIssueId,
      nativeSessionId: heartbeatRuns.nativeSessionId, runnerInstanceId: heartbeatRuns.runnerInstanceId })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, backup.runId), eq(heartbeatRuns.companyId, company)));
    return { backup, run: run ?? null };
  });
}

/** What a row says about its object. Fork: when the server last fetched the object, or tried to, is no part of that. */
function boundReference({ reference: saved }: Pick<typeof nativeHarnessBackups.$inferSelect, "reference">): string {
  const { fullRead: _fullRead, readTry: _readTry, ...reference } = saved;
  return JSON.stringify(reference);
}

function bindingOf(selected: NonNullable<Awaited<ReturnType<typeof selectBinding>>>): Binding | null {
  const { backup, run } = selected;
  if (!run) return null;
  return { status: backup.status, manifestSha256: backup.manifestSha256, issueId: backup.issueId, runId: backup.runId,
    reference: boundReference(backup), agentId: run.agentId, nativeIssueId: run.nativeIssueId,
    nativeSessionId: run.nativeSessionId, runnerInstanceId: run.runnerInstanceId };
}

/** Receive the pinned object version into a private file, bounded by an idle and an outer deadline. */
async function receivePinned(read: PinnedRead, ref: NativeHarnessObjectReference, versionId: string, target: string,
  options: { signal: AbortSignal; idleMs: number; maxMs: number }) {
  if (!Number.isSafeInteger(options.idleMs) || options.idleMs <= 0 || !Number.isSafeInteger(options.maxMs) || options.maxMs <= 0) {
    return refuse("export_failed");
  }
  const stall = new AbortController();
  const outer = setTimeout(() => stall.abort(new NativeHarnessSessionExportError("export_deadline")), options.maxMs);
  outer.unref?.();
  let idle: NodeJS.Timeout | undefined;
  const arm = () => {
    if (idle) clearTimeout(idle);
    idle = setTimeout(() => stall.abort(new NativeHarnessSessionExportError("export_download_stalled")), options.idleMs);
    idle.unref?.();
  };
  const signal = AbortSignal.any([options.signal, stall.signal]);
  try {
    arm();
    let object: GetObjectResult;
    try { object = await read(signal); }
    catch (error) {
      if (stall.signal.aborted || options.signal.aborted) throw error;
      if (error instanceof HttpError && error.status === 404) return refuse("export_object_version_unavailable");
      if (error instanceof Error && error.message === "S3 object version mismatch") return refuse("export_object_version_mismatch");
      return refuse("export_storage_unavailable");
    }
    // The store must say it served the pinned version.
    if (object.versionId !== versionId) { object.stream.destroy(); return refuse("export_object_version_mismatch"); }
    if (object.contentLength !== undefined && object.contentLength !== ref.byteSize) {
      object.stream.destroy(); return refuse("export_object_size_mismatch");
    }
    arm();
    const observed = new Transform({ transform(bytes, _encoding, callback) { arm(); callback(null, bytes); } });
    pipeline(object.stream, observed, { signal }).catch(() => undefined);
    try { await receiveObject({ ...object, stream: observed }, ref, target, signal); }
    catch (error) {
      if (stall.signal.aborted || options.signal.aborted) throw error;
      if (error instanceof Error && error.message === "S3 object version mismatch") return refuse("export_object_version_mismatch");
      const code = rowCode(error);
      return refuse(code === "export_failed" ? "export_storage_unavailable" : code);
    }
  } catch (error) {
    if (stall.signal.aborted && !options.signal.aborted) throw stall.signal.reason;
    if (options.signal.aborted) return refuse("export_stopped");
    throw error;
  } finally { clearTimeout(outer); if (idle) clearTimeout(idle); }
}

/** Decipher a slice of the held ciphertext; `final()` must authenticate it or the read fails as `export_decrypt_failed`. */
function decipherStage(decipher: ReturnType<typeof createNativeHarnessObjectDecipher>, observe: (plain: Buffer) => void) {
  return new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      const plain = decipher.update(chunk); observe(plain); callback(null, plain);
    },
    flush(callback) {
      let tail: Buffer;
      try { tail = decipher.final(); } catch { callback(new NativeHarnessSessionExportError("export_decrypt_failed")); return; }
      observe(tail); callback(null, tail);
    },
  });
}

/** Read a held file from its start by position. FileHandle streams with autoClose off block a later close. */
function readFrom(handle: FileHandle) {
  return Readable.from((async function* () {
    for (let position = 0; ;) {
      const buffer = Buffer.allocUnsafe(1 << 16);
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, position);
      if (!bytesRead) return;
      position += bytesRead;
      yield buffer.subarray(0, bytesRead);
    }
  })(), { objectMode: false });
}
/** Write to a held file; the caller syncs and closes it. */
function writeTo(handle: FileHandle) {
  return new Writable({ write(chunk: Buffer, _encoding, callback) { handle.write(chunk).then(() => callback(), callback); } });
}

async function readCiphertext(source: Readable, ref: NativeHarnessObjectReference, sink: Writable, decipher: Transform, signal: AbortSignal) {
  const ciphertext = createHash("sha256"); let ciphertextBytes = 0;
  const observed = new Transform({ transform(chunk: Buffer, _encoding, callback) {
    ciphertext.update(chunk); ciphertextBytes += chunk.length; callback(null, chunk);
  } });
  await pipeline(source, observed, decipher, sink, { signal });
  if (ciphertextBytes !== ref.byteSize || ciphertext.digest("hex") !== ref.sha256) refuse("export_scratch_changed");
}

type Manifest = { normalizedSessionId: string; runnerInstanceId: unknown; providerSessionId: unknown; providerBackendSessionId: unknown };
function readManifest(bytes: Buffer, ref: NativeHarnessObjectReference): Manifest {
  if (`sha256:${createHash("sha256").update(bytes).digest("hex")}` !== ref.manifestSha256) return refuse("export_manifest_mismatch");
  let value: Record<string, unknown>;
  try { value = JSON.parse(fatalText(bytes)); } catch { return refuse("export_manifest_unsupported"); }
  // Restore's receipt check: the manifest's provider artifacts are the reference's. They are never fetched here.
  if (!value || typeof value !== "object"
    || canonicalProviderPackJson(value.providerArtifacts) !== canonicalProviderPackJson(ref.providerArtifacts)) return refuse("export_manifest_mismatch");
  if (!value || typeof value !== "object" || value.schema !== "paperclip.native-harness-backup.v1"
    || typeof value.normalizedSessionId !== "string" || !value.normalizedSessionId) return refuse("export_manifest_unsupported");
  if (value.providerKind !== "pi_rpc" || value.driverKind !== "pi_rpc") return refuse("export_not_pi");
  const identity = value.providerSessionIdentity as Record<string, unknown> | null;
  if (!identity || typeof identity !== "object") return refuse("export_session_identity_conflict");
  return { normalizedSessionId: value.normalizedSessionId, runnerInstanceId: value.runnerInstanceId,
    providerSessionId: identity.providerSessionId, providerBackendSessionId: identity.providerBackendSessionId };
}

/** Stream the selected member to the staging file: hash, count, bound it and remember where its lines are. */
function sessionObserver(maxBytes = NATIVE_HARNESS_SESSION_EXPORT_MAX_SESSION_BYTES) {
  const hash = createHash("sha256"), head: Buffer[] = [];
  let bytes = 0, headBytes = 0, lineStart = 0, entries = 0;
  let last: { start: number; end: number } | null = null;
  const transform = new Transform({ transform(chunk: Buffer, _encoding, callback) {
    if (bytes + chunk.length > maxBytes) {
      callback(new NativeHarnessSessionExportError("export_session_too_large")); return;
    }
    hash.update(chunk);
    if (headBytes < HEADER_SCAN_BYTES) { const part = chunk.subarray(0, HEADER_SCAN_BYTES - headBytes); head.push(part); headBytes += part.length; }
    for (let at = chunk.indexOf(10); at >= 0; at = chunk.indexOf(10, at + 1)) {
      const end = bytes + at;
      if (end > lineStart) { last = { start: lineStart, end }; entries++; }
      lineStart = end + 1;
    }
    bytes += chunk.length;
    callback(null, chunk);
  } });
  return { transform, result: () => {
    if (bytes > lineStart) { last = { start: lineStart, end: bytes }; entries++; }
    return { bytes, sha256: hash.digest("hex"), head: Buffer.concat(head), last, entries };
  } };
}

/** The importer's header rule: a fatal-UTF-8 JSON `{"type":"session","id":<Pi id>}` line ending inside the first 64 KiB. */
function headerSessionId(head: Buffer): string {
  const newline = head.subarray(0, HEADER_SCAN_BYTES).indexOf(10);
  if (newline < 0) return refuse("export_session_header_invalid");
  let header: { type?: unknown; id?: unknown } | null;
  try { header = JSON.parse(fatalText(head.subarray(0, newline))); } catch { return refuse("export_session_header_invalid"); }
  if (!header || typeof header !== "object" || header.type !== "session" || !isPiId(header.id)) return refuse("export_session_header_invalid");
  return header.id;
}

type PiHistoryInput = {
  root: string; normalizedSessionId: string; providerSessionId: string; signal: AbortSignal;
  prefix?: { bytes: number; sha256: string };
  /** The other conversation that a prior save holds, if the session replaced it itself. */
  replacedIn?: (root: string) => Promise<string | undefined>;
};

function piMember(session: string) {
  return ["runner", "pi-sessions", createHash("sha256").update(session).digest("hex"), "session.jsonl"];
}

// A pack can store history elsewhere. Only actual absence counts, never
// an unreadable path or a link below the backup root (even a dangling one).
async function hasPiMember(root: string, session: string) {
  let path = root;
  for (const part of piMember(session)) {
    path = join(path, part);
    const entry = await lstat(path).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
      return null;
    });
    if (!entry) return false;
    if (entry.isSymbolicLink()) return refuse("export_archive_invalid");
  }
  return true;
}

// Only a stable, readable copy with the correct thread can report this.
// A foreign or unidentifiable header never authorizes a second transfer.
export class IdlePiPrefixMismatch extends NativeHarnessSessionExportError {
  constructor(readonly prefixes: NonNullable<PiHistoryInput["prefix"]>[]) {
    super("export_session_identity_conflict");
  }
}

async function requiredPiPrefixes(input: PiHistoryInput, priorRoots: string[]) {
  // Before rotating the private save, protect both it and the published
  // save. They may be different lengths, and either may be the newer one.
  const prefixes = input.prefix ? [input.prefix] : [];
  for (const root of priorRoots) {
    if (await hasPiMember(root, input.normalizedSessionId)) {
      // Fork: the save of a conversation that this session replaced is no prefix of the new one.
      // It is left out only if its own header names that conversation.
      const replaced = await input.replacedIn?.(root);
      const prior = await readPiHistory({ ...input, root, providerSessionId: replaced ?? input.providerSessionId }, true, []);
      if (!replaced) prefixes.push(prior);
    }
  }
  return prefixes;
}

/** Only an idle archive may omit the stock member, and only if there was
 * no such member to preserve. This is not proof of a previously saved turn. */
export async function idlePiHistory(input: PiHistoryInput, priorRoots: string[] = []) {
  const prefixes = await requiredPiPrefixes(input, priorRoots);
  if (!await hasPiMember(input.root, input.normalizedSessionId)) {
    if (prefixes.length) return refuse("export_session_missing");
    return undefined;
  }
  return readPiHistory(input, true, prefixes);
}

/** Read the same Pi member as export, without writing it anywhere. A successor must still contain
 * the complete saved prefix, even if the provider appended entries when it suspended. */
export async function savedPiHistory(input: PiHistoryInput, priorRoots: string[] = []) {
  return readPiHistory(input, false, await requiredPiPrefixes(input, priorRoots));
}

// A Pi session header can have arbitrarily large metadata before or after
// its identity. Project only the two top-level string fields while hashing.
// Even a fully JSON-escaped UUID fits in 218 bytes including quotes. Do not
// match an id in a nested object, quoted text, or a following message.
function idleHeaderIdentity() {
  let depth = 0, quoted = false, escaped = false, closed = false, ended = false, invalid = false;
  let token = "", key: string | undefined, id: unknown, type: unknown;
  const field = () => {
    if (key === "id" || key === "type") {
      if (key === "id") id = JSON.parse(token);
      else type = JSON.parse(token);
    }
    key = undefined;
    token = "";
  };
  return {
    push(bytes: Buffer) {
      if (ended || invalid) return;
      try {
        // JSON structure and both accepted strings are ASCII. Keep escapes
        // intact, including escapes split across input buffers.
        for (const c of bytes.toString("latin1")) {
          if (closed && c === "\n") { ended = true; return; }
          if (depth && c === "\n") { invalid = true; return; }
          if (quoted) {
            if (escaped) escaped = false;
            else if (c === "\\") escaped = true;
            else if (c === '"') quoted = false;
          } else {
            if (c === " " || c === "\t" || c === "\r" || c === "\n") continue;
            if (closed || (!depth && c !== "{")) { invalid = true; return; }
            if (c === '"') quoted = true;
            else if (c === "{" || c === "[") { depth++; continue; }
            else if (c === "}" || c === "]") {
              if (--depth === 0) { field(); closed = c === "}"; if (!closed) { invalid = true; return; } }
              continue;
            } else if (depth === 1 && c === ":") {
              key = token.length > 256 ? "" : JSON.parse(token);
              token = "";
              continue;
            } else if (depth === 1 && c === ",") { field(); continue; }
          }
          if (depth === 1 && token.length <= 256) token += c;
        }
      } catch { invalid = true; }
    },
    matches(expected: string) { return !invalid && closed && type === "session" && isPiId(id) && id === expected; },
  };
}

async function readPiHistory(input: PiHistoryInput, idle: boolean, prefixes: NonNullable<PiHistoryInput["prefix"]>[]) {
  const member = join(await realpath(input.root), ...piMember(input.normalizedSessionId));
  if (await realpath(member) !== member) return refuse("export_archive_invalid");
  const file = await open(member, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const before = await file.stat();
    // Fork: backup verification streams the file, not an importer payload.
    // Bound both the initial size and the running byte count by the backup limit.
    if (!before.isFile() || !before.size || before.size > MAX_NATIVE_HARNESS_BYTES) return refuse("export_archive_invalid");
    const observer = sessionObserver(MAX_NATIVE_HARNESS_BYTES);
    const identity = idle ? idleHeaderIdentity() : undefined;
    const checks = prefixes.map(({ bytes, sha256 }) => ({ remaining: bytes, sha256, hash: createHash("sha256") }));
    await pipeline(file.createReadStream({ autoClose: false }), observer.transform, new Writable({ write(chunk, _encoding, done) {
      identity?.push(chunk);
      for (const check of checks) if (check.remaining > 0) {
        const part = chunk.subarray(0, check.remaining);
        check.hash.update(part);
        check.remaining -= part.length;
      }
      done();
    } }), { signal: input.signal });
    const after = await file.stat();
    const { head, bytes, sha256, entries } = observer.result();
    // Keep the importer's strict parser for every header within its buffer.
    let header = head;
    if (idle) {
      let start = 0;
      while (head[start] === 10 || head[start] === 13) start++;
      header = head.subarray(start);
      if (bytes < HEADER_SCAN_BYTES && !header.includes(10)) header = Buffer.concat([header, Buffer.from("\n")]);
    }
    const matches = identity && !header.includes(10) ? identity.matches(input.providerSessionId)
      : headerSessionId(header) === input.providerSessionId;
    if (bytes !== before.size || before.size !== after.size || before.ctimeMs !== after.ctimeMs || entries < (idle ? 1 : 2) || !matches) {
      return refuse("export_session_identity_conflict");
    }
    if (checks.some(check => check.remaining || check.hash.digest("hex") !== check.sha256)) {
      if (idle) throw new IdlePiPrefixMismatch(prefixes);
      return refuse("export_session_identity_conflict");
    }
    return { bytes, sha256 };
  } finally { await file.close(); }
}

async function lastEntryAt(file: string, last: { start: number; end: number } | null): Promise<string | null> {
  if (!last) return null;
  const handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const bytes = Buffer.alloc(last.end - last.start);
    for (let at = 0; at < bytes.length;) {
      const { bytesRead } = await handle.read(bytes, at, bytes.length - at, last.start + at);
      if (!bytesRead) return null;
      at += bytesRead;
    }
    const entry = JSON.parse(fatalText(bytes)) as { timestamp?: unknown } | null;
    return entry && typeof entry.timestamp === "string" && Number.isFinite(Date.parse(entry.timestamp)) ? entry.timestamp : null;
  } catch { return null; } finally { await handle.close(); }
}

async function fsyncPath(path: string) {
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try { await handle.sync(); } finally { await handle.close(); }
}

async function hashFile(path: string) {
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = await handle.stat();
    if (!stat.isFile()) return null;
    const hash = createHash("sha256"); let bytes = 0;
    for await (const chunk of readFrom(handle)) { hash.update(chunk as Buffer); bytes += (chunk as Buffer).length; }
    return { bytes, sha256: hash.digest("hex"), mode: stat.mode & 0o777, nlink: stat.nlink };
  } finally { await handle.close(); }
}

async function unlinkOwn(path: string) {
  await unlink(path).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; });
}

/** Where the sealed bytes come from. They are read twice, and both readings have to be the same. */
type SealedSource = { source: () => Promise<Readable>; checkHeld?: () => Promise<void> };

/** The sealed bytes from a file in private scratch, which has to stay as it was between the two readings. */
function heldFile(encrypted: string, receive: () => Promise<void>) {
  let handle: FileHandle | undefined, held: Awaited<ReturnType<FileHandle["stat"]>>;
  return {
    async source() {
      if (!handle) {
        await receive();
        handle = await open(encrypted, constants.O_RDONLY | constants.O_NOFOLLOW);
        held = await handle.stat();
      }
      return readFrom(handle);
    },
    async checkHeld() {
      const after = await handle!.stat();
      if (after.ino !== held.ino || after.size !== held.size || after.mtimeMs !== held.mtimeMs) refuse("export_scratch_changed");
    },
    async close() { await handle?.close(); },
  };
}

type SessionBinding = Pick<Binding, "runId" | "issueId" | "nativeIssueId" | "nativeSessionId" | "runnerInstanceId">;
function checkSession(found: Manifest, binding: SessionBinding, sessionId: string) {
  if (found.providerSessionId !== sessionId
    || found.providerBackendSessionId != null && found.providerBackendSessionId !== sessionId) refuse("export_session_identity_conflict");
  if (binding.nativeIssueId !== binding.issueId || binding.nativeSessionId !== found.normalizedSessionId
    || binding.runnerInstanceId !== found.runnerInstanceId) refuse("export_run_binding_mismatch");
}

/** Every reader authenticates the whole object before parsing any entry. A file that the handoff brings additionally
 * needs the same Runner state and process marker as a read from the stopped sandbox. */
async function projectSession<T>(input: {
  sealed: SealedSource; ref: NativeHarnessObjectReference; wrapped: NativeHarnessObjectKeyRecord; key: Buffer;
  signal: AbortSignal; runner?: SessionBinding;
}, read: (body: Readable) => Promise<T>) {
  const { sealed, ref, wrapped, key, signal, runner } = input;
  // Pass 1: authenticate every byte and the recorded plaintext size and digest; keep nothing.
  const plain = createHash("sha256"); let plainBytes = 0;
  await readCiphertext(await sealed.source(), ref, new Writable({ write(_chunk, _encoding, callback) { callback(); } }),
    decipherStage(createNativeHarnessObjectDecipher(ref, wrapped, key), bytes => { plain.update(bytes); plainBytes += bytes.length; }), signal);
  assertNativeHarnessPlaintext({ sha256: plain.digest("hex"), byteSize: plainBytes }, wrapped);
  // Pass 2: the same, unchanged ciphertext again; project only the manifest (in memory) and the parent session.
  const again = createHash("sha256"); let againBytes = 0;
  const guard = nativeHarnessArchiveGuard(), extract = tar.extract();
  let manifest: Manifest | null = null, member: string | null = null;
  let session: T | null = null, stateMatches = false, markerMatches = false;
  extract.on("entry", (header, body, next) => {
    body.on("error", () => undefined);
    void (async () => {
      const name = guard.entry(header, signal);
      if (header.type !== "file") {
        if (name === "manifest.json") refuse("export_manifest_unsupported");
        if (member && name === member) refuse("export_session_not_regular");
        if (!member && PI_SESSION_MEMBER.test(name)) refuse("export_archive_order_unexpected");
        await guard.empty(body);
      } else if (name === "manifest.json") {
        if ((header.size ?? 0) > MAX_MANIFEST_BYTES) refuse("export_manifest_unsupported");
        const parts: Buffer[] = [];
        for await (const part of body) parts.push(part as Buffer);
        manifest = readManifest(Buffer.concat(parts), ref);
        member = `runner/pi-sessions/${createHash("sha256").update(manifest.normalizedSessionId).digest("hex")}/session.jsonl`;
      } else if (member && name === member) {
        if (session) refuse("export_archive_invalid");
        session = await read(body);
      } else if (runner && (name === "runner/runner-state.json" || name === "runner/runner-process.identity")) {
        if ((header.size ?? 0) > 2 * 1024 * 1024) refuse("export_run_binding_mismatch");
        const parts: Buffer[] = [];
        for await (const part of body) parts.push(part as Buffer);
        const text = fatalText(Buffer.concat(parts));
        if (name === "runner/runner-state.json") {
          const state = JSON.parse(text);
          stateMatches = state.runId === runner.runId && state.normalizedSessionId === runner.nativeSessionId
            && state.runnerInstanceId === runner.runnerInstanceId;
        } else markerMatches = text.split("\n")[3] === runner.runnerInstanceId;
      } else {
        if (!member && PI_SESSION_MEMBER.test(name)) refuse("export_archive_order_unexpected");
        for await (const _ of body) { /* drained unread */ }
      }
    })().then(() => next(), error => extract.destroy(error as Error));
  });
  await readCiphertext(await sealed.source(), ref, extract as unknown as Writable, decipherStage(createNativeHarnessObjectDecipher(ref, wrapped, key),
    bytes => { again.update(bytes); againBytes += bytes.length; }), signal);
  await sealed.checkHeld?.();
  assertNativeHarnessPlaintext({ sha256: again.digest("hex"), byteSize: againBytes }, wrapped);
  guard.finish();
  const found = manifest as Manifest | null, projected = session as T | null;
  if (!found) return refuse("export_archive_invalid");
  if (!projected) return refuse("export_session_missing");
  if (runner && (!stateMatches || !markerMatches)) return refuse("export_run_binding_mismatch");
  return { found, projected };
}

/** Opens the sealed key, reads the parent session and checks that it is the one of this run. */
async function verifiedMember(input: {
  ref: NativeHarnessObjectReference; cipher: { decrypt(material: never): string }; binding: Binding; signal: AbortSignal;
  expectedProvider: string; sealed: SealedSource;
  project: (body: Readable, observer: Transform) => Promise<void>;
}) {
  const { ref, binding, signal } = input;
  let wrapped: NativeHarnessObjectKeyRecord;
  try { wrapped = unwrapNativeHarnessObjectKey(ref, input.cipher); }
  catch (error) {
    return refuse(error instanceof Error && error.message === "native_harness_storage_binding_mismatch"
      ? "export_binding_mismatch" : "export_key_unwrap_failed");
  }
  let key: Buffer | undefined;
  try {
    key = typeof wrapped.key === "string" ? Buffer.from(wrapped.key, "base64") : Buffer.alloc(0);
    wrapped.key = "";
    if (key.length !== 32) return refuse("export_key_invalid");
    const { found, projected } = await projectSession({ sealed: input.sealed, ref, wrapped, key, signal }, async body => {
      const observer = sessionObserver();
      await input.project(body, observer.transform);
      return observer.result();
    });
    if (projected.bytes <= 0) return refuse("export_session_header_invalid");
    const sessionId = headerSessionId(projected.head);
    // The session must be the one Paperclip recorded for this backup's run.
    checkSession(found, binding, sessionId);
    if (sessionId !== input.expectedProvider) return refuse("export_session_mapping_conflict");
    return { projected, sessionId };
  } finally { key?.fill(0); }
}

/** Replay a storage object without staging anything on disk. The first pass authenticates
 * the entire archive. Check each fixed-size ciphertext block against that pass BEFORE
 * releasing it to the second decipher, even if storage changes between GETs. */
function storageReplay(storage: StorageService, ref: NativeHarnessObjectReference, signal: AbortSignal) {
  const hashes: string[] = [];
  let verified = false;
  async function* blocks() {
    const object = await storage.getObject(ref.companyId, ref.objectKey, { signal })
      .catch(() => refuse("export_storage_unavailable"));
    const size = 256 * 1024;
    let block = Buffer.allocUnsafe(size), used = 0, total = 0, index = 0;
    const checked = (bytes: Buffer) => {
      const digest = createHash("sha256").update(bytes).digest("hex");
      if (!verified) hashes.push(digest);
      else if (hashes[index++] !== digest) refuse("export_scratch_changed");
      return bytes;
    };
    try {
      for await (const chunk of object.stream) {
        signal.throwIfAborted();
        total += chunk.length;
        if (total > ref.byteSize) refuse("export_scratch_changed");
        for (let start = 0; start < chunk.length;) {
          const count = Math.min(size - used, chunk.length - start);
          block.set(chunk.subarray(start, start + count), used);
          start += count;
          used += count;
          if (used === size) {
            yield checked(block);
            block = Buffer.allocUnsafe(size);
            used = 0;
          }
        }
      }
      if (used) yield checked(block.subarray(0, used));
      verified = true;
    } catch (error) {
      if (error instanceof NativeHarnessSessionExportError) throw error;
      return refuse("export_storage_unavailable");
    } finally { object.stream.destroy(); }
  }
  return async () => Readable.from(blocks(), { objectMode: false });
}

/** Read just the authenticated parent Pi history. No export, restore or scratch files. */
export async function verifiedPiSession(input: {
  db: Db; storage: StorageService; cipher: { decrypt(material: never): string }; signal: AbortSignal;
  backup: typeof nativeHarnessBackups.$inferSelect; agentId: string; expectedProvider: string;
}) {
  const { backup } = input;
  const pin = { backupId: backup.id, scopeDigest: backup.scopeDigest, manifestSha256: backup.manifestSha256 };
  const load = async () => {
    const selected = await selectBinding(input.db, backup.companyId, pin);
    const binding = selected && bindingOf(selected);
    if (!binding || binding.runId !== backup.runId || binding.issueId !== backup.issueId || binding.agentId !== input.agentId
      || !binding.runnerInstanceId || (binding.status !== "current" && binding.status !== "superseded")) {
      return refuse("export_run_binding_mismatch");
    }
    return binding;
  };
  const binding = await load();
  const ref = (() => {
    try { return reference(backup); }
    catch { return refuse("export_reference_invalid"); }
  })();
  if (binding.reference !== boundReference(backup)) return refuse("export_binding_mismatch");
  const parts: Buffer[] = [];
  await verifiedMember({ ...input, binding, ref, sealed: { source: storageReplay(input.storage, ref, input.signal) },
    project: (body, observer) => pipeline(body, observer, new Writable({
      write(bytes, _encoding, done) { parts.push(Buffer.from(bytes)); done(); },
    }), { signal: input.signal }) }).catch(error => {
      if (input.signal.aborted) return refuse("export_deadline");
      return refuse(rowCode(error));
    });
  if (JSON.stringify(binding) !== JSON.stringify(await load())) return refuse("export_binding_mismatch");
  return Buffer.concat(parts);
}

/** A fresh handoff reads the current save, not an operator's pinned export. Only ciphertext
 * touches scratch; no restore, cache, provider artifacts or plaintext export directory. */
export async function readSavedConversation(input: {
  backup: typeof nativeHarnessBackups.$inferSelect; runner: SessionBinding; providerSessionId: string;
  storage: Pick<StorageService, "getObject">; cipher: { decrypt(material: never): string }; signal: AbortSignal; headBytes: number; tailBytes: number;
}) {
  const { backup, runner, signal } = input;
  if (backup.status !== "current" || backup.runId !== runner.runId || backup.issueId !== runner.issueId
    || !runner.runnerInstanceId || !runner.nativeSessionId) return refuse("export_run_binding_mismatch");
  const ref = reference(backup), wrapped = unwrapNativeHarnessObjectKey(ref, input.cipher);
  const scratch = await mkdtemp(join(tmpdir(), "pc-conversation-")), encrypted = join(scratch, "object");
  const sealed = heldFile(encrypted, async () => receiveObject(await input.storage.getObject(ref.companyId, ref.objectKey, { signal }), ref, encrypted, signal));
  let key: Buffer | undefined;
  try {
    key = Buffer.from(wrapped.key, "base64");
    wrapped.key = "";
    if (key.length !== 32) return refuse("export_key_invalid");
    signal.throwIfAborted();
    const { found, projected } = await projectSession({ sealed, ref, wrapped, key, signal, runner }, async body => {
      // Hold the prefix and a rolling suffix only. Drain the entire member so the
      // archive guard and the second authentication still cover the omitted middle.
      const head: Buffer[] = [], tail: Buffer[] = [];
      let headSize = 0, tailSize = 0;
      for await (const part of body) {
        const take = Math.min(input.headBytes - headSize, part.length);
        if (take) { head.push(part.subarray(0, take)); headSize += take; }
        if (take === part.length) continue;
        tail.push(part.subarray(take));
        tailSize += part.length - take;
        while (tailSize > input.tailBytes) {
          const first = tail[0]!, drop = Math.min(first.length, tailSize - input.tailBytes);
          if (drop === first.length) tail.shift();
          else tail[0] = first.subarray(drop);
          tailSize -= drop;
        }
      }
      return Buffer.concat([...head, ...tail]);
    });
    checkSession(found, runner, input.providerSessionId);
    return projected;
  } finally {
    key?.fill(0);
    await sealed.close();
    await unlinkOwn(encrypted);
    await rmdir(scratch);
  }
}

/**
 * Verify and stage one row. On success the staged plaintext session file is
 * in `staging`; on any failure nothing of this row remains there.
 */
async function stageRow(input: {
  db: Db; read: (pin: { companyId: string; objectKey: string; versionId: string }) => PinnedRead;
  cipher: { decrypt(material: never): string }; company: string; row: NativeHarnessSessionExportRequestRow;
  rowStatuses: readonly RowStatus[]; staging: string; signal: AbortSignal; idleMs: number; maxMs: number;
}): Promise<Staged> {
  const { row, staging, signal } = input;
  const selected = await selectBinding(input.db, input.company, row);
  if (!selected) return refuse("export_row_not_found");
  if (!(input.rowStatuses as readonly string[]).includes(selected.backup.status)) return refuse("export_row_status_invalid");
  const binding = bindingOf(selected);
  if (!binding) return refuse("export_run_missing");
  if (binding.agentId !== row.agent) return refuse("export_session_mapping_conflict");
  const ref = reference(selected.backup);
  if (ref.byteSize !== row.objectBytes) return refuse("export_object_pin_mismatch");
  const encrypted = join(staging, `${row.backupId}.pchn`), staged = join(staging, `${row.backupId}.jsonl`);
  const sealed = heldFile(encrypted, () => receivePinned(input.read({ companyId: ref.companyId, objectKey: ref.objectKey, versionId: row.objectVersionId }),
    ref, row.objectVersionId, encrypted, { signal, idleMs: input.idleMs, maxMs: input.maxMs }));
  let keep = false;
  try {
    const { projected, sessionId } = await verifiedMember({ ...input, ref, binding, expectedProvider: row.sessionId, sealed,
      async project(body, observer) {
        const file = await open(staged, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
        try {
          await pipeline(body, observer, writeTo(file), { signal });
          await file.sync();
        } finally { await file.close(); }
      },
    });
    keep = true;
    return { row, rowStatus: selected.backup.status as RowStatus, binding, staged, agent: binding.agentId, sessionId,
      bytes: projected.bytes, sha256: projected.sha256, lastEntryAt: await lastEntryAt(staged, projected.last), entries: projected.entries };
  } catch (error) {
    if (signal.aborted && !(error instanceof NativeHarnessSessionExportError && error.code !== "export_failed")) return refuse("export_stopped");
    throw error;
  } finally {
    await sealed.close();
    await unlinkOwn(encrypted);
    if (!keep) await unlinkOwn(staged);
  }
}

async function prepareOutput(outDir: string) {
  const euid = process.geteuid?.();
  if (euid === undefined || euid === 0) return refuse("export_root_user_refused");
  try {
    if (!outDir.startsWith("/") || await realpath(outDir) !== outDir) return refuse("export_output_invalid");
    const stat = await lstat(outDir);
    if (!stat.isDirectory() || stat.uid !== euid || (stat.mode & 0o777) !== 0o700 || (await readdir(outDir)).length) {
      return refuse("export_output_invalid");
    }
    const staging = join(outDir, ".staging"), root = join(outDir, "root");
    await mkdir(staging, { mode: 0o700 });
    await mkdir(root, { mode: 0o700 });
    for (const dir of [staging, root]) {
      const made = await lstat(dir);
      if (!made.isDirectory() || made.uid !== euid || (made.mode & 0o777) !== 0o700) return refuse("export_output_invalid");
    }
    return { staging, root };
  } catch (error) {
    if (error instanceof NativeHarnessSessionExportError) throw error;
    return refuse("export_output_invalid");
  }
}

/** Write a complete private file into the staging directory, then link it to its final name; never replace one. */
async function publishFile(staging: string, outDir: string, name: string, bytes: Buffer) {
  const temporary = join(staging, `${name}.part`), target = join(outDir, name);
  const file = await open(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
  try { await file.writeFile(bytes); await file.sync(); } finally { await file.close(); }
  await link(temporary, target);
  await unlink(temporary);
  await fsyncPath(outDir);
}

const sha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");

/**
 * Export the parent Pi session of every requested backup into a fresh private
 * output directory: `root/<backupId>/session.jsonl`, the importer inventory
 * `inventory.json`, `coverage.json` for the requested runs and `report.jsonl`.
 * Returns the report; the caller decides how to show it.
 */
export async function exportNativeHarnessPiSessions(input: {
  db: Db; storage: Pick<StorageService, "getObject">; cipher: { decrypt(material: never): string };
  request: NativeHarnessSessionExportRequest; requestSha256: string; outDir: string; signal: AbortSignal;
  /** The operator contract is current rows only. A reconciler passes superseded rows explicitly. */
  rowStatuses?: readonly RowStatus[]; downloadIdleTimeoutMs: number; rowMaxMs: number;
  onRow?: (record: NativeHarnessSessionExportRowRecord) => void;
}): Promise<NativeHarnessSessionExportResult> {
  const { request, outDir, signal } = input;
  if (!HEX64.test(input.requestSha256)) return refuse("export_request_invalid");
  const { staging, root } = await prepareOutput(outDir);
  const read = (pin: { companyId: string; objectKey: string; versionId: string }) => pinnedNativeHarnessObjectRead(input.storage, pin);
  const outcomes = new Map<string, Staged | NativeHarnessSessionExportRowCode>();
  const rowStatuses = new Map<string, RowStatus | null>();
  for (const row of request.rows) {
    try {
      if (signal.aborted) refuse("export_stopped");
      outcomes.set(row.backupId, await stageRow({ db: input.db, read, cipher: input.cipher, company: request.company, row,
        rowStatuses: input.rowStatuses ?? ["current"], staging, signal, idleMs: input.downloadIdleTimeoutMs, maxMs: input.rowMaxMs }));
    } catch (error) {
      outcomes.set(row.backupId, signal.aborted ? "export_stopped" : rowCode(error));
    }
  }
  // Collisions are resolved before anything is published.
  const pairs = new Map<string, string[]>();
  for (const [backupId, outcome] of outcomes) {
    if (typeof outcome === "string") continue;
    const pair = `${outcome.agent}/${outcome.sessionId}`;
    pairs.set(pair, [...pairs.get(pair) ?? [], backupId]);
  }
  for (const ids of pairs.values()) {
    if (ids.length < 2) continue;
    for (const id of ids) { await unlinkOwn((outcomes.get(id) as Staged).staged); outcomes.set(id, "export_duplicate_session"); }
  }
  // Recheck every binding after staging: the same row status, manifest, reference and run.
  for (const [backupId, outcome] of outcomes) {
    if (typeof outcome === "string") continue;
    let unchanged = false;
    try {
      const again = await selectBinding(input.db, request.company, outcome.row);
      const binding = again && bindingOf(again);
      unchanged = !!binding && JSON.stringify(binding) === JSON.stringify(outcome.binding);
    } catch { unchanged = false; }
    if (!unchanged) { await unlinkOwn(outcome.staged); outcomes.set(backupId, "export_row_changed"); }
  }
  let publication: NativeHarnessSessionExportSummary["publication"] = "none";
  const published: Staged[] = [];
  const toPublish = request.rows.map(row => outcomes.get(row.backupId)).filter((outcome): outcome is Staged => typeof outcome === "object");
  if (toPublish.length) {
    publication = "incomplete";
    try {
      for (const outcome of toPublish) {
        signal.throwIfAborted();
        const directory = join(root, outcome.row.backupId), target = join(directory, "session.jsonl");
        await mkdir(directory, { mode: 0o700 });
        await link(outcome.staged, target);
        await fsyncPath(directory);
        await fsyncPath(root);
        const back = await hashFile(target);
        if (!back || back.bytes !== outcome.bytes || back.sha256 !== outcome.sha256 || back.mode !== 0o600) {
          throw new Error("export_publication_readback_failed");
        }
        await unlink(outcome.staged);
        published.push(outcome);
      }
      publication = "complete";
    } catch { publication = "incomplete"; }
  }
  for (const row of request.rows) {
    const outcome = outcomes.get(row.backupId);
    rowStatuses.set(row.backupId, typeof outcome === "object" ? outcome.rowStatus : null);
  }
  const done = new Set(published.map(outcome => outcome.row.backupId));
  const rows: NativeHarnessSessionExportRowRecord[] = request.rows.map(row => {
    const outcome = outcomes.get(row.backupId)!;
    if (typeof outcome === "object" && done.has(row.backupId)) {
      return { type: "row", backupId: row.backupId, status: "exported", code: "ok", rowStatus: outcome.rowStatus,
        agent: outcome.agent, sessionId: outcome.sessionId, bytes: outcome.bytes, sha256: outcome.sha256 };
    }
    // A staged row that was not published is not exported; its verified copy stays staged.
    const code = typeof outcome === "string" ? outcome : "export_publication_incomplete";
    return { type: "row", backupId: row.backupId, status: "failed", code, rowStatus: rowStatuses.get(row.backupId) ?? null,
      agent: null, sessionId: null, bytes: null, sha256: null };
  });
  for (const record of rows) input.onRow?.(record);
  // Coverage evidence for every requested run; unknown and stale runs earn no credit.
  const runRows = publication === "complete" ? await readOnly(input.db, tx => tx.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, request.company),
      inArray(heartbeatRuns.id, request.runs.map(run => run.runId))))).catch(() => []) : [];
  const runAgents = new Map(runRows.map(run => [run.id, run.agentId]));
  const byBackup = new Map(published.map(outcome => [outcome.row.backupId, outcome]));
  const coverage: NativeHarnessSessionCoverageRun[] = request.runs.map(run => {
    const session = byBackup.get(run.backupId);
    const base = { runId: run.runId, backupId: run.backupId, agent: run.agent, sessionId: run.sessionId, runLastEntryAt: run.lastEntryAt,
      sessionLastEntryAt: session?.lastEntryAt ?? null, sessionEntries: session?.entries ?? null };
    if (!session) return { ...base, status: "unknown", reason: "session_not_exported" };
    if (runAgents.get(run.runId) !== run.agent) return { ...base, status: "unknown", reason: "run_binding_mismatch" };
    if (!session.lastEntryAt) return { ...base, status: "unknown", reason: "timestamp_unavailable" };
    return Date.parse(session.lastEntryAt) >= Date.parse(run.lastEntryAt)
      ? { ...base, status: "covered", reason: "ok" } : { ...base, status: "stale", reason: "session_earlier" };
  });
  let inventorySha256: string | null = null, coverageSha256: string | null = null;
  if (publication === "complete" && published.length) {
    const inventory = Buffer.from(`${JSON.stringify({ v: 1, source: "native-harness-backup", scope: "org", company: request.company,
      sessions: published.map(outcome => ({ agent: outcome.agent, sessionId: outcome.sessionId, backupId: outcome.row.backupId,
        scopeDigest: outcome.row.scopeDigest, manifestSha256: outcome.row.manifestSha256, accessRef: request.accessRef,
        bytes: outcome.bytes, sha256: outcome.sha256 })) }, null, 2)}\n`);
    const evidence = Buffer.from(`${JSON.stringify({ v: 1, schema: NATIVE_HARNESS_SESSION_COVERAGE_SCHEMA, company: request.company,
      inventorySha256: sha256(inventory), runs: coverage }, null, 2)}\n`);
    try {
      await publishFile(staging, outDir, "inventory.json", inventory); inventorySha256 = sha256(inventory);
      await publishFile(staging, outDir, "coverage.json", evidence); coverageSha256 = sha256(evidence);
    } catch { publication = "incomplete"; }
  }
  const codes: Record<string, number> = {};
  for (const record of rows) codes[record.code] = (codes[record.code] ?? 0) + 1;
  const exported = rows.filter(record => record.status === "exported").length;
  const summary: NativeHarnessSessionExportSummary = { type: "summary", schema: NATIVE_HARNESS_SESSION_EXPORT_SCHEMA,
    requestSha256: input.requestSha256, company: request.company, total: rows.length, exported, failed: rows.length - exported, codes,
    publication, inventorySha256: publication === "complete" ? inventorySha256 : null,
    coverageSha256: publication === "complete" ? coverageSha256 : null,
    coverage: { runs: coverage.length, covered: coverage.filter(run => run.status === "covered").length,
      stale: coverage.filter(run => run.status === "stale").length, unknown: coverage.filter(run => run.status === "unknown").length } };
  try {
    await publishFile(staging, outDir, "report.jsonl", Buffer.from([...rows, summary].map(record => `${JSON.stringify(record)}\n`).join("")));
  } catch { summary.publication = "incomplete"; }
  // An empty staging directory is removed; anything left stays for reconciliation.
  if (summary.publication !== "incomplete") await rmdir(staging).catch(() => { summary.publication = "incomplete"; });
  return { rows, coverage, summary };
}
