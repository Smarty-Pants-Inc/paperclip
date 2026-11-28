import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { constants as fsConstants, promises as fs } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createWorkspaceManifest, WorkspaceManifestMap, workspacePathMatcher, type PathManifest, type WorkspacePaths, type WorkspaceManifestWriter } from "./workspace-manifest.js";
import { shouldExcludePath } from "./exclude-patterns.js";
import { runSnapshotThread } from "./workspace-snapshot-thread.js";
import type { WorkspaceRestoreDiagnostic } from "./workspace-restore-diagnostics.js";

export type SnapshotEntry =
  | { kind: "dir" }
  | { kind: "file"; mode: number; hash: string }
  | { kind: "symlink"; target: string };

export interface DirectorySnapshot {
  exclude: string[];
  entries: Map<string, SnapshotEntry> | WorkspaceManifestMap<SnapshotEntry>;
  ignoredPaths?: WorkspacePaths;
}

export interface LegacySerializedDirectorySnapshot {
  version: 1;
  exclude: string[];
  entries: Array<[string, SnapshotEntry]>;
}

export type SerializedDirectorySnapshot = LegacySerializedDirectorySnapshot | {
  version: 2;
  exclude: string[];
  entries: PathManifest;
  ignoredPaths?: WorkspacePaths;
};
const ownedDirectorySnapshots = new WeakMap<DirectorySnapshot, string>();
export async function disposeDirectorySnapshot(snapshot: DirectorySnapshot | null): Promise<void> {
  if (!snapshot) return;
  if (snapshot.entries instanceof WorkspaceManifestMap) {
    snapshot.entries.close();
    const ownedDirectory = ownedDirectorySnapshots.get(snapshot);
    ownedDirectorySnapshots.delete(snapshot);
    if (ownedDirectory) await fs.rm(ownedDirectory, { recursive: true, force: true });
  }
}

function parseManifestEntry(value: string): SnapshotEntry {
  const result = parseSnapshotEntry(JSON.parse(value));
  if (!result) throw new Error("Invalid workspace baseline entry");
  return result;
}

/** Call only after the controller validates a persisted manifest's path and digest. */
export function openDirectorySnapshot(value: Extract<SerializedDirectorySnapshot, { version: 2 }>): DirectorySnapshot {
  return { exclude: value.exclude, entries: new WorkspaceManifestMap(value.entries, parseManifestEntry), ignoredPaths: value.ignoredPaths };
}

function isSafeSnapshotRelativePath(value: string): boolean {
  if (!value || path.posix.isAbsolute(value) || path.win32.isAbsolute(value)) {
    return false;
  }
  return !value.split(/[\\/]/).some((segment) => segment === "..");
}

function parseSnapshotEntry(value: unknown): SnapshotEntry | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const candidate = value as Record<string, unknown>;
  if (candidate.kind === "dir") return { kind: "dir" };
  if (candidate.kind === "symlink" && typeof candidate.target === "string") {
    return { kind: "symlink", target: candidate.target };
  }
  if (
    candidate.kind === "file" &&
    typeof candidate.mode === "number" &&
    Number.isInteger(candidate.mode) &&
    candidate.mode >= 0 &&
    typeof candidate.hash === "string" &&
    /^[0-9a-f]{64}$/.test(candidate.hash)
  ) {
    return { kind: "file", mode: candidate.mode, hash: candidate.hash };
  }
  return null;
}

export function serializeDirectorySnapshot(
  snapshot: DirectorySnapshot,
): SerializedDirectorySnapshot {
  if (snapshot.entries instanceof WorkspaceManifestMap) return {
    version: 2, exclude: [...snapshot.exclude], entries: snapshot.entries.manifest,
    ...(snapshot.ignoredPaths ? { ignoredPaths: snapshot.ignoredPaths } : {}),
  };
  return {
    version: 1,
    exclude: [...snapshot.exclude],
    entries: [...snapshot.entries.entries()].sort(([left], [right]) =>
      left.localeCompare(right),
    ),
  };
}

export function parseDirectorySnapshot(
  value: unknown,
): DirectorySnapshot | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const candidate = value as Record<string, unknown>;
  if (
    candidate.version !== 1 ||
    !Array.isArray(candidate.exclude) ||
    !candidate.exclude.every((entry) => typeof entry === "string") ||
    !Array.isArray(candidate.entries)
  ) {
    return null;
  }
  const entries = new Map<string, SnapshotEntry>();
  for (const rawEntry of candidate.entries) {
    if (!Array.isArray(rawEntry) || rawEntry.length !== 2) return null;
    const [relative, rawSnapshotEntry] = rawEntry;
    if (typeof relative !== "string" || !isSafeSnapshotRelativePath(relative)) {
      return null;
    }
    const entry = parseSnapshotEntry(rawSnapshotEntry);
    if (!entry || entries.has(relative)) return null;
    entries.set(relative, entry);
  }
  return {
    exclude: [...new Set(candidate.exclude as string[])],
    entries,
  };
}

export function directorySnapshotSha256(snapshot: DirectorySnapshot): string {
  if (!(snapshot.entries instanceof WorkspaceManifestMap)) return createHash("sha256")
    .update(JSON.stringify(serializeDirectorySnapshot(snapshot))).digest("hex");
  const digest = createHash("sha256").update("workspace-baseline-v2\0").update(JSON.stringify(snapshot.exclude));
  for (const entry of snapshot.entries) digest.update(JSON.stringify(entry)).update("\0");
  return digest.digest("hex");
}

async function hashFile(filePath: string): Promise<string> {
  return await new Promise((resolve, reject) => {
    const hash = createHash("sha256");
    const stream = createReadStream(filePath);
    stream.on("data", (chunk) => hash.update(chunk));
    stream.on("error", reject);
    stream.on("end", () => resolve(hash.digest("hex")));
  });
}

const isVanishedEntry = (error: unknown) => (error as NodeJS.ErrnoException | null)?.code === "ENOENT";

async function* walkDirectory(
  root: string, exclude: readonly string[], ignored: ReturnType<typeof workspacePathMatcher>, relative = "",
): AsyncGenerator<[string, SnapshotEntry]> {
  const readEntry = async (nextRelative: string): Promise<[string, SnapshotEntry | null]> => {
    const fullPath = path.join(root, nextRelative);
    try {
      const stats = await fs.lstat(fullPath);
      if (stats.isDirectory()) return [nextRelative, { kind: "dir" }];
      if (stats.isSymbolicLink()) return [nextRelative, { kind: "symlink", target: await fs.readlink(fullPath) }];
      if (stats.isFile()) return [nextRelative, { kind: "file", mode: stats.mode, hash: await hashFile(fullPath) }];
    } catch (error) {
      if (!isVanishedEntry(error)) throw error;
    }
    return [nextRelative, null];
  };
  const visitBatch = async function* (paths: string[]): AsyncGenerator<[string, SnapshotEntry]> {
    const results = await Promise.allSettled(paths.map(readEntry));
    for (const result of results) if (result.status === "rejected") throw result.reason;
    for (const result of results) {
      if (result.status !== "fulfilled") continue;
      const [nextRelative, entry] = result.value;
      if (!entry) continue;
      yield [nextRelative, entry];
      if (entry.kind === "dir") yield* walkDirectory(root, exclude, ignored, nextRelative);
    }
  };
  const current = relative ? path.join(root, relative) : root;
  const dir = await fs.opendir(current).catch((error: unknown) => {
    if (relative && isVanishedEntry(error)) return null;
    throw error;
  });
  if (!dir) return;
  let batch: string[] = [];
  for await (const entry of dir) {
    const nextRelative = relative ? path.posix.join(relative, entry.name) : entry.name;
    if (shouldExcludePath(nextRelative, exclude) || ignored.matches(nextRelative)) continue;
    batch.push(nextRelative);
    if (batch.length === 16) {
      yield* visitBatch(batch);
      batch = [];
    }
  }
  if (batch.length) yield* visitBatch(batch);
}

async function readSnapshotEntry(root: string, relative: string): Promise<SnapshotEntry | null> {
  const fullPath = path.join(root, relative);
  let stats;
  try {
    stats = await fs.lstat(fullPath);
  } catch (error) {
    // Only proved absence is 'no entry'; any other error (EACCES, EIO, ...) is unknown state and fails the merge.
    const code = (error as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return null;
    throw error;
  }

  if (stats.isDirectory()) return { kind: "dir" };
  if (stats.isSymbolicLink()) {
    return {
      kind: "symlink",
      target: await fs.readlink(fullPath),
    };
  }
  if (!stats.isFile()) return null;

  return {
    kind: "file",
    mode: stats.mode,
    hash: await hashFile(fullPath),
  };
}

function entriesMatch(left: SnapshotEntry | null | undefined, right: SnapshotEntry | null | undefined): boolean {
  if (!left || !right) return false;
  if (left.kind !== right.kind) return false;
  if (left.kind === "dir") return true;
  if (left.kind === "symlink" && right.kind === "symlink") {
    return left.target === right.target;
  }
  if (left.kind === "file" && right.kind === "file") {
    return left.mode === right.mode && left.hash === right.hash;
  }
  return false;
}

function directorySnapshotsMatch(left: DirectorySnapshot, right: DirectorySnapshot): boolean {
  if (left.entries.size !== right.entries.size) return false;
  for (const [relative, entry] of right.entries) {
    if (!entriesMatch(left.entries.get(relative), entry)) return false;
  }
  return true;
}

const LOCK_WAIT_MS = 30_000;
const LOCK_DIAGNOSTIC_READ_TIMEOUT_MS = 100;
const activeDirectoryMergeLocks = new Set<string>();
const MAX_LOCK_DIAGNOSTIC_AGE_MS = 7 * 24 * 60 * 60 * 1000;
export type DirectoryMergeLockOperation =
  | "agent_directory_prepare"
  | "agent_directory_release"
  | "agent_directory_collect"
  | "agent_directory_checkpoint"
  | "agent_directory_handoff";

/** Evidence only: neither process age nor this module's holder set can prove
 * that a lock in another process or PID namespace is safe to reclaim. */
async function directoryMergeLockDiagnostics(lockDir: string, waitMs: number, ownerPath: string): Promise<Record<string, string | number | boolean>> {
  const diagnostics: Record<string, string | number | boolean> = {
    ownerState: "unknown",
    knownLocalHolder: activeDirectoryMergeLocks.has(lockDir),
    waitMs: Math.min(MAX_LOCK_DIAGNOSTIC_AGE_MS, Math.max(0, Math.floor(waitMs))),
  };
  const controller = new AbortController();
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    // Abort is best effort: race the read as well so a stalled filesystem
    // cannot keep the original lock timeout from reaching its caller.
    const raw = await Promise.race([
      fs.readFile(ownerPath, { encoding: "utf8", signal: controller.signal }),
      new Promise<undefined>((resolve) => {
        timeout = setTimeout(() => resolve(undefined), LOCK_DIAGNOSTIC_READ_TIMEOUT_MS);
      }),
    ]);
    if (raw === undefined) return diagnostics;
    let owner: { pid?: unknown; createdAt?: unknown } | null;
    try {
      owner = JSON.parse(raw) as typeof owner;
    } catch {
      diagnostics.ownerState = "invalid";
      return diagnostics;
    }
    if (!owner || !Number.isSafeInteger(owner.pid) || (owner.pid as number) <= 0) {
      diagnostics.ownerState = "invalid";
      return diagnostics;
    }
    const pid = owner.pid as number;
    diagnostics.ownerSameProcess = pid === process.pid;
    try {
      process.kill(pid, 0);
      diagnostics.ownerState = "alive";
    } catch (error) {
      diagnostics.ownerState = (error as NodeJS.ErrnoException).code === "ESRCH" ? "dead" : "unknown";
    }
    const createdAt = typeof owner.createdAt === "string" ? Date.parse(owner.createdAt) : NaN;
    const ageMs = Date.now() - createdAt;
    if (Number.isFinite(ageMs) && ageMs >= 0) {
      diagnostics.ownerAgeMs = Math.min(MAX_LOCK_DIAGNOSTIC_AGE_MS, Math.floor(ageMs));
      if (pid === process.pid) diagnostics.ownerPredatesProcess = ageMs > process.uptime() * 1000 + 1000;
    }
  } catch (error) {
    diagnostics.ownerState = (error as NodeJS.ErrnoException).code === "ENOENT" ? "missing" : "unknown";
  } finally {
    clearTimeout(timeout);
    controller.abort();
  }
  return diagnostics;
}

/**
 * The stable `code` a lock-timeout error carries, so a caller can identify it
 * without matching on the error message text (the message embeds the lock
 * directory path).
 */
export const WORKSPACE_RESTORE_LOCK_TIMEOUT_CODE = "ERR_WORKSPACE_RESTORE_LOCK_TIMEOUT";

/**
 * The closed set of codes a failed workspace restore can carry off the
 * sandbox. Every code is safe to store on a run record readable by any
 * same-company actor: none embeds a filesystem path, a raw error message, or
 * a process id.
 */
export type WorkspaceRestoreFailureCode =
  | "restore_permission_denied"
  | "restore_lock_timeout"
  | "restore_unsafe_archive"
  | "restore_invalid_metadata"
  | "restore_failed";

/**
 * The outcome of one workspace restore. `ok: true` on a clean restore. `ok:
 * false` carries one allowlisted {@link WorkspaceRestoreFailureCode} — never a
 * raw error, a path, or a process id.
 */
export type WorkspaceRestoreOutcome =
  | { readonly ok: true }
  | { readonly ok: false; readonly code: WorkspaceRestoreFailureCode; readonly diagnostic?: WorkspaceRestoreDiagnostic };

/**
 * Classifies a caught workspace-restore error into one allowlisted code. Maps
 * `EACCES` and `EPERM` to a permission failure, the merge-lock timeout
 * (matched by {@link WORKSPACE_RESTORE_LOCK_TIMEOUT_CODE}, never by the error
 * message text) to a lock-timeout failure, and every other error to a generic
 * failure. The known Daytona confinement diagnostic also identifies unsafe
 * archives across plugin transports that retain only a message. Never returns
 * raw messages, paths or process IDs.
 */
export function classifyWorkspaceRestoreFailure(error: unknown): WorkspaceRestoreFailureCode {
  const code = error && typeof error === "object" ? (error as NodeJS.ErrnoException).code : undefined;
  if (code === "WORKSPACE_RESTORE_INVALID_GIT_METADATA") return "restore_invalid_metadata";
  if (code === "EACCES" || code === "EPERM") return "restore_permission_denied";
  if (code === WORKSPACE_RESTORE_LOCK_TIMEOUT_CODE) return "restore_lock_timeout";
  const message = error instanceof Error ? error.message : "";
  const archiveRefused = /Daytona syncOut refusing (?:tarball (?:with an unparseable entry listing|(?:link whose target|member that) escapes the extraction dir)|unparseable or ambiguous (?:sym|hard)link entry)/.test(message);
  const outboundPathRefused = /Daytona sync source path (?:is not a confined absolute path|escapes the workspace remote dir):/.test(message);
  // These are the fail-closed guard's own exit codes. Transport/command failures
  // with other exit codes retain the existing transient failure policy.
  const outboundGuardRefused = /Daytona outbound symlink-escape guard command failed \(exit (?:40|41|42|44|45)\)/.test(message);
  if (code === "WORKSPACE_RESTORE_UNSAFE_ARCHIVE" ||
      archiveRefused || outboundPathRefused || outboundGuardRefused) {
    return "restore_unsafe_archive";
  }
  return "restore_failed";
}

/**
 * The fixed, allowlisted line an ACP adapter writes to the run log when a
 * workspace restore fails. Every call site must pass this to `onLog` instead
 * of the caught error's own message: the caught error can carry a host
 * filesystem path or the lock owner's process id, and the run log is
 * readable by any same-company actor. Never add the code's raw
 * `Error.message` to this text.
 */
export function describeWorkspaceRestoreFailure(code: WorkspaceRestoreFailureCode): string {
  switch (code) {
    case "restore_permission_denied":
      return "the restore could not write to the workspace (permission denied)";
    case "restore_lock_timeout":
      return "the restore timed out waiting for the workspace merge lock";
    case "restore_unsafe_archive":
      return "the archive contains an unsafe link or path; workspace repair is required";
    case "restore_invalid_metadata":
      return "the restore metadata is invalid; workspace repair is required";
    case "restore_failed":
      return "the restore failed";
  }
}

async function acquireDirectoryMergeLock(lockDir: string, operation?: DirectoryMergeLockOperation, waitMs: number = LOCK_WAIT_MS): Promise<() => Promise<void>> {
  const startedAt = performance.now();
  const deadline = Date.now() + waitMs;
  const databasePath = `${lockDir}.sqlite`;
  const ownerPath = `${lockDir}.owner.json`;
  async function waitForLock(diagnosticOwnerPath: string) {
    if (Date.now() >= deadline) {
      const timeoutError: NodeJS.ErrnoException & { workspaceRestoreLock?: Record<string, string | number | boolean> } = new Error(
        `Timed out waiting for workspace restore lock at ${lockDir}`,
      );
      timeoutError.code = WORKSPACE_RESTORE_LOCK_TIMEOUT_CODE;
      // Keep the original timeout if the diagnostic read itself fails.
      timeoutError.workspaceRestoreLock = await directoryMergeLockDiagnostics(lockDir, performance.now() - startedAt, diagnosticOwnerPath).catch(() => undefined);
      if (operation && timeoutError.workspaceRestoreLock) timeoutError.workspaceRestoreLock.operation = operation;
      throw timeoutError;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }

  // SQLite's RESERVED file lock is the authority, including across processes
  // and PID namespaces. It is released by the OS on a crash. The empty database
  // is permanent: unlinking it would let contenders lock different inodes.
  // node:sqlite is already required for workspace manifests; no native add-on
  // or external flock command is needed on macOS, Linux, or Windows.
  const databaseStat = await fs.lstat(databasePath).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (databaseStat && (!databaseStat.isFile() || databaseStat.isSymbolicLink() || databaseStat.nlink !== 1)) {
    throw new Error("Directory merge lock database is not a plain, unshared file.");
  }
  // Let SQLite create and manage every descriptor for this inode. On POSIX,
  // closing a raw fs.open descriptor could release another connection's locks.
  // The parent is private (0700), including while a new file is chmodded.
  const database = new DatabaseSync(databasePath, { allowExtension: false });
  try {
    await fs.chmod(databasePath, 0o600);
    // Never block the event loop while another async operation holds the lock.
    database.exec("PRAGMA busy_timeout=0;");
    while (true) {
      try {
        database.exec("BEGIN IMMEDIATE;");
        break;
      } catch (error) {
        const code = (error as { errcode?: number }).errcode;
        if (typeof code !== "number" || (code & 0xff) !== 5) throw error; // SQLITE_BUSY
        await waitForLock(ownerPath);
      }
    }

    // Old processes do not participate in the SQLite protocol. Never infer
    // that a legacy owner is dead from PID existence, age, or missing metadata.
    // Drain old writers before upgrading. A leftover legacy directory requires
    // explicit offline cleanup; a live legacy holder can still release normally.
    while (await fs.lstat(lockDir).then(() => true, (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return false;
      throw error;
    })) await waitForLock(path.join(lockDir, "owner.json"));

    const owner = await fs.open(ownerPath, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_TRUNC | fsConstants.O_NOFOLLOW, 0o600);
    try {
      await owner.writeFile(`${JSON.stringify({ pid: process.pid, createdAt: new Date().toISOString() })}\n`, "utf8");
    } finally { await owner.close(); }
    activeDirectoryMergeLocks.add(lockDir);
    let released = false;
    return async () => {
      if (released) return;
      released = true;
      try {
        // This sidecar is diagnostic only. A failed removal cannot retain
        // ownership, and the next holder replaces it while holding the DB lock.
        await fs.unlink(ownerPath).catch(() => undefined);
      } finally {
        activeDirectoryMergeLocks.delete(lockDir);
        database.close();
      }
    };
  } catch (error) {
    database.close();
    throw error;
  }
}

const DIRECTORY_MERGE_LOCK_ROOT_MODE = 0o700;

function nonEmpty(value: string | undefined): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

/**
 * Resolves the private, instance-scoped root for every directory-merge lock:
 * `<instance root>/locks/directory-merge`. Every process that can mutate one
 * target directory must resolve to the same `PAPERCLIP_HOME` and
 * `PAPERCLIP_INSTANCE_ID`. That shared resolution is what keeps mutual
 * exclusion true for all five callers of `withDirectoryMergeLock`, including
 * the three Codex credential call sites that never touch a workspace.
 *
 * This never falls back to `os.tmpdir()` and never places the lock beside the
 * target directory: both paths funnel through this one instance-scoped root,
 * so a read-only target parent (the workspace-restore bug) cannot block a
 * lock acquisition.
 *
 * The root reads `PAPERCLIP_HOME` and `PAPERCLIP_INSTANCE_ID` from `env`, so an
 * environment-parameterized caller (a Codex credential call site that builds
 * its own `env` object instead of reading `process.env`) resolves its lock
 * root under the same instance root as the directory it protects. This never
 * reads `process.env` when the caller passes an `env`: every fallback inside
 * the resolver also reads from that same `env` object. A caller that omits
 * `env` gets `process.env`, which keeps the resolution unchanged for the
 * workspace-restore call site.
 *
 * The root is validated, not trusted: `lstat` rejects a symlink and rejects
 * any non-directory before use (fail closed). `fs.mkdir` does not change the
 * mode of a directory that already exists, so an existing valid directory
 * keeps whatever mode it already has; only a freshly created root gets mode
 * `0o700`.
 *
 * The existence check and the `mkdir` below are two separate calls, so a
 * racing writer can plant a symlink at `lockRoot` in between them. `fs.mkdir`
 * with `recursive: true` does not fail on a leaf that already exists as a
 * symlink to a real directory, so a successful `mkdir` call alone does not
 * prove the path is a plain directory. The `lstat` after `mkdir` closes that
 * window: it validates what is actually at `lockRoot` (never a `stat`, which
 * would follow the symlink) before any caller treats it as the lock root.
 */
async function resolveDirectoryMergeLockRoot(env: NodeJS.ProcessEnv = process.env): Promise<string> {
  const { resolvePaperclipInstanceRootForAdapter } = await import("./server-utils.js");
  const instanceRoot = resolvePaperclipInstanceRootForAdapter({
    homeDir: nonEmpty(env.PAPERCLIP_HOME) ?? undefined,
    instanceId: nonEmpty(env.PAPERCLIP_INSTANCE_ID) ?? undefined,
    env,
  });
  const lockRoot = path.join(instanceRoot, "locks", "directory-merge");
  const existing = await fs.lstat(lockRoot).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (existing) {
    if (existing.isSymbolicLink() || !existing.isDirectory()) {
      throw new Error(`Directory merge lock root at ${lockRoot} is not a plain directory.`);
    }
    return lockRoot;
  }
  await fs.mkdir(lockRoot, { recursive: true, mode: DIRECTORY_MERGE_LOCK_ROOT_MODE });
  const created = await fs.lstat(lockRoot);
  if (created.isSymbolicLink() || !created.isDirectory()) {
    throw new Error(`Directory merge lock root at ${lockRoot} is not a plain directory.`);
  }
  return lockRoot;
}

export async function withDirectoryMergeLock<T>(
  targetDir: string,
  fn: (canonicalTargetDir: string) => Promise<T>,
  env: NodeJS.ProcessEnv = process.env,
  diagnosticOperation?: DirectoryMergeLockOperation,
  // Test seam only: overrides how long acquisition waits before it reports a
  // timeout. Production callers must omit this and keep the real budget.
  waitMs: number = LOCK_WAIT_MS,
): Promise<T> {
  // Canonicalize before we hash or lock: a retargeted symlink must not let the
  // lock protect one directory while the caller mutates another.
  const canonicalTargetDir = await fs.realpath(targetDir);
  return withCanonicalDirectoryMergeLock(canonicalTargetDir, fn, env, diagnosticOperation, waitMs);
}

export async function withDirectoryPublicationLock<T>(
  targetDir: string,
  fn: (canonicalTargetDir: string) => Promise<T>,
  env: NodeJS.ProcessEnv = process.env,
): Promise<T> {
  const absoluteTarget = path.resolve(targetDir);
  const parent = await fs.realpath(path.dirname(absoluteTarget));
  const canonicalTargetDir = path.join(parent, path.basename(absoluteTarget));
  const assertSafeLeaf = async () => {
    const leaf = await fs.lstat(canonicalTargetDir).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
    if (leaf && (!leaf.isDirectory() || leaf.isSymbolicLink())) {
      throw new Error(`Directory publication target at ${canonicalTargetDir} is not a plain directory.`);
    }
  };
  await assertSafeLeaf();
  return withCanonicalDirectoryMergeLock(canonicalTargetDir, async () => {
    await assertSafeLeaf();
    return fn(canonicalTargetDir);
  }, env);
}

export async function tryWithDirectoryMergeLock<T>(targetDir: string, fn: () => Promise<T>): Promise<T | undefined> {
  const canonicalTargetDir = await fs.realpath(targetDir);
  try {
    return await withCanonicalDirectoryMergeLock(canonicalTargetDir, fn, process.env, undefined, 0);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === WORKSPACE_RESTORE_LOCK_TIMEOUT_CODE) return undefined;
    throw error;
  }
}

async function withCanonicalDirectoryMergeLock<T>(
  canonicalTargetDir: string,
  fn: (canonicalTargetDir: string) => Promise<T>,
  env: NodeJS.ProcessEnv,
  diagnosticOperation?: DirectoryMergeLockOperation,
  waitMs: number = LOCK_WAIT_MS,
): Promise<T> {
  const lockRoot = await resolveDirectoryMergeLockRoot(env);
  const lockKey = createHash("sha256").update(canonicalTargetDir).digest("hex");
  const releaseLock = await acquireDirectoryMergeLock(path.join(lockRoot, `${lockKey}.lock`), diagnosticOperation, waitMs);
  try {
    return await fn(canonicalTargetDir);
  } finally {
    await releaseLock();
  }
}

type StagedFile = { temporary: string; targetPath: string; symlink?: boolean };

/** Every mutation of the target goes through a parent that is exactly its own plain path under the target: the nearest
 * existing ancestor of `absolute`'s parent must resolve to itself (no symlinked segment), or the path is refused. A full
 * capture never descends a symlink; a per-path read or write would (Astra M7 / M8). `plain` caches proved directories
 * for this merge (the target is written only by this merge, under its lock). */
async function isConfinedParent(targetDir: string, absolute: string, plain: Set<string>): Promise<boolean> {
  for (let dir = path.dirname(absolute); ; dir = path.dirname(dir)) {
    if (dir !== targetDir && !dir.startsWith(`${targetDir}${path.sep}`)) return false;
    if (plain.has(dir)) return true;
    let real: string;
    try { real = await fs.realpath(dir); } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if ((code === "ENOENT" || code === "ENOTDIR") && dir !== targetDir) continue; // not made yet: its nearest existing ancestor decides
      throw error;
    }
    if (real !== dir) return false;
    plain.add(dir);
    return true;
  }
}

async function requireConfinedParent(targetDir: string, absolute: string, plain: Set<string>): Promise<void> {
  if (!await isConfinedParent(targetDir, absolute, plain))
    throw Object.assign(new Error("Directory merge refused a path whose parent is not a plain directory inside the target"),
      { code: "PAPERCLIP_MERGE_UNSAFE_PARENT" });
}

/** Directories and symlinks are applied in path order at once; a regular file is copied to a temporary sibling and
 * returned for the batch publish in mergeDirectoryWithBaseline (Smarty speed/one: the per-file fsync made a 16k-file
 * repository merge take ~80 s). */
async function copySnapshotEntry(sourceDir: string, targetDir: string, relative: string, entry: SnapshotEntry,
  temporaryFor: (targetPath: string) => string, changed: string[], plain: Set<string>): Promise<StagedFile | null> {
  const sourcePath = path.join(sourceDir, relative);
  const targetPath = path.join(targetDir, relative);
  await requireConfinedParent(targetDir, targetPath, plain);

  if (entry.kind === "dir") {
    const existing = await fs.lstat(targetPath).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
    if (existing?.isDirectory()) {
      return null;
    }
    if (existing) {
      await fs.rm(targetPath, { recursive: true, force: true }).catch(() => undefined);
    }
    await fs.mkdir(targetPath, { recursive: true });
    changed.push(targetPath);
    return null;
  }

  await fs.mkdir(path.dirname(targetPath), { recursive: true });
  if (entry.kind === "symlink") {
    // Old link or new link, never none: the new link is made aside and renamed over the old one with the files.
    const temporary = temporaryFor(targetPath);
    await fs.symlink(entry.target, temporary);
    return { temporary, targetPath, symlink: true };
  }
  // An interrupted restore must not leave a truncated current file. The incoming bytes go to a temporary sibling; the
  // caller makes every staged file durable in ONE flush before any rename publishes it, then flushes the renames.
  const temporary = temporaryFor(targetPath);
  try {
    await fs.copyFile(sourcePath, temporary, fsConstants.COPYFILE_FICLONE).catch(async () => {
      await fs.copyFile(sourcePath, temporary);
    });
    await fs.chmod(temporary, entry.mode);
    return { temporary, targetPath };
  } catch (error) {
    await fs.rm(temporary, { force: true });
    throw error;
  }
}

const MERGE_COPY_CONCURRENCY = 32;
const execFileAsync = promisify(execFile);

/** One flush of the target filesystem (syncfs through coreutils `sync -f`); if that is unavailable, fsync every given
 * path (the staged files before the renames, their directories after), MERGE_COPY_CONCURRENCY at a time. Either way
 * nothing is renamed into place before its bytes are durable, and success is not recorded before the renames are. */
async function flushTargetFilesystem(targetDir: string, files: readonly string[], removed?: ReadonlySet<string>): Promise<void> {
  try {
    await execFileAsync("sync", ["-f", targetDir], { timeout: 120_000 });
    return;
  } catch { /* fall through to per-file fsync */ }
  // A directory this merge removed (or one under it) is proved absent: its surviving parent is in the list and flushed.
  const removedHere = (file: string) => {
    for (let dir = file; dir.startsWith(targetDir) && dir !== targetDir; dir = path.dirname(dir)) if (removed?.has(dir)) return true;
    return false;
  };
  await runBounded(files, async file => {
    const handle = await fs.open(file, "r").catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT" && removedHere(file)) return null;
      throw error;
    });
    if (!handle) return;
    try { await handle.sync(); } finally { await handle.close(); }
  });
}

async function runBounded<T>(items: readonly T[], work: (item: T) => Promise<void>): Promise<void> {
  let next = 0, failure: unknown = null;
  const worker = async () => {
    while (failure === null && next < items.length) {
      const item = items[next++]!;
      try { await work(item); } catch (error) { failure ??= error; }
    }
  };
  await Promise.all(Array.from({ length: Math.min(MERGE_COPY_CONCURRENCY, items.length) }, worker));
  if (failure !== null) throw failure;
}

/** Every directory from each path's parent up to the target itself: the entries a crash could lose (a created
 * directory's own entry lives in its parent, all the way up). */
function ancestorDirectories(targetDir: string, paths: readonly string[]): string[] {
  const dirs = new Set<string>();
  for (const changedPath of paths) {
    for (let dir = path.dirname(changedPath); !dirs.has(dir); dir = path.dirname(dir)) {
      dirs.add(dir);
      if (dir === targetDir || !dir.startsWith(`${targetDir}${path.sep}`)) break;
    }
  }
  return [...dirs];
}

/** The merge's temporaries live in ONE directory per target beside its lock, so an interrupted merge (SIGKILL) leaves
 * nothing inside the copy and the next merge clears the leftovers in one remove. On a different filesystem from the
 * target (a rename could not publish across it) the temporaries fall back to siblings of their targets. */
async function prepareMergeStaging(canonicalTargetDir: string): Promise<string | null> {
  const lockRoot = await resolveDirectoryMergeLockRoot(process.env);
  const staging = path.join(lockRoot, `${createHash("sha256").update(canonicalTargetDir).digest("hex")}.staging`);
  await fs.rm(staging, { recursive: true, force: true });
  await fs.mkdir(staging, { mode: 0o700 });
  if ((await fs.stat(staging)).dev === (await fs.stat(canonicalTargetDir)).dev) return staging;
  await fs.rm(staging, { recursive: true, force: true });
  return null;
}

export async function captureDirectorySnapshot(
  rootDir: string,
  options: { exclude?: string[]; ignoredPaths?: WorkspacePaths; diskBacked?: boolean } = {},
): Promise<DirectorySnapshot> {
  const exclude = [...new Set(options.exclude ?? [])];
  const ignored = workspacePathMatcher(options.ignoredPaths);
  let writer: WorkspaceManifestWriter | null = null;
  try {
    writer = options.diskBacked ? await createWorkspaceManifest("paperclip-workspace-baseline-") : null;
    const memory = new Map<string, SnapshotEntry>();
    for await (const [relative, entry] of walkDirectory(rootDir, exclude, ignored)) {
      if (writer) writer.add("baseline", relative, JSON.stringify(entry));
      else memory.set(relative, entry);
    }
    const manifest = writer?.paths("baseline");
    writer?.close();
    const snapshot: DirectorySnapshot = {
      exclude, ignoredPaths: options.ignoredPaths,
      entries: manifest ? new WorkspaceManifestMap(manifest, parseManifestEntry) : memory,
    };
    if (writer) ownedDirectorySnapshots.set(snapshot, path.dirname(writer.filePath));
    return snapshot;
  } catch (error) {
    writer?.close(false);
    if (writer) await fs.rm(path.dirname(writer.filePath), { recursive: true, force: true });
    throw error;
  } finally { ignored.close(); }
}

export async function captureDirectorySnapshotOffThread(
  rootDir: string,
  options: { exclude?: string[]; ignoredPaths?: WorkspacePaths; diskBacked?: boolean } = {},
): Promise<DirectorySnapshot> {
  if (!options.diskBacked) return captureDirectorySnapshot(rootDir, options);
  const result = await runSnapshotThread({ rootDir, exclude: options.exclude, ignoredPaths: options.ignoredPaths });
  try {
    const snapshot = openDirectorySnapshot(result.snapshot);
    ownedDirectorySnapshots.set(snapshot, result.directory);
    return snapshot;
  } catch (error) {
    await fs.rm(result.directory, { recursive: true, force: true });
    throw error;
  }
}

/** A disk-backed subset for independent nested-repository merges. */
export async function selectDirectorySnapshot(snapshot: DirectorySnapshot, options: {
  prefix?: string; omit?: string[]; exclude: string[]; ignoredPaths?: WorkspacePaths;
}): Promise<DirectorySnapshot> {
  const writer = await createWorkspaceManifest("paperclip-workspace-baseline-");
  try {
    for (const [relative, entry] of snapshot.entries) {
      if (options.prefix && !relative.startsWith(options.prefix)) continue;
      if (options.omit?.some((omit) => relative === omit || relative.startsWith(`${omit}/`))) continue;
      writer.add("baseline", options.prefix ? relative.slice(options.prefix.length) : relative, JSON.stringify(entry));
    }
    const result: DirectorySnapshot = { exclude: options.exclude, ignoredPaths: options.ignoredPaths,
      entries: new WorkspaceManifestMap(writer.paths("baseline"), parseManifestEntry) };
    writer.close();
    ownedDirectorySnapshots.set(result, path.dirname(writer.filePath));
    return result;
  } catch (error) {
    writer.close(false);
    await fs.rm(path.dirname(writer.filePath), { recursive: true, force: true });
    throw error;
  }
}

function orderedEntries(snapshot: DirectorySnapshot, reverse = false): Iterable<[string, SnapshotEntry]> {
  if (snapshot.entries instanceof WorkspaceManifestMap) return snapshot.entries.entries(reverse);
  return [...snapshot.entries].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0) * (reverse ? -1 : 1));
}

export class DirectoryMergeConflict extends Error {
  readonly code = "DIRECTORY_MERGE_CONFLICT";
  constructor(readonly paths: string[]) {
    super("Directory contents changed concurrently");
  }
}

/** Preflight the entire delta before writing. Identical replays are safe after
 * an interrupted apply; unrelated edits are left alone. No history is retained. */
export function directoryMergeConflicts(baseline: DirectorySnapshot, source: DirectorySnapshot, current: DirectorySnapshot): string[] {
  const same = (a: SnapshotEntry | undefined, b: SnapshotEntry | undefined) =>
    (!a && !b) || entriesMatch(a, b);
  const conflicts = new Set<string>();
  function* changedPaths() {
    for (const [name] of baseline.entries) yield name;
    for (const [name] of source.entries) if (!baseline.entries.has(name)) yield name;
  }
  for (const relative of changedPaths()) {
    const before = baseline.entries.get(relative);
    const incoming = source.entries.get(relative);
    const present = current.entries.get(relative);
    if (same(before, incoming) || same(incoming, present)) continue;
    if (!same(before, present)) conflicts.add(relative);
    // A parent removed/replaced by another writer must never be traversed.
    for (let parent = path.posix.dirname(relative); parent !== "."; parent = path.posix.dirname(parent)) {
      if (current.entries.get(parent)?.kind !== "dir" &&
          !same(current.entries.get(parent), baseline.entries.get(parent))) conflicts.add(parent);
    }
  }
  // Stream each current entry once. A replacement must not remove children
  // omitted from the baseline, including excluded or newly created files.
  for (const [child, entry] of current.entries) {
    if (same(entry, baseline.entries.get(child)) || same(entry, source.entries.get(child))) continue;
    for (let parent = path.posix.dirname(child); parent !== "."; parent = path.posix.dirname(parent)) {
      if (baseline.entries.get(parent)?.kind === "dir" && source.entries.get(parent)?.kind !== "dir") {
        conflicts.add(child);
        break;
      }
    }
  }
  return [...conflicts].sort();
}

/** Where a directory merge spent its time (ms); -1 = step not run (source given by the caller, or no current capture). */
export interface DirectoryMergeTiming {
  captureSourceMs: number;
  captureCurrentMs: number;
  applyMs: number;
  flushMs: number;
  filesWritten: number;
  entriesRemoved: number;
}

export async function mergeDirectoryWithBaseline(input: {
  baseline: DirectorySnapshot;
  sourceDir: string;
  targetDir: string;
  conflictPolicy?: "reject";
  workspaceSnapshotIsolation?: "worker";
  beforeApply?: () => Promise<void>;
  /** Runs under the writer lock after strict conflict validation, before writes. */
  afterPreflight?: () => Promise<void>;
  afterApply?: () => Promise<void>;
  /** Caller holds the target's writer lock and validated an immutable sparse
   * source. Unchanged entries need no payload and are never copied. */
  snapshots?: { source: DirectorySnapshot; current?: DirectorySnapshot };
  /** Called once when the merge applied (not on failure or a no-change merge). */
  onTiming?: (timing: DirectoryMergeTiming) => void;
}): Promise<void> {
  const capture = input.workspaceSnapshotIsolation === "worker" ? captureDirectorySnapshotOffThread : captureDirectorySnapshot;
  const options = { exclude: input.baseline.exclude, ignoredPaths: input.baseline.ignoredPaths, diskBacked: true };
  const timing: DirectoryMergeTiming = { captureSourceMs: -1, captureCurrentMs: -1, applyMs: 0, flushMs: 0, filesWritten: 0, entriesRemoved: 0 };
  let mark = performance.now();
  const since = () => { const now = performance.now(), elapsed = Math.round(now - mark); mark = now; return elapsed; };
  const source = input.snapshots?.source ?? await capture(input.sourceDir, options);
  if (!input.snapshots?.source) timing.captureSourceMs = since();
  try {
    await withDirectoryMergeLock(input.targetDir, async (canonicalTargetDir) => {
      // The staging directory is cleared first under the lock, on every merge (a no-change one too), and again at its end.
      const staging = await prepareMergeStaging(canonicalTargetDir);
      try {
      await input.beforeApply?.();
      if (!input.snapshots?.current && directorySnapshotsMatch(input.baseline, source)) {
        await input.afterPreflight?.();
        await input.afterApply?.();
        return;
      }
      // Strict preflight must see excluded children before a directory is
      // replaced. The merge still applies only the filtered source/baseline.
      // Without the strict preflight, the current tree is consulted only for the baseline entries the source dropped
      // (the delete pass below), so it is read per path there instead of capturing and hashing the whole target
      // (Smarty speed/one: a second full hash pass over a 16k-file workspace on every repository turn).
      since();
      const current = input.snapshots?.current ?? (input.conflictPolicy === "reject"
        ? await capture(canonicalTargetDir, { exclude: [], diskBacked: true }) : null);
      if (!input.snapshots?.current && current) timing.captureCurrentMs = since();
      // A per-path read resolves every parent segment (lstat follows all but the last), while a full capture never
      // descends a symlink. So a path whose parent is no longer the plain directory under the target never matches,
      // and the delete pass can never reach outside the target through a symlinked parent.
      const plain = new Set<string>();
      const currentEntry = async (relative: string) => {
        if (!await isConfinedParent(canonicalTargetDir, path.join(canonicalTargetDir, relative), plain)) return null;
        if (current) return current.entries.get(relative);
        return await readSnapshotEntry(canonicalTargetDir, relative);
      };
      try {
        if (input.conflictPolicy === "reject" && current) {
          const conflicts = directoryMergeConflicts(input.baseline, source, current);
          if (conflicts.length) throw new DirectoryMergeConflict(conflicts);
        }
        await input.afterPreflight?.();
        // Every path this merge removes, creates or replaces; their directories are flushed before success is recorded.
        const changed: string[] = [], removed = new Set<string>();
        let nextTemporary = 0;
        const temporaryFor = (targetPath: string) => staging
          ? path.join(staging, String(nextTemporary++)) : path.join(path.dirname(targetPath), `.paperclip-merge-${randomUUID()}`);
        const staged: StagedFile[] = [];
        let pending: Promise<void>[] = [], failure: unknown = null;
        const settle = async () => { await Promise.all(pending); pending = []; if (failure !== null) throw failure; };
        try {
          for (const [relative, baselineEntry] of orderedEntries(input.baseline)) {
            if (baselineEntry.kind === "dir" || source.entries.has(relative)) continue;
            if (!entriesMatch(await currentEntry(relative), baselineEntry)) continue;
            await fs.rm(path.join(canonicalTargetDir, relative), { recursive: true, force: true });
            changed.push(path.join(canonicalTargetDir, relative)); removed.add(path.join(canonicalTargetDir, relative));
            timing.entriesRemoved++;
          }
          // Reverse path order visits descendants before their parent directory. A directory under a symlinked parent is
          // not this target's and is never removed (Astra M8).
          for (const [relative, entry] of orderedEntries(input.baseline, true)) {
            if (entry.kind !== "dir" || source.entries.has(relative)) continue;
            const absolute = path.join(canonicalTargetDir, relative);
            if (!await isConfinedParent(canonicalTargetDir, absolute, plain)) continue;
            await fs.rmdir(absolute).then(() => { changed.push(absolute); removed.add(absolute); }, (error: NodeJS.ErrnoException) => {
              if (error.code !== "ENOENT" && error.code !== "ENOTEMPTY" && error.code !== "ENOTDIR") throw error;
            });
          }
          // Directories in path order; regular files and symlinks made aside (files in a bounded pool), the files' bytes
          // made durable in one flush, everything renamed into place, then every changed directory up to the target
          // flushed, all before the owner records success (afterApply).
          for (const [relative, entry] of orderedEntries(source)) {
            if (entriesMatch(input.baseline.entries.get(relative), entry) ||
                (input.conflictPolicy === "reject" && entriesMatch(current?.entries.get(relative), entry))) continue;
            if (entry.kind === "dir") {
              await settle();
              await copySnapshotEntry(input.sourceDir, canonicalTargetDir, relative, entry, temporaryFor, changed, plain);
              continue;
            }
            if (pending.length >= MERGE_COPY_CONCURRENCY) await settle();
            pending.push(copySnapshotEntry(input.sourceDir, canonicalTargetDir, relative, entry, temporaryFor, changed, plain)
              .then(file => { if (file) staged.push(file); }, error => { failure ??= error; }));
          }
          await settle();
          const files = staged.filter(file => !file.symlink);
          if (files.length) {
            const flushStart = performance.now();
            await flushTargetFilesystem(canonicalTargetDir, files.map(file => file.temporary));
            timing.flushMs = Math.round(performance.now() - flushStart);
            timing.filesWritten = files.length;
          }
          for (const file of staged) {
            await requireConfinedParent(canonicalTargetDir, file.targetPath, plain);
            const existing = await fs.lstat(file.targetPath).catch((error: NodeJS.ErrnoException) => {
              if (error.code === "ENOENT") return null;
              throw error;
            });
            if (existing?.isDirectory()) await fs.rm(file.targetPath, { recursive: true, force: true });
            await fs.rename(file.temporary, file.targetPath);
            file.temporary = "";
            changed.push(file.targetPath);
          }
          if (changed.length) {
            const flushStart = performance.now();
            await flushTargetFilesystem(canonicalTargetDir, ancestorDirectories(canonicalTargetDir, changed), removed);
            timing.flushMs += Math.round(performance.now() - flushStart);
          }
        } finally {
          await Promise.allSettled(pending);
          if (!staging) await Promise.all(staged.filter(file => file.temporary).map(file => fs.rm(file.temporary, { force: true })));
        }
        timing.applyMs = since();
        try { input.onTiming?.(timing); } catch { /* timing is evidence only */ }
        await input.afterApply?.();
      } finally { await disposeDirectorySnapshot(current); }
      } finally { if (staging) await fs.rm(staging, { recursive: true, force: true }); }
    });
  } finally { await disposeDirectorySnapshot(source); }
}

export async function directoryEntryMatchesBaseline(
  rootDir: string,
  relative: string,
  baselineEntry: SnapshotEntry,
): Promise<boolean> {
  return entriesMatch(await readSnapshotEntry(rootDir, relative), baselineEntry);
}
