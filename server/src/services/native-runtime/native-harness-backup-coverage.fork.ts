import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, readdir, realpath } from "node:fs/promises";
import { dirname, join } from "node:path";
import { MAX_NATIVE_HARNESS_BYTES, MAX_NATIVE_HARNESS_ENTRIES } from "./native-harness-backup-archive.js";
import { readNativeHarnessBackupSource } from "./native-harness-backup-source.js";
import { nativeHarnessStateBase, readNativeHarnessBackupStamp, verifyNativeHarnessBackupDirectory } from "./native-harness-backup-stamp.js";

export function currentHarnessDirectory(scopeDigest: string) {
  if (!/^[a-f0-9]{64}$/.test(scopeDigest)) uncovered();
  return join(nativeHarnessStateBase(), scopeDigest, "failover-backups", "current");
}

// Validate the exact tree we will compare, not a usable previous generation.
export async function verifiedHarnessTree(root: string, scopeDigest: string, expectedDigest: string | undefined, signal: AbortSignal) {
  for (const [name, limit] of [["manifest.json", 4], ["runner/runner-state.json", 16]] as const) {
    const path = join(root, name);
    const meta = await lstat(path);
    if (!meta.isFile() || meta.size > limit * 1024 * 1024 || await realpath(path) !== path) uncovered();
  }
  const source = await readNativeHarnessBackupSource(root);
  if (!source) uncovered();
  const digest = `sha256:${createHash("sha256").update(source.manifestBytes).digest("hex")}`;
  if (expectedDigest !== undefined && digest !== expectedDigest) uncovered();
  const { manifest, state } = source;
  const lease = manifest.sourceProviderLeaseId;
  const stamp = typeof lease === "string" && readNativeHarnessBackupStamp({
    schema: "paperclip.native-harness-backup-stamp.v2", sessionScopeSha256: scopeDigest, manifestSha256: digest,
    sourceProviderLeaseId: lease, authorizedProviderLeaseId: lease, normalizedSessionId: manifest.normalizedSessionId,
    runnerInstanceId: manifest.runnerInstanceId, completedAt: manifest.completedAt,
  }, lease);
  if (!stamp || state.lifecycle !== "suspended" || !Array.isArray(manifest.directories)
    || !manifest.directories.some(dir => dir?.name === "runner") || !await verifyNativeHarnessBackupDirectory(root, stamp, signal)) uncovered();
  return { root, manifest, state };
}

// Supersession is not retention. A later journal may grow but cannot discard a
// prefix; rewritten snapshots and Pi home files need only remain present. The
// ordinary external output spool is NOT part of this walk. There is no trusted
// export receipt in a harness archive, so an archived pending body must match.
function coverage(path: string[], pi: boolean) {
  const name = path.at(-1)!;
  const outputs = path.indexOf("tool-outputs-v1");
  if (outputs >= 0 && path.slice(outputs + 1, -1).some(part => part === "pending" || part === "staged")) return "equal";
  if (path[0] !== "runner") return;
  if (path.length === 2 && (name === "runner-state.json" || name === "codex-provider-state.json")) return "present";
  if (/^(commands?|events?)\.jsonl$/.test(name)) return "prefix";
  if (!pi) return;
  if (/\.jsonl(?:\.stale-.*)?$/.test(name)) return "prefix";
  if (path.includes("pi-sessions")) return "present";
}

function uncovered(): never { throw new Error("native_harness_backup_not_covered"); }

async function compareMember(prior: string, next: string, equal: boolean, signal?: AbortSignal) {
  const flags = constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK;
  const source = await open(prior, flags);
  try {
    const candidate = await open(next, flags);
    try {
      const [a, b] = await Promise.all([source.stat(), candidate.stat()]);
      if (!a.isFile() || !b.isFile() || a.size > MAX_NATIVE_HARNESS_BYTES || b.size < a.size || (equal && b.size !== a.size)) uncovered();
      const bytes = Buffer.allocUnsafe(Math.min(a.size, 64 * 1024));
      let offset = 0;
      for await (const chunk of source.createReadStream({ autoClose: false, highWaterMark: 64 * 1024, signal })) {
        if (offset + chunk.length > a.size) uncovered();
        const read = await candidate.read(bytes, 0, chunk.length, offset);
        if (read.bytesRead !== chunk.length || !chunk.equals(bytes.subarray(0, chunk.length))) uncovered();
        offset += chunk.length;
      }
      if (offset !== a.size || a.ctimeMs !== (await source.stat()).ctimeMs || b.ctimeMs !== (await candidate.stat()).ctimeMs) uncovered();
    } finally { await candidate.close(); }
  } finally { await source.close(); }
}

/** Compare two private, bounded publication trees, never a live workspace. */
export async function assertNativeHarnessCoverage(previous: Awaited<ReturnType<typeof verifiedHarnessTree>>,
  candidate: Awaited<ReturnType<typeof verifiedHarnessTree>>, signal: AbortSignal) {
  if (previous.manifest.providerKind !== candidate.manifest.providerKind ||
    previous.manifest.normalizedSessionId !== candidate.manifest.normalizedSessionId) uncovered();
  const prior = previous.root, next = candidate.root, pi = previous.manifest.providerKind === "pi_rpc";
  let entries = 0;
  async function visit(parts: string[]): Promise<void> {
    const directory = join(prior, ...parts);
    if (await realpath(directory) !== directory) uncovered();
    for (const entry of await readdir(directory, { withFileTypes: true })) {
      signal?.throwIfAborted();
      if (++entries > MAX_NATIVE_HARNESS_ENTRIES) uncovered();
      const path = [...parts, entry.name];
      if (entry.isDirectory()) {
        await visit(path);
        continue;
      }
      const required = coverage(path, pi);
      if (!required) continue;
      const candidate = join(next, ...path);
      if (await realpath(dirname(candidate)) !== dirname(candidate)) uncovered();
      const stat = await lstat(candidate);
      if (required === "present" && entry.isSymbolicLink() && stat.isSymbolicLink()) continue;
      if (!entry.isFile() || !stat.isFile()) uncovered();
      if (required !== "present") await compareMember(join(directory, entry.name), candidate, required === "equal", signal);
    }
  }
  try { await visit([]); }
  catch { signal.throwIfAborted(); uncovered(); }
}
