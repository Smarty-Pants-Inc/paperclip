import { createHash } from "node:crypto";
import { link, mkdir, mkdtemp, readFile, rm, unlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { and, desc, eq, inArray } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { nativeSessionScopeKey, scopedRunnerdStateRoot, verifyNativeHarnessBackupStreamed } from "./native-session-executor.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS, readDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { readPreviousPiSessionFile, renderPreviousPiSession } from "./previous-pi-session.js";
import { readPreviousSessionPin, type PreviousSessionPin } from "./previous-provider-session-pin.js";
import type { PreviousProviderSession, PreviousSessionReader } from "./previous-provider-session.js";
import { transcriptCopiesAllowed } from "./transcript-copy-policy.js";
import { logger } from "../../middleware/logger.js";

const hash = (value: Buffer | string) => createHash("sha256").update(value).digest("hex");
function bound(source: PreviousProviderSession) {
  const execution = source.execution;
  return execution && execution.provider.kind === "pi_rpc" && execution.binding.companyId === source.companyId &&
    execution.binding.agentId === source.agentId && execution.binding.issueId === source.issueId && execution.binding.runId === source.sourceRunId &&
    execution.session.normalizedSessionId === source.normalizedSessionId && source.runnerInstanceId && source.providerSessionId;
}
const relativeFile = (source: PreviousProviderSession) => join("runner", "pi-sessions", hash(source.normalizedSessionId), "session.jsonl");
/** Same filesystem as the save root, but OUTSIDE the expirable session tree.
 * The path includes company/task/agent/P/person/generation AND the asking run.
 * No path from the run's JSON is ever used as filesystem authority. */
export function previousSessionPinPath(source: PreviousProviderSession, runId: string, sha256: string) {
  if (!source.execution || !/^[a-f0-9]{64}$/.test(sha256) || !/^[a-f0-9-]{36}$/.test(runId)) throw new Error("previous_session_pin_identity_invalid");
  const identity = hash(JSON.stringify([source.companyId, source.issueId, source.agentId, source.normalizedSessionId, source.providerSessionId,
    source.responsibleUserId, source.taskResponsibleUserId, source.conversationUserId, source.generation, source.connectedChat ?? null]));
  return join(dirname(scopedRunnerdStateRoot(source.execution)), "handover-pins", identity, runId, `${sha256}.jsonl`);
}

export async function pinPreviousProviderSessionSave(input: { db: Db; source: PreviousProviderSession; runId: string }): Promise<Partial<PreviousSessionPin> | null> {
  const { db, source, runId } = input;
  if (!bound(source) || !await transcriptCopiesAllowed(db, source)) return null;
  const root = scopedRunnerdStateRoot(source.execution!), scopeDigest = hash(nativeSessionScopeKey(source.execution!));
  const accept = async (backup: { manifest: { providerSessionIdentity: unknown } }) =>
    (backup.manifest.providerSessionIdentity as Record<string, unknown>)?.providerSessionId === source.providerSessionId;
  const inspect = (root: string) => verifyNativeHarnessBackupStreamed({ root, execution: source.execution!, runnerInstanceId: source.runnerInstanceId!, accept });
  let backup = await inspect(root);
  const scratch = await mkdtemp(join(tmpdir(), "previous-pin-save-"));
  let durable: { backupId: string; manifestSha256: string } | undefined;
  try {
    if (!backup) {
      const storage = durableNativeHarnessStorage();
      if (!storage) return null;
      const candidates = await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, source.companyId),
        eq(nativeHarnessBackups.scopeDigest, scopeDigest), inArray(nativeHarnessBackups.status, ["current", "superseded"])))
        .orderBy(desc(nativeHarnessBackups.createdAt)).limit(17);
      if (candidates.length > 16) return null; // refuse incomplete generation enumeration
      for (const row of candidates) {
        const attempt = join(scratch, row.id);
        if (!await readDurableNativeHarnessBackup({ db, storage, companyId: source.companyId, scopeDigest,
          backupRoot: join(attempt, "failover-backups"), exact: { backupId: row.id, manifestSha256: row.manifestSha256 }, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS })) continue;
        backup = await inspect(attempt);
        if (backup) { durable = { backupId: row.id, manifestSha256: row.manifestSha256 }; break; }
      }
    }
    if (!backup || !Number.isFinite(Date.parse(backup.manifest.completedAt))) return null;
    const manifestBytes = await readFile(join(backup.root, "manifest.json")), bytes = await readPreviousPiSessionFile(join(backup.root, relativeFile(source)));
    const header = JSON.parse(bytes.subarray(0, bytes.indexOf(10) < 0 ? bytes.length : bytes.indexOf(10)).toString("utf8"));
    if (header.type !== "session" || header.id !== source.providerSessionId) return null;
    const rendered = renderPreviousPiSession(bytes);
    if (rendered.status !== "rendered") return null;
    const sha256 = hash(bytes), manifestSha256 = `sha256:${hash(manifestBytes)}`;
    if (durable && durable.manifestSha256 !== manifestSha256) return null;
    // Recheck policy immediately before making a retention link. No await can
    // make an already forbidden owner eligible merely via saved launch config.
    if (!await transcriptCopiesAllowed(db, source)) return null;
    if (!durable) {
      const destination = previousSessionPinPath(source, runId, sha256);
      await mkdir(dirname(destination), { recursive: true, mode: 0o700 });
      const linked = await db.transaction(async tx => {
        if (!await transcriptCopiesAllowed(tx as unknown as Db, source, true)) return false;
        await link(join(backup!.root, relativeFile(source)), destination);
        // Compare against the digest computed BEFORE the link, not a new promise
        // of whatever inode happens to occupy current after a publication race.
        if (hash(await readPreviousPiSessionFile(destination)) !== sha256) {
          await unlink(destination);
          return false;
        }
        return true;
      });
      if (!linked) return null;
    }
    const stable = durable ? null : await inspect(root).catch(() => null);
    // Local candidates are re-verified as an exact generation, not substituted.
    // Durable reads use a private immutable tree already authenticated by id.
    if (!durable && (!stable || stable.root !== backup.root || JSON.stringify(stable.manifest) !== JSON.stringify(backup.manifest))) {
      const destination = previousSessionPinPath(source, runId, sha256);
      const sameBytes = (candidateRoot: string) => verifyNativeHarnessBackupStreamed({
        root: candidateRoot, execution: source.execution!, runnerInstanceId: source.runnerInstanceId!,
        accept: async candidate => {
          if (!await accept(candidate)) return false;
          try { return hash(await readPreviousPiSessionFile(join(candidate.root, relativeFile(source)))) === sha256; }
          catch { return false; }
        },
      });
      let keeper = false;
      try {
        // Enumerate both published generations, not just the first matching P.
        keeper = Boolean(await sameBytes(root));
        if (!keeper) {
          const storage = durableNativeHarnessStorage();
          if (storage) {
            const candidates = await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, source.companyId),
              eq(nativeHarnessBackups.scopeDigest, scopeDigest), inArray(nativeHarnessBackups.status, ["current", "superseded"])))
              .orderBy(desc(nativeHarnessBackups.createdAt)).limit(16);
            for (const row of candidates) {
              const attempt = join(scratch, `keeper-${row.id}`);
              if (await readDurableNativeHarnessBackup({ db, storage, companyId: source.companyId, scopeDigest,
                backupRoot: join(attempt, "failover-backups"), exact: { backupId: row.id, manifestSha256: row.manifestSha256 },
                downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS }) && await sameBytes(attempt)) {
                keeper = true; break;
              }
            }
          }
        }
      } catch { /* An unreadable/unknown keeper remains unverified for the warning. */ }
      // A verified keeper is not held: another publication can remove it.
      // Keep the pin regardless; verification only distinguishes the warning.
      logger.warn({ key: destination, issueId: source.issueId, runId, sha256 }, keeper
        ? "Previous-conversation pin retained for collection: changed save keeper verified but not held"
        : "Previous-conversation pin retained for collection: changed save has no verified keeper");
      return null;
    }
    return { sha256, byteSize: bytes.length, savedAt: backup.manifest.completedAt, turns: rendered.turns, providerSessionId: source.providerSessionId,
      scopeDigest, manifestSha256, manifest: backup.manifest as unknown as Record<string, unknown>,
      location: durable ? { kind: "durable", backupId: durable.backupId } : { kind: "link" } };
  } finally {
    // Only the durable-object case used this tree; its exact object is its
    // keeper. A local pin inode is NEVER removed by scratch cleanup.
    await rm(scratch, { recursive: true, force: true });
  }
}

/** Production hand-over reader: exact first receipt only. No box, live runner
 * folder, syncOut, mutable current generation, or fallback to another save. */
export async function readPinnedPreviousProviderSession(input: { db: Db; source: PreviousProviderSession }): ReturnType<PreviousSessionReader> {
  const { db, source } = input;
  if (!bound(source) || !source.pinRunId || !await transcriptCopiesAllowed(db, source)) return null;
  const [run] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, source.pinRunId), eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.agentId, source.agentId))).limit(1);
  const pin = readPreviousSessionPin(run?.profile?.previousProviderSessionPin);
  const descriptor = pin?.descriptor;
  if (!pin || pin.status !== "pinned" || !descriptor || pin.sha256 == null || pin.savedAt == null || pin.turns == null ||
      pin.providerSessionId !== source.providerSessionId || pin.scopeDigest !== hash(nativeSessionScopeKey(source.execution!)) ||
      ["companyId", "issueId", "agentId", "sourceRunId", "normalizedSessionId", "responsibleUserId", "taskResponsibleUserId", "conversationUserId", "generation"].some(
        key => descriptor[key as keyof typeof descriptor] !== source[key as keyof PreviousProviderSession]) ||
      JSON.stringify(descriptor.connectedChat ?? null) !== JSON.stringify(source.connectedChat ?? null) ||
      !pin.manifest || pin.manifest.normalizedSessionId !== source.normalizedSessionId ||
      (pin.manifest.providerSessionIdentity as Record<string, unknown>)?.providerSessionId !== source.providerSessionId) return null;
  let scratch: string | undefined;
  try {
    let path: string;
    if (pin.location?.kind === "link") path = previousSessionPinPath(source, source.pinRunId, pin.sha256);
    else if (pin.location?.kind === "durable" && pin.manifestSha256) {
      const storage = durableNativeHarnessStorage();
      if (!storage) return null;
      scratch = await mkdtemp(join(tmpdir(), "previous-pin-delivery-"));
      const root = join(scratch, "snapshot");
      if (!await readDurableNativeHarnessBackup({ db, storage, companyId: source.companyId, scopeDigest: pin.scopeDigest!, backupRoot: root,
        exact: { backupId: pin.location.backupId, manifestSha256: pin.manifestSha256 }, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS })) return null;
      if (`sha256:${hash(await readFile(join(root, "current", "manifest.json")))}` !== pin.manifestSha256) return null;
      path = join(root, "current", relativeFile(source));
    } else return null;
    const bytes = await readPreviousPiSessionFile(path);
    if (bytes.length !== pin.byteSize || hash(bytes) !== pin.sha256) return null;
    const header = JSON.parse(bytes.subarray(0, bytes.indexOf(10) < 0 ? bytes.length : bytes.indexOf(10)).toString("utf8"));
    if (header.type !== "session" || header.id !== pin.providerSessionId || !await transcriptCopiesAllowed(db, source)) return null;
    return { bytes, source: "verified_harness_save", provenance: { scopeDigest: pin.scopeDigest!,
      filePaths: [join(scopedRunnerdStateRoot(source.execution!), relativeFile(source))],
      manifest: pin.manifest as NonNullable<NonNullable<Awaited<ReturnType<PreviousSessionReader>>>["provenance"]>["manifest"],
      pin: { sha256: pin.sha256, savedAt: pin.savedAt, turns: pin.turns, capturedAt: pin.capturedAt } } };
  } catch { return null; }
  finally { if (scratch) await rm(scratch, { recursive: true, force: true }); }
}
