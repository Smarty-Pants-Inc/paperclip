import { createHash } from "node:crypto";
import { readFileSync, lstatSync } from "node:fs";
import { join } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { nativeSha256 } from "./canonical.js";
import { execFileBuffered } from "./off-loop-file-work.js";
import { NATIVE_PI_SETTLED_INSPECT_SCRIPT, type NativePiSettledExpected } from "./native-pi-settled.js";
import { inspectNativePiGone, inspectNativePiOwnDiskAdmission, nativePiHasStockSuspension, type NativePiGoneSource, type NativePiOwnDiskAdmission,
  type NativePiOwnDiskExpected } from "./native-pi-own-disk.js";
import type { NativeHarnessBackupManifest } from "./native-session-executor.js";
import type { RemoteSettledOwnDiskAuthority } from "./remote-warm-session-recovery.js";

export const NATIVE_PI_NEWEST_COPY_UNREACHABLE = "native_pi_newest_copy_unreachable" as const;
export const NATIVE_PI_CONVERSATION_KEPT = "your conversation is kept whole; it can't continue on a new machine until its newest copy is reachable";
/** A permanent custody refusal, not a retry, old-copy permission, or authorization to open a fresh conversation. */
export class NativePiRecoveryRefused extends Error {
  readonly code = NATIVE_PI_NEWEST_COPY_UNREACHABLE;
  constructor(readonly reason: string, readonly diskTailBytes?: number, options?: ErrorOptions) {
    super(`${NATIVE_PI_NEWEST_COPY_UNREACHABLE}: ${NATIVE_PI_CONVERSATION_KEPT} (${reason})`, options);
    this.name = "NativePiRecoveryRefused";
  }
}
export type NativePiSavedCursor = { runId: string; turnId: string };
export type NativePiVerifiedSavedCopy = { root: string; manifest: NativeHarnessBackupManifest; bytes: number };
export interface NativePiSavedCopyAdmission {
  authority: RemoteSettledOwnDiskAuthority;
  expected: NativePiOwnDiskExpected;
  runnerDirectory: string;
  source: NativePiGoneSource;
  backup: NativePiVerifiedSavedCopy;
  verifyPredecessor: () => Promise<void>;
  revalidateSavedCopy: () => Promise<void>;
}
export type NativePiRecoveryAdmission = { kind: "own_disk"; admission: NativePiOwnDiskAdmission }
  | { kind: "saved_copy"; admission: NativePiSavedCopyAdmission } | { kind: "stock_suspended" };

/** A manifest cursor is recorded only from a receipt INSIDE the hashed tree. It is not an admission by itself.
 * Legacy backups without the field remain readable on their stock road, but are never a latest-turn proof. */
export function readNativePiSavedCursor(backupRoot: string, normalizedSessionId: string): NativePiSavedCursor | undefined {
  const file = join(backupRoot, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"), "settled.json");
  try {
    const stat = lstatSync(file);
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size > 8192 || stat.nlink !== 1 || (stat.mode & 0o077)) return;
    const value = JSON.parse(readFileSync(file, "utf8"));
    if (value.schema === "paperclip.pi-settled.v1" && typeof value.runId === "string" && value.runId
      && typeof value.turnId === "string" && value.turnId) return { runId: value.runId, turnId: value.turnId };
  } catch { /* No receipt means no positive last-accepted-turn witness. */ }
}

/** Opaque run/turn IDs cannot be sorted. Equality is the currently supported, independently provable subset of >=.
 * A causally newer copy needs an ancestry proof, never timestamps, file size, UUID order, or manifest generation. */
export async function nativePiSavedCopyMatchesAccepted(backup: NativePiVerifiedSavedCopy, expected: NativePiSettledExpected): Promise<boolean> {
  if (backup.manifest.settledTurn?.runId !== expected.runId || backup.manifest.settledTurn?.turnId !== expected.turnId) return false;
  try {
    const bytes = await execFileBuffered(process.execPath, ["-e", NATIVE_PI_SETTLED_INSPECT_SCRIPT], {
      input: Buffer.from(JSON.stringify({ runnerDirectory: join(backup.root, "runner"), expected })),
      timeout: 60_000, maxBuffer: 32768,
    });
    const result = JSON.parse(bytes.toString("utf8"));
    return result.state === "verified" && result.proof?.receipt?.runId === expected.runId
      && result.proof?.receipt?.turnId === expected.turnId;
  } catch { return false; }
}

/** Read-only three-way chooser. A failed death probe never reaches the saved-copy road. No caller flag admits it. */
export async function inspectNativePiRecoveryAdmission(input: {
  runner: CommandManagedRuntimeRunner; runnerDirectory: string; allocationRestartKey: string;
  inspectAuthority: () => Promise<RemoteSettledOwnDiskAuthority>;
  readControlState: () => Record<string, unknown>;
  findSavedCopy: (authority: RemoteSettledOwnDiskAuthority, expected: NativePiSettledExpected) => Promise<NativePiVerifiedSavedCopy | null>;
}): Promise<NativePiRecoveryAdmission> {
  let authority: RemoteSettledOwnDiskAuthority | undefined;
  const inspectAuthority = async () => authority = await input.inspectAuthority();
  try {
    return { kind: "own_disk", admission: await inspectNativePiOwnDiskAdmission({ ...input, inspectAuthority }) };
  } catch (error) {
    // A DB/control/owner refusal is not replaceable by a filesystem copy. Re-establish that authority independently.
    if (!authority) throw error;
    const initial = authority;
    const field = (key: string) => {
      const value = initial.identity[key];
      if (typeof value !== "string" || !value) throw new NativePiRecoveryRefused("identity_incomplete");
      return value;
    };
    const expected: NativePiOwnDiskExpected = { allocationRestartKey: input.allocationRestartKey,
      identity: { runnerInstanceId: field("runnerInstanceId"), environmentLeaseId: field("environmentLeaseId"),
        runId: field("runId"), normalizedSessionId: field("normalizedSessionId"), turnId: field("turnId"), itemId: field("itemId") },
      settled: { piSessionId: initial.checkpoint.providerSessionId!, runnerInstanceId: field("runnerInstanceId"),
        runId: field("runId"), turnId: initial.acceptedTurnId, normalizedSessionId: field("normalizedSessionId"), remoteCwd: initial.remote.remoteCwd } };
    const remote = { runner: input.runner, runnerDirectory: input.runnerDirectory, expected };
    if (await nativePiHasStockSuspension(remote)) return { kind: "stock_suspended" };
    const source = await inspectNativePiGone(remote); // throws on live, timed-out, reused-PID or unknown process evidence
    const backup = await input.findSavedCopy(initial, expected.settled);
    if (!backup) throw new NativePiRecoveryRefused("no_copy_at_latest_accepted_turn", source.diskTailBytes, { cause: error });
    const controllerSha256 = nativeSha256(input.readControlState());
    const revalidateSavedCopy = async () => {
      const current = await input.findSavedCopy(initial, expected.settled);
      if (!current || current.root !== backup.root || nativeSha256(current.manifest) !== nativeSha256(backup.manifest)) {
        throw new NativePiRecoveryRefused("saved_copy_changed", source.diskTailBytes);
      }
    };
    const verifyPredecessor = async () => {
      const latest = await input.inspectAuthority();
      if (nativeSha256({ identity: latest.identity, checkpoint: latest.checkpoint, previous: latest.previousExecution,
        result: latest.acceptedResultId, turn: latest.acceptedTurnId, remote: latest.remote }) !== nativeSha256({ identity: initial.identity,
        checkpoint: initial.checkpoint, previous: initial.previousExecution, result: initial.acceptedResultId,
        turn: initial.acceptedTurnId, remote: initial.remote }) || nativeSha256(input.readControlState()) !== controllerSha256
        || nativeSha256(await inspectNativePiGone(remote)) !== nativeSha256(source)) throw new NativePiRecoveryRefused("evidence_changed", source.diskTailBytes);
      await revalidateSavedCopy();
    };
    await verifyPredecessor();
    return { kind: "saved_copy", admission: { authority: initial, expected, source, backup,
      runnerDirectory: input.runnerDirectory, verifyPredecessor, revalidateSavedCopy } };
  }
}
