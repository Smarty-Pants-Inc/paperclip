import { closeSync, constants, fstatSync, lstatSync, openSync, type BigIntStats } from "node:fs";
import { resolve } from "node:path";
import type { DurablePrpCheckpoint, DurablePrpControlPlane, DurableRecoveryIdentity } from "../../vendor/paperclip-runner/index.js";

// The controller first writes an external marker. On a warm return the server
// projects that owner's Postgres checkpoint over the preceding turn's file.
// Remember only the writer's receipt, never a stamp observed on arrival.
type FileMiss = "state_unreadable" | "state_changed" | "no_receipt";
type Projection = {
  file: BigIntStats;
  previousMiss?: FileMiss;
  identity?: DurableRecoveryIdentity;
  evidence?: DurablePrpCheckpoint["recoveryEvidence"];
};
const projections = new WeakMap<DurablePrpControlPlane, Projection>();

export function rememberRunnerMarker(plane: DurablePrpControlPlane, file: BigIntStats): void {
  projections.set(plane, { file });
}

function changed(root: string, plane: DurablePrpControlPlane, expected?: BigIntStats): FileMiss | undefined {
  if (!expected) return "no_receipt";
  const directory = resolve(root, "control-plane");
  const path = resolve(directory, "control-plane-state.json");
  try {
    if (plane.store.path !== path || !lstatSync(root).isDirectory() || !lstatSync(directory).isDirectory()
      || !lstatSync(path).isFile()) return "state_unreadable";
    const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const file = fstatSync(fd, { bigint: true });
      if (!file.isFile() || !(file.mode & 0o400n)) return "state_unreadable";
      if (file.nlink !== 1n || file.dev !== expected.dev || file.ino !== expected.ino || file.size !== expected.size
        || file.ctimeNs !== expected.ctimeNs || file.mtimeNs !== expected.mtimeNs) return "state_changed";
    } finally { closeSync(fd); }
  } catch { return "state_unreadable"; }
}

// Check the previous inode *before* the normal restore replaces it. A fresh
// projection must not hide somebody else's write from this migration.
export function projectLiveRunnerCheckpoint(plane: DurablePrpControlPlane, checkpoint: DurablePrpCheckpoint, root: string): void {
  const previousMiss = changed(root, plane, projections.get(plane)?.file);
  projections.delete(plane);
  checkpoint.restoreSessionDirectory(root, (file, identity) => {
    if (!checkpoint.predecessor && identity.runId === checkpoint.runId) {
      projections.set(plane, { file, identity, previousMiss, evidence: checkpoint.recoveryEvidence });
    }
  });
}

export function liveRunnerProjectionMiss(plane: DurablePrpControlPlane, root: string, maxBytes: number) {
  const receipt = projections.get(plane);
  const miss = changed(root, plane, receipt?.file) ?? receipt?.previousMiss;
  if (miss) return miss;
  const current = plane.store.state;
  if (!receipt?.identity || !receipt.evidence || receipt.file.size > BigInt(maxBytes)
    || current.warmTransition || current.stagedRunAttachment
    || current.connectionCount !== receipt.evidence.authenticatedConnectionCount
    || current.ackedSourceSeq !== receipt.evidence.highestRecordedSourceSeq
    || !Object.entries(current.identity).every(([key, value]) => receipt.identity![key as keyof DurableRecoveryIdentity] === value)) {
    return "projection_mismatch";
  }
}
