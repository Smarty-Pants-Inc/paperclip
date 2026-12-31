// Fork: a save that keeps only what has changed can't be opened without its base. When the store has lost that,
// this puts the loss on record.
import type { Db } from "@paperclipai/db";
import { recordMissingSave } from "./remote-workspace-missing-save.fork.js";
import type { WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

/** The workspace's own record of a base that isn't in the store, with the key by which the store's keeper finds it. */
export async function recordLostBase(db: Db, input: { companyId: string; workspaceId: string; runId: string; epoch: number; base: Pick<WorkspaceSnapshotRef, "id" | "objectKey"> }) {
  await recordMissingSave(db, { companyId: input.companyId, workspaceId: input.workspaceId, runId: input.runId, epoch: input.epoch,
    snapshotId: input.base.id, objectKey: input.base.objectKey, setAside: false });
}
