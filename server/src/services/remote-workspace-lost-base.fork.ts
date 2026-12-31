// Fork: a save that keeps only what has changed can't be opened without its base. When the store has lost that,
// this puts the loss on record.
import type { Db } from "@paperclipai/db";
import { persistActivity } from "./activity-log.js";
import type { WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

const RECORDED = "workspace.snapshot_missing";

/** The workspace's own record of a base that isn't in the store, with the key by which the store's keeper finds it. */
export async function recordLostBase(db: Db, input: { companyId: string; workspaceId: string; runId: string; epoch: number; base: Pick<WorkspaceSnapshotRef, "id" | "objectKey"> }) {
  await persistActivity(db, { companyId: input.companyId, actorType: "system", actorId: "remote-workspaces", action: RECORDED,
    entityType: "execution_workspace", entityId: input.workspaceId, runId: input.runId,
    details: { snapshotId: input.base.id, epoch: input.epoch, objectKey: input.base.objectKey, setAside: false } });
}
