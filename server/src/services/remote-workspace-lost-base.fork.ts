// Fork: a save that keeps only what has changed can't be opened without its base. When the store has lost that, the workspace's sandbox, if there
// still is one, has the only whole copy of the files. This file puts the loss on record, and says of a sandbox whether it is such a one.
import { sql } from "drizzle-orm";
import { activityLog, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import { recordMissingSave } from "./remote-workspace-missing-save.fork.js";
import type { WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

/** The workspace's own record of a base that isn't in the store, with the key by which the store's keeper finds it. */
export async function recordLostBase(db: Db, input: { companyId: string; workspaceId: string; runId: string; epoch: number; base: Pick<WorkspaceSnapshotRef, "id" | "objectKey"> }) {
  await recordMissingSave(db, { companyId: input.companyId, workspaceId: input.workspaceId, runId: input.runId, epoch: input.epoch,
    snapshotId: input.base.id, objectKey: input.base.objectKey, setAside: false });
}

/** Whether this sandbox has a task's folder whose last save is a delta, and the store has lost that or its base. Then nothing else has the folder whole. */
export async function hasFolderWithoutItsBase(db: Pick<Db, "execute">,
  lease: Pick<typeof environmentLeases.$inferSelect, "companyId" | "provider" | "providerLeaseId">): Promise<boolean> {
  if (!lease.providerLeaseId) return false;
  // Each step goes by an index: the few leases of the sandbox, their folders, the one save of each, and only then what the log says of the folder.
  return (await db.execute(sql`
    with held as materialized (select distinct execution_workspace_id as id from ${environmentLeases}
      where company_id = ${lease.companyId} and provider_lease_id = ${lease.providerLeaseId} and provider is not distinct from ${lease.provider}),
    current as materialized (select w.id, s.id as delta, s.base_snapshot_id as base from held join ${executionWorkspaces} w on w.id = held.id and w.company_id = ${lease.companyId}
      join ${executionWorkspaceSnapshots} s on s.id = (w.metadata->'remoteWorkspace'->>'snapshotId')::uuid and s.company_id = w.company_id
      where s.base_snapshot_id is not null and w.metadata->'remoteWorkspace'->'location'->>'providerLeaseId' = ${lease.providerLeaseId})
    select 1 from current join ${activityLog} missing on missing.company_id = ${lease.companyId} and missing.entity_type = 'execution_workspace' and missing.entity_id = current.id::text
      and missing.action = 'workspace.snapshot_missing' and missing.details->>'snapshotId' in (current.base::text, current.delta::text) limit 1`)).length > 0;
}
