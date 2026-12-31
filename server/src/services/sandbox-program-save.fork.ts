import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, workspaceOperations as ops, type Db } from "@paperclipai/db";
import type { RemoteWorkspaceRunReference } from "@paperclipai/shared";

/** The run's immutable final/repair receipt still proves the base, not the
 * new bytes. Bridge it to the committed head only through successful idle
 * captures on that very lease. At most three programs can finish between
 * writers. Never treat a prefix, a guest file, or the live hold as proof. */
export async function verifiedProgramSuccessor(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; runId: string; reference: RemoteWorkspaceRunReference; head: string;
}) {
  const { companyId, issueId, runId, reference } = input;
  if (!reference.snapshotId || reference.state !== "saved") return false;
  let id = input.head;
  for (let depth = 0; depth < 3; depth++) {
    const [link] = await db.select({ parent: snapshots.parentSnapshotId }).from(snapshots)
      .innerJoin(ops, and(eq(ops.id, snapshots.sourceOperationId), eq(ops.companyId, companyId),
        eq(ops.executionWorkspaceId, reference.workspaceId), eq(ops.heartbeatRunId, runId), eq(ops.issueId, issueId)))
      .where(and(eq(snapshots.companyId, companyId), eq(snapshots.executionWorkspaceId, reference.workspaceId),
        eq(snapshots.sourceRunId, runId), eq(snapshots.id, id), eq(snapshots.status, depth ? "superseded" : "committed"),
        eq(snapshots.epoch, reference.epoch), eq(ops.phase, "remote_workspace_snapshot"), eq(ops.status, "succeeded"),
        sql`${snapshots.key} is not null and ${snapshots.manifestDigest} is not null and ${snapshots.byteSize} > 0
          and ${snapshots.objectKey} is not null and ${ops.metadata}->>'boundary' ~ '^program:[a-f0-9-]{36}$'
          and ${ops.metadata}->>'epoch' = ${String(reference.epoch)} and ${ops.metadata}->>'snapshotId' = ${id}
          and ${ops.metadata}->>'sha256' = ${snapshots.sha256}
          and ${ops.metadata}->>'parentSnapshotId' = ${snapshots.parentSnapshotId}::text
          and ${ops.metadata}#>>'{exportCleanup,leaseId}' = ${reference.leaseId}
          and ${ops.metadata}#>>'{exportCleanup,providerLeaseId}' = ${reference.providerLeaseId}
          and ${ops.metadata}#>>'{exportCleanup,remoteCwd}' = ${reference.remoteCwd}`));
    if (!link?.parent) return false;
    if (link.parent === reference.snapshotId) return true;
    id = link.parent;
  }
  return false;
}
