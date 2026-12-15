import { and, eq } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import {
  REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA,
  abandonUnverifiedRemoteWorkspaceEpoch,
} from "../remote-workspace-epoch-abandonment.js";
import { proveMidTurnBoxLoss } from "./native-midturn-loss.js";

export const MIDTURN_LOST_WORKSPACE_EPOCH_ABANDONED_ACTION = "workspace.midturn_lost_epoch_abandoned";

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

export type AbandonMidTurnWorkspaceResult =
  | { abandoned: true; alreadyAbandoned: false; epoch: number; abandonedEpoch: number; snapshotId: string | null }
  | { abandoned: false; alreadyAbandoned: true; epoch: number; snapshotId: string | null }
  | { abandoned: false; alreadyAbandoned: false; reason: string };

/**
 * Mid-turn sandbox loss recovery §2 (Gate 3):
 * Abandons a dirty remote workspace epoch owned by a mid-turn lost run B whose remote sandbox has a
 * provider-confirmed `destroyed` termination receipt. Uses the exact lock order (task -> run ->
 * workspace) from `native-superseded-workspace-export.ts`, without its unrelated superseded-result
 * predicate. Replay-safe: if B's epoch was already abandoned, returns `alreadyAbandoned: true`
 * without incrementing the epoch a second time.
 */
export async function abandonMidTurnLostWorkspaceEpoch(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    workspaceId: string;
    lostRunId: string;
  },
): Promise<AbandonMidTurnWorkspaceResult> {
  const publications: ActivityPublication[] = [];
  const result = await db.transaction(async tx => {
    const [task] = await tx
      .select({ id: issues.id })
      .from(issues)
      .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId)))
      .for("update")
      .limit(1);
    if (!task) return { abandoned: false as const, alreadyAbandoned: false as const, reason: "issue_not_found" };

    const [run] = await tx
      .select()
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.lostRunId), eq(heartbeatRuns.companyId, input.companyId)))
      .for("update")
      .limit(1);
    if (!run) return { abandoned: false as const, alreadyAbandoned: false as const, reason: "run_not_found" };
    if (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt.getTime() > Date.now()) {
      return { abandoned: false as const, alreadyAbandoned: false as const, reason: "controller_lease_active" };
    }

    const proof = await proveMidTurnBoxLoss(tx as unknown as Db, {
      companyId: input.companyId,
      issueId: input.issueId,
      runId: input.lostRunId,
    });
    if (!proof.proven) {
      return { abandoned: false as const, alreadyAbandoned: false as const, reason: proof.reason };
    }

    // Every allocation held by B must carry a confirmed remote termination receipt.
    const leases = await tx
      .select()
      .from(environmentLeases)
      .where(
        and(
          eq(environmentLeases.companyId, input.companyId),
          eq(environmentLeases.heartbeatRunId, input.lostRunId),
        ),
      );
    if (
      !leases.some(l => l.id === proof.allocation.leaseId && hasRemoteTerminationReceipt(l)) ||
      leases.some(l => !hasRemoteTerminationReceipt(l))
    ) {
      return { abandoned: false as const, alreadyAbandoned: false as const, reason: "unterminated_run_lease" };
    }

    const [workspace] = await tx
      .select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata })
      .from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.id, input.workspaceId), eq(executionWorkspaces.companyId, input.companyId)))
      .for("update")
      .limit(1);
    if (!workspace) {
      return { abandoned: false as const, alreadyAbandoned: false as const, reason: "workspace_not_found" };
    }

    const authority = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!authority) {
      return { abandoned: false as const, alreadyAbandoned: false as const, reason: "workspace_authority_missing" };
    }

    // Replay safety (§2): recognize an already-abandoned transition for B without incrementing twice.
    const abandonedEpochs = Array.isArray(workspace.metadata?.remoteWorkspaceAbandonedEpochs)
      ? (workspace.metadata.remoteWorkspaceAbandonedEpochs as unknown[])
      : [];
    const alreadyRecorded = abandonedEpochs.some(entry => {
      const item = record(entry);
      const loc = record(item.location);
      return (
        item.schema === REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA &&
        item.runId === input.lostRunId &&
        loc.leaseId === proof.allocation.leaseId &&
        loc.providerLeaseId === proof.allocation.providerLeaseId
      );
    });
    if (alreadyRecorded && authority.writerRunId !== input.lostRunId) {
      return {
        abandoned: false as const,
        alreadyAbandoned: true as const,
        epoch: authority.epoch,
        snapshotId: authority.snapshotId,
      };
    }

    if (
      !authority.dirty ||
      !authority.location ||
      authority.writerRunId !== input.lostRunId ||
      authority.location.leaseId !== proof.allocation.leaseId ||
      authority.location.providerLeaseId !== proof.allocation.providerLeaseId
    ) {
      return { abandoned: false as const, alreadyAbandoned: false as const, reason: "workspace_not_held_by_lost_run" };
    }

    const abandonedEpoch = authority.epoch;
    const abandoned = await abandonUnverifiedRemoteWorkspaceEpoch(tx, {
      companyId: input.companyId,
      workspaceId: input.workspaceId,
      runId: input.lostRunId,
      epoch: authority.epoch,
      snapshotId: authority.snapshotId,
      location: authority.location,
    });

    await logActivity(
      tx as unknown as Db,
      {
        companyId: input.companyId,
        actorType: "system",
        actorId: "native-midturn-workspace",
        action: MIDTURN_LOST_WORKSPACE_EPOCH_ABANDONED_ACTION,
        entityType: "issue",
        entityId: input.issueId,
        agentId: run.agentId,
        runId: input.lostRunId,
        details: {
          workspaceId: input.workspaceId,
          abandonedEpoch,
          epoch: abandoned.authority.epoch,
          snapshotId: abandoned.authority.snapshotId,
          providerLeaseId: proof.allocation.providerLeaseId,
        },
      },
      publications,
    );

    return {
      abandoned: true as const,
      alreadyAbandoned: false as const,
      epoch: abandoned.authority.epoch,
      abandonedEpoch,
      snapshotId: abandoned.authority.snapshotId,
    };
  });

  for (const pub of publications) publishActivity(pub);
  return result;
}
