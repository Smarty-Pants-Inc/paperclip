import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { EnvironmentLease, RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { readNativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./native-runtime/failed-before-provider-turn.js";

/**
 * Whether a program of a repository or of an agent may still run in this sandbox. It could read the login that a clone
 * of this run uses there. That is so once another run held the sandbox, or this run published its workspace in it:
 * provision commands and agents start only after that.
 */
export async function sandboxWasUsed(db: Db, lease: Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId">, runId: string): Promise<boolean> {
  const [used] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .leftJoin(heartbeatRuns, eq(heartbeatRuns.id, environmentLeases.heartbeatRunId))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      sql`${environmentLeases.provider} is not distinct from ${lease.provider ?? null}`,
      sql`(${environmentLeases.heartbeatRunId} is distinct from ${runId} or coalesce(${environmentLeases.metadata} ? 'remoteWorkspaceId', false)
        or ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,providerLeaseId}' = ${environmentLeases.providerLeaseId})`)).limit(1);
  return used !== undefined;
}

/** A run can take over and fail before publishing the folder. Use the location's
 * lease to identify the provider, but the latest holder to read the save. */
export async function currentSandboxHolder(db: Db, companyId: string, location: NonNullable<RemoteWorkspaceAuthority["location"]>) {
  const origin = alias(environmentLeases, "workspace_origin");
  const [row] = await db.select({ lease: environmentLeases }).from(environmentLeases)
    .innerJoin(origin, and(eq(origin.id, location.leaseId), eq(origin.companyId, companyId),
      eq(origin.environmentId, location.environmentId), eq(origin.providerLeaseId, location.providerLeaseId),
      eq(origin.provider, environmentLeases.provider)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.environmentId, location.environmentId),
      eq(environmentLeases.providerLeaseId, location.providerLeaseId)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt)).limit(1);
  return row?.lease;
}

/** A per-turn Runner saves before its run finishes. Compare with actual work,
 * not the end of the run, nor just the session named by the last save. */
export async function sandboxHasUnsavedTurns(db: Db, lease: Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId" | "metadata">) {
  const { companyId, provider, providerLeaseId } = lease;
  if (!provider || !providerLeaseId) return true;
  const { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } = await import("./native-runtime/native-retired-backup-source.js");
  const stamp = readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, providerLeaseId);
  const readable = stamp && await (await import("./native-runtime/native-harness-backup-storage.js"))
    .verifyRecoverableNativeHarnessBackup({ db, companyId, providerLeaseId, stamp }).catch(() => false);
  const [work] = await db.select({ id: heartbeatRunEvents.id }).from(environmentLeases)
    .innerJoin(heartbeatRunEvents, and(eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, environmentLeases.heartbeatRunId)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, provider),
      eq(environmentLeases.providerLeaseId, providerLeaseId),
      inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES, ...PROVIDER_TURN_EVENT_TYPES]),
      readable ? gt(heartbeatRunEvents.createdAt, new Date(stamp.completedAt)) : undefined)).limit(1);
  return Boolean(work);
}

/** Candidates deliberately passed over for a clone. They remain available for
 * session restore until a final workspace save commits on their successor. */
export type ClonePredecessor = { leaseId: string; providerLeaseId: string };

export function clonePredecessors(lease: Pick<EnvironmentLease, "metadata">): ClonePredecessor[] {
  const refs = lease.metadata?.lowTrustClonePredecessors;
  return Array.isArray(refs) ? refs.filter(ref => typeof ref?.leaseId === "string" && typeof ref.providerLeaseId === "string") : [];
}

/** Only the exact idle rows skipped by acquisition, never a later holder of the
 * same allocation. The normal retirement path guards file holds, hand-back and
 * the allocation lock around the provider call. */
export async function retireClonePredecessors(db: Db, lease: EnvironmentLease, workspaceId: string, runId: string) {
  const refs = clonePredecessors(lease);
  if (!refs.length || !lease.provider || !lease.providerLeaseId || !lease.environmentId
    || lease.executionWorkspaceId !== workspaceId || lease.heartbeatRunId !== runId) return;
  const { retireReplacedReusableSandboxLease } = await import("./reusable-sandbox-resume-replacement.js");
  for (const ref of refs) {
    if (ref.providerLeaseId === lease.providerLeaseId) continue;
    const [prior] = await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.id, ref.leaseId), eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, ref.providerLeaseId),
      eq(environmentLeases.environmentId, lease.environmentId), eq(environmentLeases.executionWorkspaceId, workspaceId),
      eq(environmentLeases.leasePolicy, "reuse_by_environment"), inArray(environmentLeases.status, ["released", "retained"]),
    )).for("update");
    if (!prior || prior.issueId !== lease.issueId || prior.metadata?.agentId !== lease.metadata?.agentId) continue;
    await retireReplacedReusableSandboxLease({ db, lease: prior as EnvironmentLease, companyId: lease.companyId,
      heartbeatRunId: runId, replacementLeaseId: lease.id, turnsSaved: true });
  }
}
