import { afterTransactionCommit, environmentLeases, type Db } from "@paperclipai/db";
import { and, eq, getTableColumns, inArray, sql, type SQL } from "drizzle-orm";
import { conflict } from "../errors.js";
import { persistActivity, publishActivity } from "./activity-log.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { readNativeHarnessBackupStamp, type NativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import type { ReplacementNoTurn } from "./native-runtime/operator-replacement-proof.js";
import type { ProviderPackBinding, ProviderPackRelease } from "./native-runtime/remote-provider-pack-authority.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { lockRunControllerReadiness } from "./run-start-handover.js";
import { processMayOwnRuns, readServerProcessRole } from "./server-process-role.js";

// Read once. In particular a restart with the setting removed cannot revoke an
// owner's obligation to settle an existing claim or publish a committed move.
const leaseId = process.env.PAPERCLIP_OPERATOR_REPLACEMENT_LEASE_ID;
const configDigest = process.env.PAPERCLIP_OPERATOR_REPLACEMENT_CONFIG_DIGEST;
const packDigest = process.env.PAPERCLIP_OPERATOR_REPLACEMENT_PACK_DIGEST;
export const operatorReplacementSetting = leaseId && /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(leaseId)
  && configDigest && /^[a-f0-9]{64}$/.test(configDigest) && packDigest && /^sha256:[a-f0-9]{64}$/.test(packDigest)
  ? Object.freeze({ leaseId, configDigest, packDigest }) : null;

export type ReplacementBoots = { apiBootId: string; controllerBootId: string };
export type OperatorReplacement = ReplacementBoots & {
  schema: "paperclip.operator-replacement.v1";
  phase: "requested" | "claimed" | "committed" | "blocked";
  requestId: string;
  actorId: string;
  companyId: string;
  issueId: string;
  agentId: string;
  generation: string;
  initialVersion: string;
  sourceVersion: string;
  sourceRunId: string;
  sourceLeaseId: string;
  sourceProviderLeaseId: string;
  sourceCheckpointDigest: string;
  environmentId: string;
  workspaceId: string;
  snapshotId: string;
  sessionId: string;
  providerSessionId: string;
  runnerInstanceId: string;
  remoteCwd: string;
  configDigest: string;
  packDigest: string;
  backup: NativeHarnessBackupStamp;
  epoch: number;
  sourceAck?: number;
  runId?: string;
  wakeId?: string;
  commentId?: string;
  creationOperationId?: string;
  targetLeaseId?: string;
  targetProviderLeaseId?: string;
  targetBase?: string;
  workspacePublished?: boolean;
  binding?: ProviderPackBinding;
  previous?: ProviderPackRelease;
  target?: ProviderPackRelease;
  publicationPending?: boolean;
  targetCheckpoint?: { runId: string; ack: number; identityDigest: string; driverSessionId: string; checkpointDigest: string };
  recoveryRunId?: string;
  reason?: string;
  /** The check that refused an unpublished move: an error code, or "unclassified". */
  failedCheck?: string;
  noTurn?: ReplacementNoTurn;
};

export function readOperatorReplacement(value: unknown): OperatorReplacement | null {
  if (value == null) return null;
  const move = value as OperatorReplacement;
  if (move.schema !== "paperclip.operator-replacement.v1" || !["requested", "claimed", "committed", "blocked"].includes(move.phase)
    || ![move.requestId, move.actorId, move.companyId, move.issueId, move.agentId, move.sourceLeaseId, move.sourceProviderLeaseId,
      move.sourceRunId, move.sourceVersion, move.sourceCheckpointDigest, move.generation, move.sessionId, move.providerSessionId,
      move.workspaceId, move.snapshotId, move.environmentId, move.runnerInstanceId, move.remoteCwd, move.controllerBootId,
      move.apiBootId, move.packDigest, move.configDigest].every(field => typeof field === "string" && field.length > 0)
    || !Number.isSafeInteger(move.epoch) || !readNativeHarnessBackupStamp(move.backup, move.sourceProviderLeaseId)
    || ((move.phase === "claimed" || move.phase === "committed" || move.recoveryRunId)
      && (!move.runId || !move.wakeId || !move.commentId))
    || (move.recoveryRunId && (move.phase !== "blocked" || move.recoveryRunId !== move.runId))
    || (move.phase === "committed" && (!move.workspacePublished || !move.binding || !move.previous || !move.target
      || !move.targetCheckpoint || move.targetCheckpoint.runId !== move.runId || typeof move.publicationPending !== "boolean"))) {
    throw conflict("operator_replacement_invalid_receipt");
  }
  return move;
}

export function publicReplacementReceipt(move: OperatorReplacement) {
  const { requestId, issueId, sourceLeaseId, phase, runId, targetLeaseId, reason, failedCheck } = move;
  return { requestId, issueId, sourceLeaseId, phase, runId, targetLeaseId, reason, ...(failedCheck ? { failedCheck } : {}),
    recoveryPending: Boolean(move.recoveryRunId), publicationPending: Boolean(move.publicationPending) };
}

export const openReplacement = sql`${environmentLeases.operatorReplacement}->>'phase' in ('requested','claimed')`;
export const unresolvedReplacement = sql`${environmentLeases.operatorReplacement}->>'recoveryRunId' is not null`;
export async function findClaimedReplacement(db: Pick<Db, "select">, companyId: string, runId: string) {
  const [row] = await db.select({ receipt: environmentLeases.operatorReplacement }).from(environmentLeases)
    .where(and(openReplacement, eq(environmentLeases.companyId, companyId),
      sql`${environmentLeases.operatorReplacement}->>'runId' = ${runId}`));
  const move = readOperatorReplacement(row?.receipt);
  return move?.phase === "claimed" && move.companyId === companyId && move.runId === runId ? move : null;
}

export const replacementVersion = sql<string>`extract(epoch from ${environmentLeases.updatedAt})::text`;
export const replacementLeaseFields = { ...getTableColumns(environmentLeases), replacementVersion };
export type ReplacementLease = typeof environmentLeases.$inferSelect & { replacementVersion: string };

/** Lock after the parent(s), and in lease ID order when there is a target.
 * A JS Date alone cannot compare PostgreSQL's microseconds. */
export async function lockReplacementLease(tx: Db, companyId: string, id: string) {
  const [lease] = await tx.select(replacementLeaseFields).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, id))).for("update");
  if (!lease) throw conflict("operator_replacement_source_missing");
  return lease;
}

/** Last locks for publication/launch/cutover. Both sides must still be this
 * one run's physical pair; a newer keep is never ours to clear. */
export async function lockClaimedAllocations(tx: Db, expected: OperatorReplacement) {
  const targetId = expected.targetLeaseId;
  if (!targetId || !expected.runId) throw conflict("operator_replacement_target_missing");
  const leases = await tx.select(replacementLeaseFields).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, expected.companyId), inArray(environmentLeases.id, [expected.sourceLeaseId, targetId])))
    .orderBy(environmentLeases.id).for("update");
  const source = leases.find(l => l.id === expected.sourceLeaseId);
  const target = leases.find(l => l.id === targetId);
  const move = readOperatorReplacement(source?.operatorReplacement);
  const keep = source?.metadata?.reusableSandboxKeptAfterReplacement as Record<string, unknown> | undefined;
  if (!source || !target || target === source || !move || move.phase !== "claimed"
    || move.requestId !== expected.requestId || move.runId !== expected.runId || move.epoch !== expected.epoch
    || move.sourceVersion !== source.replacementVersion || move.targetLeaseId !== targetId
    || !move.targetProviderLeaseId || move.targetProviderLeaseId === move.sourceProviderLeaseId
    || move.sourceProviderLeaseId !== source.providerLeaseId || move.targetProviderLeaseId !== target.providerLeaseId
    || source.heartbeatRunId !== move.sourceRunId || target.heartbeatRunId !== move.runId
    || source.status !== "released" || target.status !== "active" || source.provider !== target.provider
    || leases.some(l => l.executionWorkspaceId !== move.workspaceId || l.environmentId !== move.environmentId || l.issueId !== move.issueId)
    || keep?.runId !== move.runId || keep.replacementLeaseId !== targetId || !await replacementBoots(tx, move)) {
    throw conflict("operator_replacement_allocation_changed");
  }
  return { source, target, move };
}

export function replacementInput(move: OperatorReplacement) {
  return { requestId: move.requestId, issueId: move.issueId, expectedGeneration: move.generation, expectedPackDigest: move.packDigest };
}

/** Callers already hold the parent, owner and allocation fences for their
 * stage. Always pass the row returned by the preceding write, including keep
 * or retirement, not the in-memory pre-acquisition projection. */
export async function writeOperatorReplacement(tx: Db, lease: ReplacementLease, next: OperatorReplacement, guard?: SQL) {
  const prev = readOperatorReplacement(lease.operatorReplacement);
  const accepted = !prev && next.phase === "requested";
  const valid = accepted || (prev && prev.requestId === next.requestId && prev.generation === next.generation
    && prev.actorId === next.actorId && prev.sourceRunId === next.sourceRunId
    && (!prev.runId || prev.runId === next.runId)
    && (!prev.targetLeaseId || prev.targetLeaseId === next.targetLeaseId)
    && ((prev.phase === "requested" && (next.phase === "claimed" || next.phase === "blocked"))
      || (prev.phase === "claimed" && next.phase !== "requested")
      || (prev.phase === "blocked" && prev.recoveryRunId && next.phase === "blocked" && !next.recoveryRunId && next.noTurn)
      || (prev.phase === "committed" && prev.publicationPending && next.phase === "committed" && next.publicationPending === false)));
  if (!valid || next.companyId !== lease.companyId || next.sourceLeaseId !== lease.id
    || next.issueId !== lease.issueId || next.sourceProviderLeaseId !== lease.providerLeaseId) {
    throw conflict("operator_replacement_transition_conflict");
  }
  readOperatorReplacement(next);
  const now = sql`greatest(statement_timestamp(), ${environmentLeases.updatedAt} + interval '1 microsecond')`;
  const [updated] = await tx.update(environmentLeases).set({
    operatorReplacement: sql`jsonb_set(${JSON.stringify(next)}::jsonb, '{sourceVersion}', to_jsonb(extract(epoch from ${now})::text))`,
    updatedAt: now,
  }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
    sql`${replacementVersion} = ${lease.replacementVersion}`,
    sql`${environmentLeases.operatorReplacement} is not distinct from ${prev ? JSON.stringify(prev) : null}::jsonb`, guard))
    .returning(replacementLeaseFields);
  if (!updated) throw conflict("operator_replacement_generation_changed");
  const person = accepted || next.reason === "cancelled";
  const { publication } = await persistActivity(tx, {
    actorId: person ? next.actorId : "system", actorType: person ? "user" : "system", companyId: lease.companyId,
    entityType: "environment_lease", entityId: lease.id, action: `environment_lease.replacement_${next.phase}`,
    details: { ...publicReplacementReceipt(next), inputHash: nativeSha256(replacementInput(next)) },
  }, accepted ? { id: next.requestId } : undefined);
  afterTransactionCommit(() => publishActivity(publication));
  if (accepted) await notifyEnvironmentCleanup(tx, { companyId: lease.companyId, leaseId: lease.id });
  return updated;
}

/** Lock the actual registrations, not a process-local readiness cache.
 * Instance leases are renewed only while a boot holds work, so an idle boot's
 * lapsed row says nothing. A boot that starts runs keeps its dispatch lease:
 * with cross-process work exactly one such ready controller must exist, and no
 * other boot may hold a live lease. Without cross-process work this process is
 * by configuration the sole run owner, and no other boot may be live or ready. */
export async function replacementBoots(tx: Db, expected?: ReplacementBoots): Promise<ReplacementBoots | null> {
  const boot = currentControllerBootId();
  if (expected && (boot !== expected.controllerBootId || !processMayOwnRuns())) return null;
  const rows = await tx.execute(sql`with boots as materialized (
    select boot_id, lease_expires_at, dispatching_at, dispatch_lease_expires_at from controller_instances
    where stopped_at is null and fenced_at is null and fenced_by_epoch is null order by boot_id for key share
  ) select boot_id, coalesce(lease_expires_at > clock_timestamp(), false) as live,
    coalesce(dispatching_at is not null and dispatch_lease_expires_at > clock_timestamp(), false) as ready from boots`);
  const others = (id: string) => rows.filter(r => r.boot_id !== id);
  if (!crossProcessWorkEnabled()) {
    if (!processMayOwnRuns() || (expected && expected.apiBootId !== boot)
      || others(boot).some(r => r.live || r.ready)) return null;
    return { apiBootId: boot, controllerBootId: boot };
  }
  const ready = rows.filter(r => r.ready);
  const controller = ready.length === 1 && typeof ready[0]!.boot_id === "string" ? ready[0]!.boot_id : null;
  if (!controller || (expected && expected.controllerBootId !== controller)) return null;
  const role = readServerProcessRole();
  const apiBootId = expected?.apiBootId ?? boot;
  // An api process never owns runs; any other accepting process must be the controller itself.
  if (!expected && (role === "api" ? controller === boot : controller !== boot)) return null;
  if (rows.some(r => r.live && r.boot_id !== controller && r.boot_id !== apiBootId)) return null;
  if (expected && !await lockRunControllerReadiness(tx)) return null;
  return { apiBootId, controllerBootId: controller };
}
