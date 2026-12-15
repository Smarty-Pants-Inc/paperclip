import { and, eq, gte, inArray, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { canonicalNativeJson } from "./canonical.js";
import type { NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { lockNativeRunnerCheckpointOwner, type NativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

export type IdleTurnCut = { sessionHash: string; history: string; runner: string; provider: string };
export type IdleTurnLaunchFence = <T>(start: (cut: IdleTurnCut) => Promise<T>) => Promise<T>;
export type SavedPiTurn = { normalizedSessionId: string; providerSessionId: string; prefix: { bytes: number; sha256: string } };

// The same read-only test runs in the proof and in the detached child after the state-holder fence.
// Only fixed names and hex digests enter the script. No journal or transcript contents leave the box.
export function idleTurnCheck(cut: IdleTurnCut, suspendedPrefixBytes?: number): string {
  if (!Object.values(cut).every(value => /^[0-9a-f]{64}$/.test(value)) ||
      (suspendedPrefixBytes !== undefined && (!Number.isSafeInteger(suspendedPrefixBytes) || suspendedPrefixBytes < 1))) {
    throw new Error("runner_idle_cut_invalid");
  }
  const dir = `pi-sessions/${cut.sessionHash}`;
  const check = (file: string, digest: string, prefix?: number) => {
    const hash = prefix === undefined ? 'sha256sum < "$p"' : `head -c ${prefix} < "$p" | sha256sum`;
    return `p="$state_dir/${file}"; test -f "$p" && test ! -L "$p" && sum=$(${hash}) && test "$sum" = "${digest}  -" || exit 74; `;
  };
  return `test -n "$state_dir" && test ! -L "$state_dir" && test ! -L "$state_dir/pi-sessions" && test ! -L "$state_dir/${dir}" || exit 74; ` +
    check("runner-state.json", cut.runner) + check("codex-provider-state.json", cut.provider) + check(`${dir}/session.jsonl`, cut.history, suspendedPrefixBytes);
}

// A tie cannot prove that work preceded the save. Check the source too if a run lost its binding.
export async function hasWorkSinceIdleSave(db: Pick<Db, "select">, companyId: string, stamp: NativeHarnessBackupStamp) {
  const [work] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.nativeSessionId, stamp.normalizedSessionId), eq(heartbeatRunEvents.sourceInstanceId, stamp.runnerInstanceId)),
      inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES), gte(heartbeatRunEvents.createdAt, new Date(stamp.completedAt)))).limit(1);
  return !!work;
}

/** Hold the caller's generation and the publisher's scope lock through dispatch. Never accept the
 * settled-owner exception for a new launch. Lock order matches persistNativeHarnessBackup. */
export async function dispatchVerifiedIdleTurn<T>(input: {
  db: Db; owner: NativeRunnerCheckpointOwner; stamp: NativeHarnessBackupStamp; durable: boolean;
  priorRunId: string; priorLeaseId: string; leaseId: string; environmentId: string; remoteCwd: string;
  recheck: () => Promise<boolean>; signal: AbortSignal;
}, dispatch: () => Promise<T>): Promise<T> {
  const { owner, stamp } = input;
  const changed = () => new Error("runner_harness_state_mismatch: exited_idle_predecessor_changed");
  return input.db.transaction(async tx => {
    const checkOwner = async () => {
      const row = await lockNativeRunnerCheckpointOwner(tx, owner);
      if (row.phase !== "observed" || !owner.leaseOwner || row.leaseOwner !== owner.leaseOwner || row.resultId || !row.leaseExpiresAt ||
          row.leaseExpiresAt <= new Date(row.now)) throw changed();
    };
    await checkOwner();
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${owner.companyId}:${stamp.sessionScopeSha256}`}, 0))`);
    const [publication] = await tx.select({ issueId: nativeHarnessBackups.issueId, runId: nativeHarnessBackups.runId,
      hash: nativeHarnessBackups.manifestSha256 })
      .from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, owner.companyId),
        eq(nativeHarnessBackups.scopeDigest, stamp.sessionScopeSha256), eq(nativeHarnessBackups.status, "current"))).for("share");
    if (publication ? publication.issueId !== owner.issueId || publication.runId !== input.priorRunId ||
        publication.hash !== stamp.manifestSha256 : input.durable) throw changed();
    const leases = await tx.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, owner.companyId), eq(environmentLeases.issueId, owner.issueId),
      eq(environmentLeases.environmentId, input.environmentId), eq(environmentLeases.provider, "boat"),
      eq(environmentLeases.providerLeaseId, stamp.sourceProviderLeaseId), inArray(environmentLeases.id, [input.priorLeaseId, input.leaseId]),
    )).orderBy(environmentLeases.id).for("share");
    const prior = leases.find(row => row.id === input.priorLeaseId), current = leases.find(row => row.id === input.leaseId);
    if (!prior || prior.heartbeatRunId !== input.priorRunId || !prior.releasedAt || !["released", "expired"].includes(prior.status) ||
        prior.cleanupStatus !== "success" || prior.metadata?.pendingCleanupInFlight === true || prior.metadata?.remoteCwd !== input.remoteCwd ||
        canonicalNativeJson(prior.metadata.nativeHarnessBackup) !== canonicalNativeJson(stamp) || !current || current.status !== "active" ||
        current.heartbeatRunId !== owner.runId || current.metadata?.remoteCwd !== input.remoteCwd) throw changed();
    if (!await input.recheck() || await hasWorkSinceIdleSave(tx, owner.companyId, stamp)) throw changed();
    await checkOwner();
    input.signal.throwIfAborted();
    return dispatch();
  });
}
