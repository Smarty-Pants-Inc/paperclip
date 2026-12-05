import { and, eq, sql } from "drizzle-orm";
import { agentTaskSessions, agents, environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { isRecoveryRun } from "../continuation-cause.js";
import { legacyShutdownWorkspaceResourceProtected } from "../legacy-shutdown-workspace-settlement.js";
import { abandonedWorkspaceFilesParked } from "../remote-workspace-abandoned-files-hold.js";
import { reusableSandboxKeptAfterReplacement } from "../reusable-sandbox-kept-marker.js";
import { resolveSessionContinuity } from "./continued-session.js";
import { nativeWorkspaceExportPendingForResource } from "./native-workspace-finalization-state.js";

/**
 * Keeping a cut continuous Pi task on its own sandbox and conversation.
 *
 * A continuous Pi conversation lives on the sandbox its runs used. When the
 * fresh-continuation fallback moves the task to a new isolated workspace, the
 * next run is given a new sandbox, and nothing saved follows it there, so the
 * conversation starts again. This module answers one question for the
 * fallback: may the continuation take the cut run's own sandbox again?
 *
 * It answers `ready` only when every check below reads true at the decision,
 * under the task row lock, and `settling` when the only thing missing is the
 * cut run's own release or the export of its files, which their owners finish.
 * Any other answer leaves the fallback's choice as it was. Nothing here waits,
 * retries, or writes.
 */

export type RetainedSandboxContinuation = { state: "ready" | "settling"; leaseId: string; providerLeaseId: string; sessionId: string };

type Coordinator = Pick<typeof nativeRunFinalizations.$inferSelect, "resultId" | "recoveryState" | "leaseOwner" | "phase">;
type SandboxLease = Pick<typeof environmentLeases.$inferSelect, "status" | "metadata">;

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The row evidence the next run needs before it may read the Runner that the
 * cut run left on the sandbox. These are the conditions
 * `assertNativeRetainedSandboxBinding` (native-controller-recovery.ts) refuses
 * on, less the two it can only know from the next run's own target (the
 * resumed acquisition and its directory).
 *
 * The two must decide alike. When that assertion refuses, the continuation
 * fails with the retained-binding refusal, and `retainedChatSessionRecoveryBlocked`
 * then gives the task no automatic next run: worse than a new conversation.
 * So a change to what the assertion accepts changes this function with it.
 *
 * A run cut in the middle of a turn has no committed result, so today this
 * reads false for it and the fallback isolates it as before.
 */
export function retainedRunnerReadable(coordinator: Coordinator | null | undefined, lease: SandboxLease): boolean {
  return Boolean(coordinator && coordinator.resultId && !coordinator.recoveryState && !coordinator.leaseOwner
    && coordinator.phase === "committed" && typeof lease.metadata?.remoteCwd === "string"
    && ["active", "released", "expired"].includes(lease.status));
}

export async function retainedSandboxContinuation(tx: Db, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "executionWorkspaceId" | "assigneeAdapterOverrides">;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: Coordinator | null | undefined;
}): Promise<RetainedSandboxContinuation | null> {
  const { issue, run, coordinator } = input;
  // Once per incident: a continuation that was itself cut takes the fallback's
  // ordinary road, so a sandbox that cannot be taken again is tried only once.
  if (run.runtimeMode !== "native" || !issue.executionWorkspaceId || isRecoveryRun(run)) return null;

  // A continuous Pi task with a saved session: the one this run was using.
  const [agent] = await tx.select({ config: agents.adapterConfig, adapterType: agents.adapterType }).from(agents)
    .where(and(eq(agents.companyId, issue.companyId), eq(agents.id, run.agentId)));
  if (!agent) return null;
  const config = { ...object(agent.config), ...object(object(issue.assigneeAdapterOverrides).adapterConfig) };
  if (config.provider !== "pi_rpc" || resolveSessionContinuity(config.provider, config.sessionContinuity) !== "continuous") return null;
  const sessionId = run.nativeSessionId ?? run.sessionIdBefore;
  if (!sessionId) return null;
  const [session] = await tx.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, issue.companyId), eq(agentTaskSessions.agentId, run.agentId),
    eq(agentTaskSessions.adapterType, agent.adapterType), eq(agentTaskSessions.taskKey, issue.id),
    sql`coalesce(${agentTaskSessions.sessionParamsJson}->>'sessionId', ${agentTaskSessions.sessionDisplayId}) = ${sessionId}`,
  )).limit(1);
  if (!session) return null;

  // The cut run's sandbox: one reusable lease on the task's own workspace that
  // a later run of this agent may resume once it is released
  // (environment-runtime.ts, `reusableLeaseCanBeResumed` and the scope filter
  // after it). The retained-binding check allows `released` but not `retained`.
  // `active` is the run's own release still in flight.
  const leases = await tx.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, issue.companyId), eq(environmentLeases.heartbeatRunId, run.id)));
  const resumable = leases.filter(lease => lease.leasePolicy === "reuse_by_environment" && ["active", "released"].includes(lease.status)
    && lease.issueId === issue.id && lease.executionWorkspaceId === issue.executionWorkspaceId
    && lease.metadata?.agentId === run.agentId && lease.provider && lease.provider !== "local" && lease.providerLeaseId
    && !abandonedWorkspaceFilesParked(lease) && !reusableSandboxKeptAfterReplacement(lease));
  const lease = resumable.length === 1 ? resumable[0]! : null;
  if (!lease || leases.filter(row => row.issueId === lease.issueId && row.environmentId === lease.environmentId
    && row.provider === lease.provider && row.providerLeaseId === lease.providerLeaseId).length !== 1) return null;

  // The row evidence comes before any wait, so a run whose Runner could not be
  // read on the sandbox never holds the task back. The committed result must
  // be this run's own, on this task.
  if (!retainedRunnerReadable(coordinator, lease)) return null;
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.id, coordinator!.resultId!), eq(nativeRunResults.companyId, issue.companyId),
    eq(nativeRunResults.issueId, issue.id), eq(nativeRunResults.runId, run.id))).limit(1);
  if (!result) return null;

  // The sandbox is dropped from reuse while a run's files are still to be
  // exported from it (environment-runtime.ts, the loop over
  // `reusableCandidateLeases`). Ask the same two questions now: a sandbox that
  // would be dropped is not kept, and no run is sent to look for it.
  const settling = lease.status !== "released" || await nativeWorkspaceExportPendingForResource(tx, lease, null)
    || await legacyShutdownWorkspaceResourceProtected(tx, lease);
  return { state: settling ? "settling" : "ready", leaseId: lease.id, providerLeaseId: lease.providerLeaseId!, sessionId };
}
