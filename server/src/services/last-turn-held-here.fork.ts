// Fork: the store can lack the last turn of a conversation while this server still holds a whole copy with it. A person's Retry goes on from
// that copy, as a message does, once the provider sees the sandbox of that turn destroyed: nothing is given up and nothing is left to keep there.
import { and, desc, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { nativeRunNeverLaunchedRunner } from "./environment-lease-release-deferral.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./native-runtime/failed-before-provider-turn.js";

/**
 * Whether the store lacks a last turn from this sandbox, the sandbox is destroyed, and this server holds each such turn. Tasks can share a folder
 * and so a sandbox, and a task can have begun a new conversation there: the last run of each conversation is asked about, by its own lease, and
 * its copy is checked for its own task as for any other start (verifyRecoverableWarmNativeCheckpoint). A check that got no answer throws: that is
 * no "no". What the entry of the sandbox says is not asked: a stop that a Retry ordered can have found it gone already.
 */
export async function serverHoldsUnsavedTurns(db: Db, input: { lease: EnvironmentLease; currentRunId: string | null; warmRunnerIdleTimeoutMs?: number;
  isDestroyed: () => Promise<boolean> }): Promise<boolean> {
  const { lease: { companyId, provider, providerLeaseId }, currentRunId } = input;
  if (process.env.PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT !== "true" || !((input.warmRunnerIdleTimeoutMs ?? 0) > 0) || !provider || !providerLeaseId) return false;
  const runs = await db.select({ id: heartbeatRuns.id, mode: heartbeatRuns.runtimeMode, session: heartbeatRuns.nativeSessionId, conversation: heartbeatRuns.sessionIdAfter,
    lease: environmentLeases,
    hadTurn: sql<boolean>`exists (select 1 from heartbeat_run_events turn where turn.company_id = ${heartbeatRuns.companyId} and turn.run_id = ${heartbeatRuns.id}
      and (turn.event_type like 'turn.%' or turn.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[])))`,
    saved: sql<boolean>`exists (select 1 from ${nativeHarnessBackups} save where save.company_id = ${heartbeatRuns.companyId} and save.run_id = ${heartbeatRuns.id}
      and save.status in ('current', 'superseded'))` })
    .from(environmentLeases).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, provider), eq(environmentLeases.providerLeaseId, providerLeaseId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
  const asked = new Map<string, Set<string | null>>(), unsaved: (typeof environmentLeases.$inferSelect)[] = [];
  for (const { id, mode, session, conversation, lease, hadTurn, saved } of runs) {
    // As in turnsInSandbox: what ran there without the native Runner, nobody can say.
    if (mode !== "native" && !await nativeRunNeverLaunchedRunner(db, id, companyId)) return false;
    if (!hadTurn) continue;
    if (session === null) return false;
    const seen = asked.get(session);
    // Only the last turn of a conversation counts. A run that failed can have no name for it.
    if (seen && (conversation === null || seen.has(conversation))) continue;
    asked.set(session, (seen ?? new Set()).add(conversation));
    if (!saved) unsaved.push(lease);
  }
  if (!unsaved.length || !await input.isDestroyed()) return false;
  const { verifyRecoverableWarmNativeCheckpoint } = await import("./native-runtime/native-session-executor.js");
  for (const lease of unsaved) if (!lease.environmentId || !await verifyRecoverableWarmNativeCheckpoint({ db, companyId, environmentId: lease.environmentId,
    agentId: typeof lease.metadata?.agentId === "string" ? lease.metadata.agentId : null, issueId: lease.issueId, executionWorkspaceId: lease.executionWorkspaceId,
    currentRunId, leaseId: lease.id, providerLeaseId, sandboxDestroyed: true })) return false;
  return true;
}
