import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { conflict } from "../../errors.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";

export type RunnerReadOwner = { leaseId: string; runnerInstanceId: string };
// Host-only object identity: a command, its flags, a copied argument list or plugin metadata cannot request a
// rebind. Only the process monitor and the transport's suspension read construct these argument lists.
const readers = new WeakMap<string[], RunnerReadOwner>();
export function retainedRunnerReadArgs(args: string[], owner?: RunnerReadOwner) {
  if (owner) readers.set(args, owner);
  return args;
}

type Lease = typeof environmentLeases.$inferSelect;
export async function currentRunnerReadLease(db: Db, selected: Pick<Lease, "id" | "provider" | "providerLeaseId" | "companyId" | "heartbeatRunId">,
  request: { command: string; args?: string[] }) {
  const owner = request.args && readers.get(request.args);
  if (!owner || owner.leaseId !== selected.id || selected.provider !== "boat" || !selected.providerLeaseId || request.command !== "sh") return null;
  const rows = await db.select({ lease: environmentLeases, sessionId: heartbeatRuns.nativeSessionId, runnerId: heartbeatRuns.runnerInstanceId,
    runIssue: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId})`, agentId: heartbeatRuns.agentId,
    unclean: sql<boolean>`exists (select 1 from pi_custody_debts d where d.company_id = ${environmentLeases.companyId}
      and d.provider = ${environmentLeases.provider} and d.provider_lease_id = ${environmentLeases.providerLeaseId}
      and d.evidence->>'unquiesced_at_stop' = 'true')`,
  }).from(environmentLeases).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId),
    eq(heartbeatRuns.companyId, environmentLeases.companyId))).where(and(eq(environmentLeases.companyId, selected.companyId),
    eq(environmentLeases.provider, selected.provider), eq(environmentLeases.providerLeaseId, selected.providerLeaseId)));
  const source = rows.find(r => r.lease.id === selected.id);
  const deny = (): never => { throw conflict("The retained Runner no longer owns this sandbox."); };
  if (!source || source.unclean || source.lease.heartbeatRunId !== selected.heartbeatRunId) return deny();
  if (source.lease.status !== "expired") return source.lease; // ordinary ownership check still runs
  const live = rows.filter(r => r.lease.status === "active" || r.lease.status === "retained");
  const current = live[0];
  if (!current || live.length !== 1 || !source.sessionId || !source.runIssue ||
      current.lease.metadata?.pendingCleanupInFlight === true) return deny();
  const chain = retiredReusableLeasePredecessors(current.lease, rows.filter(r => r !== current).map(r => r.lease));
  const index = chain?.findIndex(lease => lease.id === selected.id) ?? -1;
  if (!chain || index < 0) return deny();
  const byLease = new Map(rows.map(row => [row.lease.id, row]));
  for (const lease of [current.lease, ...chain.slice(0, index + 1)]) {
    const run = byLease.get(lease.id);
    if (!run || run.runnerId !== owner.runnerInstanceId || run.sessionId !== source.sessionId ||
        run.runIssue !== source.runIssue || lease.issueId !== source.runIssue || run.agentId !== source.agentId ||
        lease.metadata?.agentId !== run.agentId || lease.metadata?.pluginId !== source.lease.metadata?.pluginId ||
        lease.metadata?.remoteExecutionTermination || lease.metadata?.sandboxStopAndRetain) return deny();
  }
  return current.lease;
}
