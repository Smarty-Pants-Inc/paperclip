import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";

type Lease = typeof environmentLeases.$inferSelect;
type Binding = Pick<Lease, "id" | "companyId" | "environmentId" | "executionWorkspaceId" | "issueId" |
  "heartbeatRunId" | "provider" | "providerLeaseId" | "metadata" | "acquiredAt">;
const outgoingKey = "reusableLeaseSuccessor";
const incomingKey = "reusableLeasePredecessor";

/** Serialize a holder scan through dispatch with inserts for that allocation.
 * Row locks alone cannot exclude a new lease id, even in another environment. */
export async function lockLeaseAllocation(tx: Pick<Db, "execute">, key: {
  companyId: string; provider?: string | null; providerLeaseId?: string | null;
}, mode: "wait" | "try" = "wait") {
  if (!key.provider || !key.providerLeaseId) return false;
  const allocation = sql`hashtextextended(jsonb_build_array(
    'environment-allocation'::text, ${key.companyId}::uuid, ${key.provider}::text, ${key.providerLeaseId}::text
  )::text, 0)`;
  if (mode === "try") {
    const [row] = await tx.execute<{ acquired: boolean }>(sql`select pg_try_advisory_xact_lock(${allocation}) as acquired`);
    return row?.acquired === true;
  }
  await tx.execute(sql`select pg_advisory_xact_lock(${allocation})`);
  return true;
}

/** Run `write`: a lease transaction that takes the environment row and then calls `lockAllocation`.
 * Its first attempt never waits for the allocation with the environment row held. A busy allocation
 * (a retired attachment holds it through dispatch) rolls that attempt back; the caller waits for the
 * allocation alone and writes once more, taking both locks in the same order. A writer for another
 * allocation in the same environment is then never held behind this one. */
export async function withLeaseAllocation<T>(db: Pick<Db, "transaction">, key: {
  companyId: string; provider?: string | null; providerLeaseId?: string | null;
}, write: (lockAllocation: (tx: Pick<Db, "execute">) => Promise<void>) => Promise<T>): Promise<T> {
  const busy = new Error("environment_lease_allocation_busy");
  try {
    return await write(async tx => {
      if (key.provider && key.providerLeaseId && !await lockLeaseAllocation(tx, key, "try")) throw busy;
    });
  } catch (error) {
    if (error !== busy) throw error;
  }
  await db.transaction(tx => lockLeaseAllocation(tx, key));
  return write(async tx => { await lockLeaseAllocation(tx, key); });
}

export function withoutReusableLeaseHandoff(metadata: Record<string, unknown> | null | undefined) {
  if (metadata == null) return null;
  const result = { ...metadata };
  delete result[outgoingKey];
  delete result[incomingKey];
  return result;
}

export function preserveReusableLeaseHandoff(previous: Record<string, unknown> | null,
  metadata: Record<string, unknown> | null | undefined) {
  const result = withoutReusableLeaseHandoff(metadata);
  const proof = Object.fromEntries([outgoingKey, incomingKey]
    .filter(key => Object.hasOwn(previous ?? {}, key)).map(key => [key, previous![key]]));
  return Object.keys(proof).length ? { ...result, ...proof } : result;
}

function handoffBinding(previous: Binding, current: Binding) {
  return { schema: "paperclip.reusable-lease-handoff.v1",
    previousLeaseId: previous.id, successorLeaseId: current.id,
    previousRunId: previous.heartbeatRunId, successorRunId: current.heartbeatRunId,
    companyId: current.companyId, environmentId: current.environmentId,
    workspaceId: current.executionWorkspaceId, issueId: current.issueId,
    agentId: current.metadata?.agentId ?? null, provider: current.provider,
    providerLeaseId: current.providerLeaseId, recordedAt: current.acquiredAt.toISOString() };
}

export function createReusableLeaseHandoff(previous: Binding, current: Binding) {
  return { ...handoffBinding(previous, current), handoffId: randomUUID() };
}

export function retiredReusableLeasePredecessors(current: Lease, history: Lease[]): Lease[] | null {
  if (Object.hasOwn(current.metadata ?? {}, outgoingKey)) return null;
  const remaining = new Map(history.map(lease => [lease.id, lease]));
  if (remaining.size !== history.length) return null;
  const result: Lease[] = [];
  let successor = current;
  while (remaining.size) {
    const raw = successor.metadata?.[incomingKey];
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    const receipt = raw as Record<string, unknown>;
    const previous = remaining.get(String(receipt.previousLeaseId));
    if (!previous || previous.status !== "expired" || previous.cleanupStatus !== "success" ||
        previous.leasePolicy !== "reuse_by_environment" || !previous.heartbeatRunId ||
        !successor.heartbeatRunId || previous.heartbeatRunId === successor.heartbeatRunId ||
        typeof receipt.handoffId !== "string" || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(receipt.handoffId)) return null;
    const expected = { ...handoffBinding(previous, successor), handoffId: receipt.handoffId };
    const outgoing = previous.metadata?.[outgoingKey];
    if (!outgoing || typeof outgoing !== "object" || Array.isArray(outgoing) ||
        Object.keys(receipt).length !== Object.keys(expected).length ||
        Object.keys(outgoing).length !== Object.keys(expected).length ||
        Object.entries(expected).some(([key, value]) => receipt[key] !== value ||
          (outgoing as Record<string, unknown>)[key] !== value) ||
        !previous.environmentId || !previous.issueId || typeof previous.metadata?.agentId !== "string" ||
        previous.companyId !== current.companyId || previous.environmentId !== current.environmentId ||
        previous.executionWorkspaceId !== current.executionWorkspaceId ||
        (current.executionWorkspaceId === null && previous.issueId !== current.issueId) ||
        previous.metadata.agentId !== current.metadata?.agentId ||
        previous.provider !== current.provider || previous.providerLeaseId !== current.providerLeaseId ||
        previous.releasedAt?.getTime() !== successor.acquiredAt.getTime() ||
        previous.acquiredAt.getTime() > successor.acquiredAt.getTime()) return null;
    result.push(previous);
    remaining.delete(previous.id);
    successor = previous;
  }
  return Object.hasOwn(successor.metadata ?? {}, incomingKey) ? null : result;
}

/**
 * Fork: the box of a warm Runner whose own lease was handed on, run by run, to the one that is active now. Null unless every row
 * says that this Runner still does its conversation's work there: the only active lease of the box, held by a run at work that is not
 * stopped; the complete record of the handovers; and, from that lease down to the Runner's own, runs that all name the same agent,
 * task, conversation and Runner. A run in between that names another one, or none, is a gap.
 */
export async function handedOnRunnerBox(db: Pick<Db, "select">,
  lease: { id: string; companyId: string; providerLeaseId: string | null }): Promise<string | null> {
  if (!lease.providerLeaseId) return null;
  const rows = await db.select({ lease: environmentLeases, run: { status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson },
    holder: { agent: heartbeatRuns.agentId, task: heartbeatRuns.nativeIssueId, conversation: heartbeatRuns.nativeSessionId,
      runner: heartbeatRuns.runnerInstanceId } }).from(environmentLeases)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.providerLeaseId, lease.providerLeaseId)));
  const [now, ...others] = rows.filter(row => row.lease.status === "active");
  if (!now?.run || others.length || now.run.status !== "running"
    || Object.entries(now.run.resultJson ?? {}).some(([key, value]) => value != null && /stop|cancel/i.test(key))
    || rows.some(row => row.lease.issueId !== now.lease.issueId)) return null;
  const before = retiredReusableLeasePredecessors(now.lease, rows.filter(row => row !== now).map(row => row.lease)) ?? [];
  const own = before.findIndex(({ id }) => id === lease.id);
  const links = [now, ...before.slice(0, own + 1).map(({ id }) => rows.find(row => row.lease.id === id)!)];
  if (own < 0 || links.some(({ holder }) => holder?.task !== now.lease.issueId
    || (["agent", "task", "conversation", "runner"] as const).some(key => !holder?.[key] || holder[key] !== now.holder![key]))) return null;
  return now.lease.providerLeaseId;
}

export const SUPERSEDED_REUSABLE_SANDBOX_KEY = "reusableSandboxLeaseSuperseded";
const SUPERSEDED_REUSABLE_SANDBOX_SCHEMA = "paperclip.reusable-sandbox-lease-superseded.v1";

/**
 * Takes a reusable sandbox lease out of reuse. Removing its reuse scope makes
 * the next acquisition for this workspace treat it as obsolete and clean it up
 * through the existing obsolete-lease path, which keeps every protection. The
 * write is a compare-and-swap on the row as read: a run that resumed or
 * changed the lease in the meantime wins, and this returns false.
 */
export async function supersedeReusableSandboxLease(db: Db, lease: Lease, input: {
  reason: "harness_backup_restored_elsewhere" | "sandbox_disk_full" | "sandbox_low_space";
  supersededByRunId: string;
  supersededByProviderLeaseId?: string | null;
  manifestSha256?: string;
  guard?: ReturnType<typeof and>;
}): Promise<boolean> {
  if (lease.leasePolicy !== "reuse_by_environment" || !lease.heartbeatRunId) return false;
  const { reusableSandboxLease: scope, ...metadata } = lease.metadata ?? {};
  const [claimed] = await db.update(environmentLeases).set({
    metadata: { ...metadata, [SUPERSEDED_REUSABLE_SANDBOX_KEY]: {
      schema: SUPERSEDED_REUSABLE_SANDBOX_SCHEMA, reason: input.reason,
      supersededByRunId: input.supersededByRunId, supersededByProviderLeaseId: input.supersededByProviderLeaseId ?? null,
      ...(input.manifestSha256 ? { manifestSha256: input.manifestSha256 } : {}),
      reusableSandboxLease: scope ?? null, supersededAt: new Date().toISOString(),
    } },
    updatedAt: new Date(),
  }).where(and(input.guard,
    eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id),
    eq(environmentLeases.status, lease.status), eq(environmentLeases.leasePolicy, "reuse_by_environment"),
    eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId),
    sql`${environmentLeases.metadata} = ${JSON.stringify(lease.metadata)}::jsonb`,
  )).returning({ id: environmentLeases.id });
  return Boolean(claimed);
}

/** Resolve the latest retained owner along one verified reusable-lease chain on a physical task.
 * When `describe` replaces the newest successor lease in place, that successor leaves
 * `resumeFrom` and drops its handoff markers while earlier leases on `resumeFrom` keep theirs.
 */
export async function resolveReusableLeaseChainLatest<T extends { id: string }>(
  db: Db,
  input: { companyId: string; provider: string; resumeFrom: string },
  owned: T[],
): Promise<T[] | null> {
  const history = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.provider, input.provider),
    eq(environmentLeases.providerLeaseId, input.resumeFrom),
  ));
  const historyIds = new Set(history.map(row => row.id));
  const terminalTips = history.filter(row => !Object.hasOwn(row.metadata ?? {}, "reusableLeaseSuccessor"));
  let tip: Lease | undefined;
  let predecessors: Lease[] | null = null;
  if (terminalTips.length === 1) {
    tip = terminalTips[0]!;
    predecessors = retiredReusableLeasePredecessors(tip, history.filter(row => row.id !== tip!.id));
  } else if (terminalTips.length === 0) {
    const departed = history.filter(row => {
      const outgoing = row.metadata?.reusableLeaseSuccessor as Record<string, unknown> | undefined;
      return outgoing && typeof outgoing === "object" && !Array.isArray(outgoing)
        && typeof outgoing.successorLeaseId === "string" && !historyIds.has(outgoing.successorLeaseId);
    });
    if (departed.length === 1) {
      const candidate = departed[0]!;
      const outgoing = candidate.metadata!.reusableLeaseSuccessor as Record<string, unknown>;
      const [successor] = typeof outgoing.successorRunId === "string"
        ? await db.select().from(environmentLeases).where(and(
          eq(environmentLeases.companyId, input.companyId),
          eq(environmentLeases.id, String(outgoing.successorLeaseId)),
        )).limit(1)
        : [];
      const matchesDepartedSuccessor = successor && successor.provider === input.provider
        && successor.providerLeaseId !== input.resumeFrom
        && successor.heartbeatRunId === outgoing.successorRunId
        && candidate.status === "expired" && candidate.cleanupStatus === "success"
        && candidate.leasePolicy === "reuse_by_environment"
        && outgoing.schema === "paperclip.reusable-lease-handoff.v1"
        && outgoing.previousLeaseId === candidate.id
        && outgoing.previousRunId === candidate.heartbeatRunId
        && outgoing.companyId === input.companyId
        && outgoing.provider === input.provider
        && outgoing.providerLeaseId === input.resumeFrom
        && candidate.releasedAt?.getTime() === successor.acquiredAt.getTime()
        && candidate.acquiredAt.getTime() <= successor.acquiredAt.getTime();
      if (matchesDepartedSuccessor) {
        const { reusableLeaseSuccessor: _outgoing, ...rest } = candidate.metadata ?? {};
        tip = { ...candidate, metadata: rest };
        predecessors = retiredReusableLeasePredecessors(tip, history.filter(row => row.id !== tip!.id));
      }
    }
  }
  if (!tip || !predecessors) return null;
  const byId = new Map(owned.map(row => [row.id, row]));
  const latest = [tip, ...predecessors].map(row => byId.get(row.id)).find(Boolean);
  return latest ? [latest] : null;
}
