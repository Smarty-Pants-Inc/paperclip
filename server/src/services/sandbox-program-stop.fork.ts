import { environmentLeases as leases, heartbeatRuns, issues, sandboxPrograms as programs, type Db } from "@paperclipai/db";
import { databaseWorkScopeKey } from "@paperclipai/db/work-signals";
import { and, desc, eq, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { endProgram, programLimits, PROGRAM_DISABLED, type Program, type StopExec } from "./sandbox-program.fork.js";

// A released program may still owe a delivery. A settled one stays in the
// meter but has no deadline, live claim or effect on the next declaration.
export const releaseProgram = {
  releasedAt: sql`coalesce(${programs.releasedAt}, clock_timestamp())`,
  heldFrom: sql`case when ${programs.releasedAt} is null then coalesce(${programs.heldFrom}, (
    select r.finished_at from heartbeat_runs r where r.company_id = ${programs.companyId} and r.id = ${programs.runId}
      and r.finished_at >= ${programs.createdAt})) else ${programs.heldFrom} end`,
};
export const settleProgram = { ...releaseProgram, checkAt: null, claim: null };

export function noProgramHold() {
  if (!programLimits()) return undefined;
  return sql`not exists (select 1 from sandbox_programs p where p.company_id = ${leases.companyId}
    and p.issue_id = ${leases.issueId} and p.environment_id = ${leases.environmentId}
    and p.workspace_id = ${leases.executionWorkspaceId} and p.provider = ${leases.provider}
    and p.provider_lease_id = ${leases.providerLeaseId} and p.plugin_id = ${leases.metadata}->>'pluginId'
    and p.agent_id::text = ${leases.metadata}->>'agentId' and p.outcome is null and p.check_at is not null and p.released_at is null
    and least(p.deadline, p.created_at + interval '3 hours') + interval '10 minutes' > now())`;
}

// An off server may be the first one back after a restart with live rows.
// Discover that once in the normal startup sweep, including on an older DB.
// An empty installation gets no new timer or per-sweep program query.
const disabled = new WeakMap<object, "empty" | "draining">();
export async function programCleanupNeeded(db: Db) {
  const scope = databaseWorkScopeKey(db);
  if (programLimits()) { disabled.delete(scope); return true; }
  const prior = disabled.get(scope);
  if (prior) return prior === "draining";
  const [table] = await db.execute(sql`select to_regclass('sandbox_programs') is not null as present`);
  const any = table?.present && (await db.select({ id: programs.id }).from(programs).where(isNotNull(programs.checkAt)).limit(1)).length > 0;
  disabled.set(scope, any ? "draining" : "empty");
  return Boolean(any);
}

// Look immediately on switch-off, but leave a live controller its single
// claim and a parked interruption its ordinary delivery cadence.
export function disabledProgramAt() {
  return sql`case when ${programs.claim} is not null or ${cancelledProgram}
    or ${programs.outcome} like ${`%${PROGRAM_DISABLED}`} then ${programs.checkAt} else '-infinity'::timestamptz end`;
}

// Only a new, unclaimed cancellation may interrupt ordinary sweep spacing.
// The claim advances checkAt before work, so a slow stop cannot spin here.
export const EXIT_UNCONFIRMED = "cancelled: exit unconfirmed";
export const pausedProgram = sql`(${programs.outcome} = 'paused' or ${programs.outcome} like 'paused: %')`;
export const cancelledProgram = sql`(${programs.outcome} = 'cancelled' or ${programs.outcome} like 'cancelled: %' or ${pausedProgram})`;

// The partial check_at index contains no settled history. Reserve its first
// key for new interrupts. Even behind thousands of overdue probes a lost
// notification costs a point lookup, not a walk over the backlog.
export const PROGRAM_STOP_NOW = new Date(0);
export const EXIT_PROVED = "cancelled: ended ";
type StopLease = Pick<typeof leases.$inferSelect, "id" | "companyId" | "provider" | "providerLeaseId" | "heartbeatRunId" | "metadata">;
export function stopOwner(lease: StopLease) {
  const boot = (lease.metadata?.leaseController as { bootId?: string } | undefined)?.bootId;
  return { leaseId: lease.id, ownerRunId: lease.heartbeatRunId, ownerBootId: boot ?? null,
    generation: JSON.stringify([lease.metadata?.restoredFromSnapshotAt, lease.metadata?.rebootedAt]) };
}
export type StopTiming = ReturnType<typeof stopOwner> & {
  programId: string; press: number; claimed: number; guestCall: number | null; exitProved: number | null;
};

// A lease can still belong to another controller or a finishing turn after
// the wrapper has reaped. Persist that observation with the cancellation;
// never ask the same wrapper again just because sleep had to wait.
export function provedStop(job: Program, lease: StopLease): StopTiming | null {
  if (!job.outcome?.startsWith(EXIT_PROVED)) return null;
  try {
    const proof = JSON.parse(job.outcome.slice(EXIT_PROVED.length)) as StopTiming;
    const owner = stopOwner(lease);
    return proof.programId === job.id && proof.leaseId === owner.leaseId && proof.ownerRunId === owner.ownerRunId &&
      proof.ownerBootId === owner.ownerBootId && proof.generation === owner.generation && typeof proof.exitProved === "number" ? proof : null;
  } catch { return null; }
}

// This is neither a transport failure nor proof that the computer is gone.
// A dead subreaper cannot ever certify the exit of its former children.
export class OrphanedSandboxProgram extends Error {}

const RESUME_WAIT_MS = 12_000;

// Both provider resume paths pass here after verifying the exact allocation,
// before handing it to a new user, Runner, or workspace operation. A stopped
// VM can thaw with its old process tree intact. Never launch or extend here.
// The same check covers a turn's own stop racing ahead of program cleanup.
export async function endProgramsAtBoundary(db: Db, lease: StopLease, execute: StopExec, resume: boolean) {
  const pluginId = lease.metadata?.pluginId;
  if (!lease.provider || !lease.providerLeaseId || typeof pluginId !== "string" ||
      (!programLimits() && !lease.metadata?.sandboxProgramUntil)) return;
  const allocation = and(eq(programs.companyId, lease.companyId), eq(programs.provider, lease.provider),
    eq(programs.pluginId, pluginId), eq(programs.providerLeaseId, lease.providerLeaseId));
  const rows = await db.select().from(programs).where(and(allocation,
    sql`((${cancelledProgram} and ${programs.checkAt} is not null) or ${resume} and ${programs.outcome} = ${EXIT_UNCONFIRMED})`));
  const answers = await Promise.all(rows.map(async job => {
    if (provedStop(job, lease)) return "ended";
    // A thawed computer reads its disk cold: without an answer here the next message is refused.
    const waitMs = resume ? RESUME_WAIT_MS : undefined;
    let answer = await endProgram(job, execute, waitMs);
    // Only repeat the specific observation that the wrapper died without
    // publishing on this boot. Never infer that from an RPC error or timeout.
    if (resume && answer === "orphaned") answer = await endProgram(job, execute, waitMs);
    if (answer === "ended" && job.outcome === EXIT_UNCONFIRMED) {
      await db.update(programs).set({ outcome: "cancelled" }).where(and(allocation, eq(programs.id, job.id), eq(programs.outcome, EXIT_UNCONFIRMED)));
    }
    return answer;
  }));
  if (resume && answers.includes("orphaned")) throw new OrphanedSandboxProgram("Sandbox wrapper died before confirming exit");
  if (resume && answers.includes(null)) throw new Error("Sandbox program exit unconfirmed; cannot reuse this computer");
}
const cancellation = sql`${cancelledProgram} and ${programs.claim} is null`;
export async function programStopDue(db: Db) {
  if (!programLimits()) return false;
  const [row] = await db.select({ id: programs.id }).from(programs)
    .where(and(cancellation, sql`${programs.checkAt} <= now()`)).limit(1);
  return Boolean(row);
}

// Even a dead owner's future check date cannot outlast the save grace.
// Leave five minutes before the notification deadline for ordinary dispatch.
export const programCheckAt = sql`case when ${programs.outcome} is null
  then least(${programs.checkAt}, ${programs.deadline} + interval '10 minutes') else ${programs.checkAt} end`;

export async function nextProgramAt(db: Db, earliest = 0) {
  const draining = !programLimits();
  if (draining && disabled.get(databaseWorkScopeKey(db)) !== "draining") return null;
  const due = draining ? sql`greatest(to_timestamp(0), ${disabledProgramAt()})` : programCheckAt;
  const at = earliest > 0 ? sql`case when ${cancellation} then ${programs.checkAt}
    else greatest(${due}, to_timestamp(${earliest}::double precision / 1000)) end` : due;
  const [row] = await db.select({ at: sql<string | null>`extract(epoch from min(${at})) * 1000` }).from(programs).where(isNotNull(programs.checkAt));
  if (draining && row?.at == null) disabled.set(databaseWorkScopeKey(db), "empty");
  return row?.at == null ? null : Number(row.at);
}

/** A turn which left a program can already have succeeded. Clearing its
 * monitor alone tells BOTH recovery paths that an in-progress task has lost
 * its next step. Record the person's move (0260) before exposing that gap.
 * The live-turn/queue paths still decide their own Stop, including misses. */
export async function stopRunPrograms(db: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, userId: string | null) {
  return db.transaction(async tx => {
    const { companyId, agentId } = run;
    const [task] = await tx.select({ owner: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    const count = await cancelPrograms(tx as unknown as Db, companyId, { issueId, agentId,
      ...(["running", "queued"].includes(run.status) ? {} : { runId: run.id }) });
    // A later turn's program still owes the next step. Its own Stop ends it.
    const [open] = count ? await tx.select({ id: programs.id }).from(programs).where(and(eq(programs.companyId, companyId),
      eq(programs.issueId, issueId), eq(programs.agentId, agentId), isNotNull(programs.checkAt), sql`${cancelledProgram} is not true`)).limit(1) : [];
    if (count && !open && task?.owner === agentId) await markProgramStop(tx, companyId, issueId, agentId, userId);
    return count;
  });
}

async function markProgramStop(tx: Pick<Db, "select" | "update">, companyId: string, issueId: string, agentId: string, userId: string | null) {
  // Recovery reads the most recent turn, not necessarily the launch. A
  // message may have borrowed the computer and already given it back.
  const [latest] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!latest) return;
  const stop = { requestedAt: new Date().toISOString(), userId, sandboxProgram: true };
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
    || jsonb_build_object('personStop', ${JSON.stringify(stop)}::jsonb)` })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, latest.id),
      eq(heartbeatRuns.status, "succeeded"), sql`${heartbeatRuns.resultJson}->'personStop' is null`));
}

// Board cancellation of the monitor itself already holds the task lock.
// Don't turn an unrelated timer edit, reassignment or agent action into Stop.
export async function clearProgramMonitor(tx: Db, task: typeof issues.$inferSelect, userId: string) {
  const { id: issueId, companyId, assigneeAgentId: agentId } = task;
  const service = (task.executionPolicy?.monitor as { serviceName?: string } | undefined)?.serviceName;
  if (!agentId || typeof service !== "string" || !/^still-running:[a-f0-9-]{36}$/.test(service)) return;
  if (!await cancelPrograms(tx, companyId, { issueId, agentId })) return;
  await markProgramStop(tx, companyId, issueId, agentId, userId);
}

/** Fence publication and a claimed monitor immediately, including a pause
 * followed by resume before the cleanup worker has had a chance to run. */
export async function cancelPrograms(tx: Db, companyId: string, scope: {
  issueId?: string; issueIds?: string[]; agentId?: string; environmentId?: string; projectId?: string; runId?: string; pause?: boolean;
} = {}) {
  if (!await programCleanupNeeded(tx)) return 0;
  const scopeCondition = and(eq(programs.companyId, companyId), isNotNull(programs.checkAt), scope.issueId ? eq(programs.issueId, scope.issueId) : undefined,
      scope.issueIds ? inArray(programs.issueId, scope.issueIds) : undefined,
      scope.agentId ? eq(programs.agentId, scope.agentId) : undefined,
      scope.environmentId ? eq(programs.environmentId, scope.environmentId) : undefined,
      // A message may have handed this box to a newer turn. Its Stop also
      // covers the earlier turn's programs, but not an unrelated old run.
      scope.runId ? sql`(${programs.runId} = ${scope.runId} or exists (
        select 1 from environment_leases l where l.company_id = ${programs.companyId} and l.issue_id = ${programs.issueId}
          and l.heartbeat_run_id = ${scope.runId} and l.status in ('active','retained')
          and l.environment_id = ${programs.environmentId} and l.execution_workspace_id = ${programs.workspaceId}
          and l.provider = ${programs.provider} and l.provider_lease_id = ${programs.providerLeaseId}))` : undefined,
      scope.projectId ? sql`exists (select 1 from issues i where i.id = ${programs.issueId} and i.project_id = ${scope.projectId})` : undefined);
  const [held] = await tx.select({ id: programs.id }).from(programs).where(scopeCondition).limit(1);
  if (!held) return 0;
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.sandboxProgramStops, companyId);
  await notifyEnvironmentCleanup(tx);
  // A real pause gets a Resume notice. A person's Stop, a cancellation
  // or an archive must never be reclassified as a pause on a later sweep.
  // Preserve a committed result across the pause until the checker can
  // fold it into the one Resume notice. Never repeat the prefix on replay.
  const outcome = sql`case when ${programs.outcome} like 'cancelled: %' then ${programs.outcome}
    when not ${Boolean(scope.pause)} or ${programs.outcome} = 'cancelled' then 'cancelled'
    when ${pausedProgram} then ${programs.outcome}
    when ${programs.outcome} like 'Your program % ended, %' then 'paused: ' || ${programs.outcome} else 'paused' end`;
  const rows = await tx.update(programs).set({ ...releaseProgram, outcome, claim: null, checkAt: PROGRAM_STOP_NOW })
    .where(scopeCondition).returning({ id: programs.id });
  return rows.length;
}

// If Stop caught a still-active turn, the release is the first safe instant
// for stop-only cleanup. The caller already signalled the cleanup queue.
export async function releasedProgramLease(tx: Db, lease: typeof leases.$inferSelect) {
  if ((!programLimits() && !lease.metadata?.sandboxProgramUntil) || lease.status !== "retained" || !lease.issueId || !lease.providerLeaseId) return;
  const allocation = and(eq(programs.companyId, lease.companyId), eq(programs.issueId, lease.issueId),
    eq(programs.providerLeaseId, lease.providerLeaseId), isNotNull(programs.checkAt));
  if (lease.heartbeatRunId) {
    await tx.update(programs).set({ heldFrom: sql`coalesce(${releaseProgram.heldFrom}, clock_timestamp())` })
      .where(and(allocation, eq(programs.runId, lease.heartbeatRunId), isNull(programs.heldFrom), isNull(programs.releasedAt)));
  }
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.sandboxProgramStops, lease.companyId);
  await tx.update(programs).set({ checkAt: PROGRAM_STOP_NOW }).where(and(allocation, cancelledProgram));
}

// Environments are instance-wide; a single archive affects every company
// with a program on this exact environment, not other environments.
export async function cancelEnvironmentPrograms(tx: Db, environmentId: string) {
  if (!programLimits()) return;
  const owners = await tx.selectDistinct({ companyId: programs.companyId }).from(programs).where(and(eq(programs.environmentId, environmentId), isNotNull(programs.checkAt)));
  for (const owner of owners) await cancelPrograms(tx, owner.companyId, { environmentId });
}
