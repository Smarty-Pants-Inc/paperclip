import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, sql } from "drizzle-orm";
import { companies, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, piCustodyDebts, type Db } from "@paperclipai/db";
import { HttpError } from "../errors.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { notifyQueuedRunDispatch } from "./run-dispatch-notifications.js";

// A stop receipt proves that execution ended. Only History can prove that the stopped disk was saved.
// Keep this separately from caller-replaceable lease metadata, including after company/lease deletion.
export type CustodyLease = typeof environmentLeases.$inferSelect;
export type CustodyDebt = typeof piCustodyDebts.$inferSelect;
type Resource = Pick<CustodyLease, "companyId" | "provider" | "providerLeaseId">;
type Identity = Resource & Pick<CustodyLease, "id" | "heartbeatRunId">;
export const PI_CUSTODY_PENDING = "pi_custody_pending";
class PiCustodyPending extends HttpError {
  constructor(readonly epoch: string, message = "Pi session history is awaiting verification on the stopped sandbox.") {
    super(409, message, { code: PI_CUSTODY_PENDING, epoch });
  }
}
export const piCustodyPending = (epoch: string) => new PiCustodyPending(epoch);
// A throw inside acquireLease rolls the transaction back. Materialize its wait outside that transaction.
export class PiHandoffChanged extends HttpError {
  constructor(readonly box: Resource) { super(409, "The sandbox owner changed during handoff."); }
}
export function pendingPiEpoch(error: unknown) {
  for (let depth = 0; depth < 6 && error instanceof Error; depth++, error = error.cause) {
    if (error instanceof PiCustodyPending) return error.epoch;
  }
  return undefined;
}
const uuid = (s: unknown): s is string => typeof s === "string" && /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(s);
export const isBoatBox = (lease: Resource) => lease.provider === "boat" && !!lease.providerLeaseId;

/** A sibling, even a released or failed lease, can hold the same disk. Deliberately no expiry/discard exception. */
export function piCustodyHeldSql() {
  return sql`exists (select 1 from pi_custody_debts custody
    where custody.company_id = ${environmentLeases.companyId} and custody.provider = ${environmentLeases.provider}
      and custody.provider_lease_id = ${environmentLeases.providerLeaseId}
      and (custody.status = 'open' or custody.evidence ? 'reservation'))`;
}

export function piCustodyBlocksCleanupSql() {
  return sql`(not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ?| array['sandboxStopAndRetain', 'nativeWorkspaceExportResume'])
    and ${piCustodyHeldSql()})`;
}

// All owners take their lease row first, then the physical lock. No transaction spans a provider or History call.
export async function lockPiBox(tx: Db, box: Resource) {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${JSON.stringify([box.companyId, box.provider, box.providerLeaseId])}, 0))`);
  return tx.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, box.companyId),
    eq(piCustodyDebts.provider, box.provider!), eq(piCustodyDebts.providerLeaseId, box.providerLeaseId!)))
    .orderBy(desc(piCustodyDebts.createdAt), desc(piCustodyDebts.epoch)).for("update");
}

// Native execution input binds a driver and provider together. A known driver with a different provider is not proof.
const nonPiDrivers = new Map([
  ["codex", "codex"], ["codex_app_server", "codex"], ["opencode_server", "opencode"], ["acpx_runtime", "acpx"],
  ["cursor_cloud_api", "cursor_cloud"], ["claude_managed_agents_api", "claude_managed"], ["aws_agentcore_harness_api", "aws_agentcore"],
  ["muse_external", "muse"], ["openai_dot_mcp", "openai_dot"], ["grok_bot_mcp", "grok_bot"],
]);

/** The run binding comes only from server rows, not from a plugin's last-run hint. Include predecessors: a
 * replacement can leave a runless lease pointing to a box that already has Pi files. Unknown bindings fail closed. */
export async function piBoxFacts(tx: Db, lease: CustodyLease) {
  const rows = await tx.select({ id: environmentLeases.id, runId: environmentLeases.heartbeatRunId,
    agentId: heartbeatRuns.agentId, driver: heartbeatRuns.driverKind, mode: heartbeatRuns.runtimeMode,
    provider: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,kind}'`,
    providerAgent: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,agent}'`,
    session: heartbeatRuns.nativeSessionId, after: heartbeatRuns.sessionIdAfter, before: heartbeatRuns.sessionIdBefore,
    workspace: sql<string | null>`${environmentLeases.metadata}->>'remoteCwd'`,
    // The lease FK also becomes null on run deletion. Only the server's original creation operation can
    // distinguish a probe, login or upload from a lost run reference. Lease metadata cannot assert this.
    neverEntered: sql<boolean>`exists (select 1 from sandbox_creation_operations op where op.lease_id = ${environmentLeases.id}
      and op.company_id = ${environmentLeases.companyId} and op.provider = ${environmentLeases.provider}
      and (op.state = 'cleanup_pending' or (${environmentLeases.heartbeatRunId} is null
        and op.metadata->'creationHeartbeatRunId' = 'null'::jsonb)))`,
    lastTurn: sql<string | null>`(select max(${heartbeatRunEvents.createdAt}) from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.companyId} = ${environmentLeases.companyId} and ${heartbeatRunEvents.runId} = ${environmentLeases.heartbeatRunId}
        and ${heartbeatRunEvents.eventType} in ('turn.accepted', 'turn.started'))`,
  }).from(environmentLeases).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, environmentLeases.companyId),
    eq(heartbeatRuns.id, environmentLeases.heartbeatRunId))).where(and(eq(environmentLeases.companyId, lease.companyId),
    eq(environmentLeases.provider, lease.provider!), eq(environmentLeases.providerLeaseId, lease.providerLeaseId!)))
    .orderBy(asc(environmentLeases.acquiredAt), asc(environmentLeases.id));
  let unknown = !rows.length;
  const runs = new Map<string, { runId: string; agentId: string; normalizedSessionId: string; sessionIds: string[];
    workspace?: string; lastTurnAt?: string; supervisionUnconfirmed: boolean }>();
  for (const row of rows) {
    if (row.neverEntered) continue;
    // ACPX can launch Pi, but it has no proven native Pi archive binding. It is not a non-Pi exemption.
    if (row.provider === "acpx" && row.providerAgent === "pi") { unknown = true; continue; }
    if (row.driver !== "pi_rpc" && row.provider !== "pi_rpc") {
      if (row.mode === "legacy" && !row.driver && !row.provider) continue;
      if (row.driver && (nonPiDrivers.get(row.driver) === row.provider || row.driver === "codex" && row.provider === null)) continue;
      unknown = true;
      continue;
    }
    if (!row.runId || !row.agentId || !row.session) { unknown = true; continue; }
    const prior = runs.get(row.runId);
    if (prior && prior.workspace !== (row.workspace ?? undefined)) unknown = true;
    runs.set(row.runId, { runId: row.runId, agentId: row.agentId, normalizedSessionId: row.session,
      sessionIds: [...new Set([row.after, row.before].filter(uuid))], supervisionUnconfirmed: false,
      ...(row.workspace !== null ? { workspace: row.workspace } : {}),
      ...(row.lastTurn ? { lastTurnAt: new Date(row.lastTurn).toISOString() } : {}) });
  }
  return { runIds: [...runs.keys()], runs: [...runs.values()], acquiredAt: lease.acquiredAt.toISOString(), unknown };
}

export function stoppedProof(value: unknown, lease: Identity) {
  const v = value as Record<string, unknown> | undefined;
  return v?.state === "stopped" && v.providerLeaseId === lease.providerLeaseId && typeof v.stopOperationId === "string" &&
    /^[A-Za-z0-9_-]{1,128}$/.test(v.stopOperationId) && typeof v.dispatchedAt === "string" && Number.isFinite(Date.parse(v.dispatchedAt))
    ? { stopOperationId: v.stopOperationId, dispatchedAt: v.dispatchedAt } : null;
}

/** A reservation can be consumed without transferring ownership. Carry the pending request, never the proof,
 * across every new epoch of this exact lease and run. Settlement still checks the task version and file holds. */
function pendingRetirement(previous: CustodyDebt | undefined, lease: CustodyLease | undefined) {
  const request = previous?.evidence.terminalDestroy as { runId?: unknown; issueId?: unknown } | undefined;
  if (!previous || !lease || !request || previous.companyId !== lease.companyId || previous.leaseId !== lease.id ||
      previous.provider !== lease.provider || previous.providerLeaseId !== lease.providerLeaseId ||
      request.runId !== lease.heartbeatRunId || request.issueId !== lease.issueId) return {};
  return { terminalDestroy: request };
}

export type PiResume = { token: string; epoch: string; requireLive: boolean };
type CustodyDecision = "held" | "clear" | PiResume;
type StopEvidence = { receipt?: unknown; stopIntent?: boolean; runnerClose?: "settled" | "failed" | "unconfirmed" };

/** Caller owns the exact lease FOR UPDATE. A missing receipt (including an already stopped box) is never authority.
 * Opening the hold commits even when the requested retirement or handoff is refused. */
export async function holdPiCustody(tx: Db, lease: CustodyLease, options: StopEvidence = {}) {
  return await decidePiCustody(tx, lease, options) === "held";
}

async function decidePiCustody(tx: Db, lease: CustodyLease, options: StopEvidence & { reserve?: string }): Promise<CustodyDecision> {
  if (!isBoatBox(lease)) return "clear";
  const debts = await lockPiBox(tx, lease);
  const reserved = debts.find(d => d.evidence.reservation);
  const existing = debts.find(d => d.status === "open");
  const proof = stoppedProof(options.receipt, lease);
  // A live-only handoff cannot restart the box. The exact stop CAS can win before its deadline, including
  // when settling an intent written by an older controller. A cold reservation may have sent a restart.
  if (reserved && (reserved !== existing || reserved !== debts[0] || reserved.leaseId !== lease.id ||
      reserved.evidence.provisional !== true || reserved.evidence.acquiredAt !== lease.acquiredAt.toISOString() ||
      !(options.stopIntent || proof))) return "held";
  const supervision = options.runnerClose ? { unquiesced_at_stop: true, runnerClose: options.runnerClose } : {};
  if (existing) {
    if (existing.leaseId === lease.id && (proof || options.runnerClose || reserved)) {
      const evidence = { ...existing.evidence };
      if (reserved) {
        // Invalidate both the late handoff and any in-flight liveness check, not the terminal request.
        delete evidence.reservation;
        delete evidence.provisional;
        delete evidence.attempt;
      }
      // Never rebind a queued proof to a different stop, even if a late callback reports success.
      if (proof && evidence.stopOperationId && evidence.stopOperationId !== proof.stopOperationId) return "held";
      await tx.update(piCustodyDebts).set({ evidence: { ...evidence, ...proof, ...supervision }, dueAt: new Date(), updatedAt: new Date() })
        .where(eq(piCustodyDebts.epoch, existing.epoch));
      await notifyEnvironmentCleanup(tx, { companyId: lease.companyId, leaseId: lease.id });
    }
    return "held";
  }
  const latest = debts[0];
  if (options.reserve && (latest?.evidence.unquiesced_at_stop || lease.metadata?.pendingCleanupInFlight === true &&
      !lease.metadata?.nativeWorkspaceExportResume && !lease.metadata?.sandboxStopAndRetain)) return "held";
  const facts = await piBoxFacts(tx, lease);
  if (!facts.unknown && !facts.runs.length && !options.runnerClose) return "clear";
  const same = latest && latest.leaseId === lease.id && !latest.evidence.consumed &&
    (!latest.evidence.acquiredAt || latest.evidence.acquiredAt === facts.acquiredAt) &&
    JSON.stringify(latest.evidence.runIds) === JSON.stringify(facts.runIds);
  if (same && !proof && !options.runnerClose && (latest.status === "waived" || latest.status === "covered")) {
    if (options.reserve) {
      // A controller can die after sending the RPC. Make the reservation an open, scheduled hold, never a
      // timeout that restores the old proof. The caller's ownership CAS is the only normal way to consume it.
      await tx.update(piCustodyDebts).set({ status: "open", dueAt: new Date(Date.now() + 5 * 60_000),
        evidence: { ...latest.evidence, reservation: options.reserve, priorStatus: latest.status }, updatedAt: new Date() })
        .where(eq(piCustodyDebts.epoch, latest.epoch));
      await notifyEnvironmentCleanup(tx, { companyId: lease.companyId, leaseId: lease.id });
      return { token: options.reserve, epoch: latest.epoch, requireLive: false };
    }
    return "clear";
  }
  // Retention describes the controller's intent. A provider auto-stop can already have frozen the disk.
  // Reserve even the live path until the exact read and the ownership CAS agree. A crash leaves a due check.
  const epoch = randomUUID();
  const provisional = options.reserve && !facts.unknown && (lease.status === "active" || lease.status === "retained") &&
    !lease.metadata?.remoteExecutionTermination && !lease.metadata?.sandboxStopAndRetain
    ? { token: options.reserve, epoch, requireLive: true } : null;
  await tx.insert(piCustodyDebts).values({ companyId: lease.companyId, provider: lease.provider!, providerLeaseId: lease.providerLeaseId!,
    leaseId: lease.id, epoch, ...(provisional ? { dueAt: new Date(Date.now() + 5 * 60_000) } : {}),
    evidence: { ...facts, ...proof, ...supervision, ...pendingRetirement(latest, lease),
      ...(provisional ? { provisional: true, reservation: options.reserve } : {}) } });
  await notifyEnvironmentCleanup(tx, { companyId: lease.companyId, leaseId: lease.id, runId: lease.heartbeatRunId ?? undefined });
  return provisional ?? "held";
}

/** A failed save is not a stop. Preserve the retry intent and name the failure without copying provider text. */
export async function recordFailedPiStop(db: Db, selected: Identity, attempt: string) {
  if (!isBoatBox(selected)) return;
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, selected.id),
      eq(environmentLeases.companyId, selected.companyId), eq(environmentLeases.provider, selected.provider!),
      eq(environmentLeases.providerLeaseId, selected.providerLeaseId!), eq(environmentLeases.status, "pending_cleanup"),
      sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${attempt}`)).for("update");
    if (!lease || lease.heartbeatRunId !== selected.heartbeatRunId || !await holdPiCustody(tx, lease)) return;
    const [failed] = await tx.update(piCustodyDebts).set({ updatedAt: new Date(),
      evidence: sql`${piCustodyDebts.evidence} || '{"stopFailure":true,"reason":"custody_stop_failed"}'::jsonb` })
      .where(and(eq(piCustodyDebts.companyId, lease.companyId), eq(piCustodyDebts.leaseId, lease.id),
        eq(piCustodyDebts.status, "open"), sql`not (${piCustodyDebts.evidence} ? 'stopOperationId')`))
      .returning({ epoch: piCustodyDebts.epoch });
    if (failed && lease.heartbeatRunId) {
      const [run] = await tx.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
      if (run) await appendHeartbeatRunEvent(tx, { companyId: lease.companyId, runId: lease.heartbeatRunId, agentId: run.agentId,
        eventType: "lifecycle", level: "warn", stream: "system", message: "The sandbox stop failed. Its files are still held; waiting for a confirmed save." });
    }
  });
}

/** Never use the caller's stale lease metadata for classification or to open a debt. */
export async function checkPiCustody(db: Db, selected: Identity, options: StopEvidence & { terminalIssueId?: string | null } = {}) {
  return await decideForLease(db, selected, options) === "held";
}

async function decideForLease(db: Db, selected: Identity, options: StopEvidence & {
  terminalIssueId?: string | null; reserve?: string;
}): Promise<CustodyDecision> {
  if (!isBoatBox(selected)) return "clear";
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, selected.id),
      eq(environmentLeases.companyId, selected.companyId), eq(environmentLeases.provider, selected.provider!),
      eq(environmentLeases.providerLeaseId, selected.providerLeaseId!))).for("update");
    if (!lease || lease.heartbeatRunId !== selected.heartbeatRunId) return "held";
    const decision = await decidePiCustody(tx, lease, options);
    // A terminal issue's destroy request is one-shot. Keep its version on the locked debt, never on
    // caller-replaceable lease metadata. Clearance wakes the existing retained-orphan reconciler.
    if (decision === "held" && options.terminalIssueId && lease.issueId === options.terminalIssueId && lease.heartbeatRunId &&
        lease.leasePolicy === "reuse_by_environment") {
      const [task] = await tx.select({ statusVersion: issues.statusVersion }).from(issues).where(and(
        eq(issues.id, lease.issueId), eq(issues.companyId, lease.companyId), sql`${issues.status} in ('done', 'cancelled')`));
      if (task) {
        const request = { issueId: lease.issueId, runId: lease.heartbeatRunId, statusVersion: task.statusVersion };
        await tx.update(piCustodyDebts).set({ updatedAt: new Date(),
          evidence: sql`${piCustodyDebts.evidence} || ${JSON.stringify({ terminalDestroy: request })}::jsonb` })
          .where(and(eq(piCustodyDebts.companyId, lease.companyId), eq(piCustodyDebts.leaseId, lease.id),
            eq(piCustodyDebts.provider, lease.provider!), eq(piCustodyDebts.providerLeaseId, lease.providerLeaseId!),
            eq(piCustodyDebts.status, "open")));
      }
    }
    return decision;
  });
}

/** Before this feature was installed a pending stop could have no obligation. Bind it under the same lease and
 * physical locks as a new stop, without waiting for a provider failure or relying on a migration-time inventory. */
export async function fencePiCandidate(db: Db, input: { companyId: string; environmentId: string; executionWorkspaceId: string | null;
  issueId: string | null; agentId: string | null; heartbeatRunId?: string | null }) {
  const scope = and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.provider, "boat"),
    eq(environmentLeases.environmentId, input.environmentId), eq(environmentLeases.leasePolicy, "reuse_by_environment"),
    sql`${environmentLeases.metadata}->>'agentId' = ${input.agentId}`,
    input.executionWorkspaceId ? eq(environmentLeases.executionWorkspaceId, input.executionWorkspaceId) :
      sql`${environmentLeases.executionWorkspaceId} is null and ${environmentLeases.issueId} = ${input.issueId}`);
  const pending = and(scope, eq(environmentLeases.status, "pending_cleanup"),
    sql`${environmentLeases.metadata} ?| array['sandboxStopAndRetain', 'nativeWorkspaceExportResume'] and not ${piCustodyHeldSql()}`);
  const [inherited] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(pending).limit(1);
  if (inherited) await db.transaction(async tx => {
    const stops = await tx.select().from(environmentLeases).where(pending).orderBy(asc(environmentLeases.id)).for("update");
    for (const stop of stops) await holdPiCustody(tx as unknown as Db, stop);
  });
  const [debt] = await db.select({ epoch: piCustodyDebts.epoch, leaseId: environmentLeases.id,
    box: piCustodyDebts.providerLeaseId }).from(piCustodyDebts)
    .innerJoin(environmentLeases, and(eq(piCustodyDebts.leaseId, environmentLeases.id),
      eq(piCustodyDebts.providerLeaseId, environmentLeases.providerLeaseId)))
    .where(and(scope, eq(piCustodyDebts.companyId, input.companyId), eq(piCustodyDebts.provider, "boat"),
      sql`(${piCustodyDebts.status} = 'open' or ${piCustodyDebts.evidence} ? 'reservation')`))
    .orderBy(desc(environmentLeases.acquiredAt), desc(piCustodyDebts.createdAt)).limit(1);
  if (!debt) return null;
  // Older versions could have already established another machine. Only that exact successor can proceed.
  // A released successor must still reserve its own cold proof; this exception never authorizes allocation.
  const [successor] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, input.companyId)))
    .where(and(scope, sql`${environmentLeases.providerLeaseId} <> ${debt.box}`,
      sql`${environmentLeases.acquiredAt} > (select prior.acquired_at from environment_leases prior where prior.id = ${debt.leaseId})`,
      sql`${heartbeatRuns.agentId} = ${input.agentId} and ${environmentLeases.issueId} is not distinct from ${input.issueId}::uuid`,
      sql`(${environmentLeases.status} in ('retained', 'released') or (${environmentLeases.status} = 'active' and ${heartbeatRuns.status} = 'running'
        and ${heartbeatRuns.id} = ${input.heartbeatRunId ?? null}::uuid))`, sql`not ${piCustodyHeldSql()}`))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id)).limit(1);
  if (!successor) throw piCustodyPending(debt.epoch);
  return { epoch: debt.epoch, successorId: successor.id };
}

export async function piWaitStillOpen(db: Db, companyId: string, epoch: unknown) {
  if (!uuid(epoch)) return true;
  const [row] = await db.select({ status: piCustodyDebts.status, reserved: sql<boolean>`${piCustodyDebts.evidence} ? 'reservation'` })
    .from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, companyId), eq(piCustodyDebts.epoch, epoch)));
  return !row || row.status === "open" || row.reserved;
}

/** A parked wake names the epoch which blocked it. If that epoch just cleared, the queue will admit the wake
 * on its next claim. Only an actual unresolved workspace hold needs a second, independent decision. */
export async function waitForPiCustody(db: Db, box: Resource): Promise<never> {
  const debt = await db.transaction(async tx => {
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, box.companyId),
      eq(environmentLeases.provider, box.provider!), eq(environmentLeases.providerLeaseId, box.providerLeaseId!)))
      .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id)).limit(1).for("update");
    const debts = await lockPiBox(tx as unknown as Db, box);
    const open = debts.find(d => d.status === "open");
    if (open) return open;
    if (!lease) throw new PiHandoffChanged(box);
    const unclean = debts.some(d => d.evidence.unquiesced_at_stop);
    if (!unclean && debts[0]) return debts[0];
    // A retention waiver never authorizes a later same-machine restart. That new request needs its own
    // visible wait, not a plain conflict or a claim loop on the already waived epoch.
    const facts = await piBoxFacts(tx as unknown as Db, lease);
    const [created] = await tx.insert(piCustodyDebts).values({ companyId: lease.companyId, provider: lease.provider!,
      providerLeaseId: lease.providerLeaseId!, leaseId: lease.id, evidence: { ...facts, manual: true,
        ...(unclean ? { unquiesced_at_stop: true, reason: "custody_workspace_frozen_copy_required" } : { reason: "custody_owner_changed" }) } }).returning();
    await notifyEnvironmentCleanup(tx, { companyId: lease.companyId, leaseId: lease.id });
    return created!;
  });
  throw new PiCustodyPending(debt.epoch, debt.evidence.unquiesced_at_stop
    ? "Workspace kept after an unclean stop; recovery needs a frozen copy. An administrator can waive retention, not resume this machine."
    : undefined);
}

/** Return the dispatch restriction from the transaction that wrote the token. A later stop may revoke the
 * handoff, but cannot turn a live-only request into a non-Pi exemption by removing the token. */
export async function reservePiResume(db: Db, lease: Identity) {
  const decision = await decideForLease(db, lease, { reserve: randomUUID() });
  if (decision === "held") return waitForPiCustody(db, lease);
  return decision === "clear" ? undefined : decision;
}

/** A rejected live-only call never starts the disk. Keep the exact generation and wake the worker. No caller
 * metadata can create or complete a reservation. Silence on the wire is not evidence of a safe cold start. */
export async function refusePiResume(db: Db, reservation: PiResume, reason = "box_not_live"): Promise<never> {
  await db.transaction(async tx => {
    const [held] = await tx.update(piCustodyDebts).set({ updatedAt: new Date(), dueAt: new Date(),
      evidence: sql`(${piCustodyDebts.evidence} - 'provisional' - 'reservation') || ${JSON.stringify({ reason })}::jsonb` })
      .where(and(eq(piCustodyDebts.epoch, reservation.epoch), eq(piCustodyDebts.status, "open"),
        sql`${piCustodyDebts.evidence}->>'reservation' = ${reservation.token}`)).returning();
    if (held) await notifyEnvironmentCleanup(tx, { companyId: held.companyId, leaseId: held.leaseId });
  });
  throw piCustodyPending(reservation.epoch);
}

/** A validated start embargo is positive non-dispatch evidence. A lost reply or a dead controller is not:
 * retire the old pin and re-stop/re-prove under a different job id. Never ask History to replay the old result. */
export async function settlePiResumeFailure(db: Db, leaseId: string, reservation: PiResume, noSend: boolean) {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [lease] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)).for("update");
    const [reserved] = await tx.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.leaseId, leaseId),
      eq(piCustodyDebts.epoch, reservation.epoch), eq(piCustodyDebts.status, "open"),
      sql`${piCustodyDebts.evidence}->>'reservation' = ${reservation.token}`));
    if (!reserved) return null;
    const debts = await lockPiBox(tx, reserved);
    const latest = debts[0];
    if (latest?.epoch !== reserved.epoch || latest.evidence.reservation !== reservation.token) return null;
    const { reservation: _token, priorStatus, provisional, attempt: _attempt, ...history } = latest.evidence;
    await tx.update(piCustodyDebts).set({ status: priorStatus === "waived" ? "waived" : "covered", dueAt: null,
      evidence: { ...history, ...(!noSend || provisional ? { consumed: true } : {}) }, updatedAt: new Date() })
      .where(eq(piCustodyDebts.epoch, reserved.epoch));
    const { companyId, provider, providerLeaseId } = reserved;
    await notifyEnvironmentCleanup(tx, { companyId, leaseId });
    if (noSend) return null;
    const matched = lease && lease.companyId === companyId && lease.provider === provider && lease.providerLeaseId === providerLeaseId;
    const facts = matched ? await piBoxFacts(tx, lease) : { unknown: true, runs: [], runIds: [] };
    const [next] = await tx.insert(piCustodyDebts).values({ companyId, provider, providerLeaseId, leaseId,
      evidence: { ...facts, ...pendingRetirement(latest, lease), reason: "custody_resume_unconfirmed", uncertainResume: true } }).returning();
    return next!.epoch;
  });
}

// A lifecycle resume has no handoff CAS. The reservation blocks other use throughout the RPC; the existing
// export/repair marker continues to own the sandbox and the next stop must open an independent epoch.
export async function consumeLifecyclePin(db: Db, lease: Identity, reservation?: string) {
  if (!reservation) return;
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [row] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, lease.id),
      eq(environmentLeases.companyId, lease.companyId))).for("update");
    if (!row || row.heartbeatRunId !== lease.heartbeatRunId || row.providerLeaseId !== lease.providerLeaseId) throw new PiHandoffChanged(lease);
    await checkPiAcquisition(tx, row, row.id, reservation);
  }).catch(error => { if (error instanceof PiHandoffChanged) return waitForPiCustody(db, error.box); throw error; });
}

export async function checkPiAcquisition(tx: Db, box: Resource, predecessor?: string | null, reservation?: string) {
  if (!isBoatBox(box)) return;
  const rows = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, box.companyId),
    eq(environmentLeases.provider, box.provider!), eq(environmentLeases.providerLeaseId, box.providerLeaseId!)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id)).limit(1).for("update");
  const debts = await lockPiBox(tx, box), latest = debts[0];
  const open = debts.find(d => d.status === "open" && (!reservation || d !== latest || d.leaseId !== predecessor ||
    d.evidence.reservation !== reservation));
  if (open) throw piCustodyPending(open.epoch);
  if (latest?.evidence.unquiesced_at_stop || (predecessor && predecessor !== rows[0]?.id) ||
      (reservation && latest?.evidence.reservation !== reservation)) throw new PiHandoffChanged(box);
  if (reservation && latest?.evidence.reservation === reservation) {
    const { reservation: _used, provisional: _live, priorStatus, ...history } = latest.evidence;
    await tx.update(piCustodyDebts).set({ status: priorStatus === "waived" ? "waived" : "covered", dueAt: null,
      evidence: { ...history, consumed: true }, updatedAt: new Date() }).where(eq(piCustodyDebts.epoch, latest.epoch));
    await notifyQueuedRunDispatch(tx, { companyId: box.companyId });
  } else if (rows[0] && (!predecessor || rows[0].status !== "active" && rows[0].status !== "retained")) {
    const facts = await piBoxFacts(tx, rows[0]);
    if (facts.unknown || facts.runs.length) throw new PiHandoffChanged(box);
  }
}

/** Boat commands can start an archived machine. Never issue one for a predecessor or stopped generation. */
export async function assertPiCommandOwner(db: Db, selected: Identity) {
  if (!isBoatBox(selected)) return;
  const [owner] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.id, selected.id), eq(environmentLeases.companyId, selected.companyId),
    eq(environmentLeases.provider, selected.provider!), eq(environmentLeases.providerLeaseId, selected.providerLeaseId!),
    sql`${environmentLeases.heartbeatRunId} is not distinct from ${selected.heartbeatRunId}`,
    sql`not ${piCustodyHeldSql()}`,
    sql`(${environmentLeases.status} in ('active', 'retained') or ${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'sandboxStopAndRetain'])`,
    sql`coalesce(${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}', '') <> 'stopped'`));
  // A late command from an old session is not a person's request for a handoff. Never mutate the successor.
  if (!owner) throw new HttpError(409, "The command no longer owns a live sandbox lease.");
}

/** The route checks instance administration. A waiver names one epoch, not a lease or future generations. */
export async function waivePiCustody(db: Db, epoch: string, actorId: string, approval: string, companyId: string) {
  if (!uuid(companyId) || !uuid(epoch) || !actorId || !/^[A-Za-z0-9._:-]{1,128}$/.test(approval)) return false;
  const publications: ActivityPublication[] = [];
  const changed = await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const now = new Date();
    const [row] = await tx.update(piCustodyDebts).set({ status: "waived", dueAt: null, updatedAt: now,
      evidence: sql`(${piCustodyDebts.evidence} - 'reservation') || ${JSON.stringify({ waiver: { actorId, approval, at: now.toISOString() } })}::jsonb` })
      .where(and(eq(piCustodyDebts.companyId, companyId), eq(piCustodyDebts.epoch, epoch), eq(piCustodyDebts.status, "open"))).returning();
    if (!row) return false;
    // The debt (including the administrator's decision) outlives its company; the activity log has a company FK.
    const [company] = await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, row.companyId)).for("key share");
    if (company) await logActivity(tx, { companyId: row.companyId, actorType: "user", actorId,
      action: "environment_custody.waived", entityType: "environment_custody", entityId: epoch,
      details: { leaseId: row.leaseId, approval } }, publications);
    await notifyEnvironmentCleanup(tx, { companyId: row.companyId, leaseId: row.leaseId });
    await notifyQueuedRunDispatch(tx, { companyId: row.companyId });
    return true;
  });
  for (const publication of publications) publishActivity(publication);
  return changed;
}
