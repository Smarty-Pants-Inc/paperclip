import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { and, asc, eq, lte, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, piCustodyDebts, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { notifyQueuedRunDispatch } from "./run-dispatch-notifications.js";
import { isBoatBox, lockPiBox, piBoxFacts, settlePiResumeFailure, type CustodyDebt } from "./pi-custody-debts.js";
import { NATIVE_RUNNER_EXIT_UNVERIFIED_ERROR_CODE } from "./native-runtime/native-runner-ownership.js";
import { prepareHistoricalSandboxStopVerification, prepareUnconfirmedSourceSandboxStop } from "./sandbox-stop-and-retain.js";

type Fields = Record<string, unknown>;
const object = (value: unknown): Fields => value && typeof value === "object" && !Array.isArray(value) ? value as Fields : {};
const token = (v: unknown): v is string => typeof v === "string" && /^[\x21-\x7e]{1,1024}$/.test(v);
const sha = (v: unknown): v is string => typeof v === "string" && /^[a-f0-9]{64}$/.test(v);
const uuid = (v: unknown): v is string => typeof v === "string" && /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(v);
const size = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0;
const minute = 60_000;
const day = 24 * 60 * minute;
const retryPolicy = { activeBudget: day, initial: 5 * minute, maximum: 60 * minute, slow: day, escalation: 7 * day };
// Never forward arbitrary remote text to the log, even when it happens to look like a code.
const historyReasons = new Set([
  "custody_beyond_eof", "custody_prefix_conflict", "custody_pin_changed", "custody_snapshot_unbound", "custody_stop_unconfirmed",
  "custody_archive_conflict", "custody_receipt_mismatch", "custody_no_archive_evidence", "custody_unbound_stream",
  "custody_stream_missing", "custody_parent_missing", "custody_layout_conflict", "custody_directory_unavailable",
  "custody_named_child_missing", "custody_inventory_bound", "custody_file_bound", "custody_box_bound", "custody_child_ambiguous",
  "boat_access_denied", "boat_read_failed", "boat_reply_invalid", "boat_unreachable", "import_proof_mismatch", "import_store_failed",
]);
const invalid = (): never => { throw new Error("custody_evidence_invalid"); };
const bindings = (row: CustodyDebt) => ({ companyId: row.companyId, box: row.providerLeaseId, leaseId: row.leaseId, generation: row.epoch });
const jobId = (row: CustodyDebt) => createHash("sha256").update(JSON.stringify(Object.values(bindings(row)))).digest("hex");

// Only allow-listed evidence crosses the boundary. Do not persist response bodies, names, URLs, headers or thrown text.
function pinOf(row: CustodyDebt, value: unknown) {
  const { sandboxId, snapshotId, generation, completedAt, stoppedAt, stopOperationId, requestedAt } = object(value);
  if (sandboxId !== row.providerLeaseId || stopOperationId !== row.evidence.stopOperationId || !token(snapshotId) ||
      !size(generation) || typeof requestedAt !== "string" || typeof completedAt !== "string" || typeof stoppedAt !== "string" ||
      !(Date.parse(String(row.evidence.acquiredAt)) <= Date.parse(requestedAt) && Date.parse(requestedAt) <= Date.parse(completedAt)
        && Date.parse(completedAt) <= Date.parse(stoppedAt))) return invalid();
  // A provider-linked save can still belong to an older turn. Reject it before the worker echoes a pin for file access.
  const runs = row.evidence.runs;
  if (!Array.isArray(runs) || runs.some(run => run.lastTurnAt != null &&
      !(Date.parse(run.lastTurnAt) <= Date.parse(completedAt)))) return invalid();
  return { sandboxId, snapshotId, generation, completedAt, stoppedAt, stopOperationId, requestedAt };
}

// Only validated, bound identifiers and digests may enter a notice. Never display the service response.
class ConflictingPrefix extends Error {
  constructor(readonly sessionId: string, readonly offset: number, first: string, second: string) {
    super("custody_conflicting_prefix");
    this.hashes = [first, second].sort();
  }
  readonly hashes: string[];
}

function sessionsOf(row: CustodyDebt, value: unknown) {
  if (!Array.isArray(value) || !value.length || value.length > 256) return invalid();
  const runs = row.evidence.runs as Array<{ agentId: string; sessionIds: string[]; runId: string }>;
  const ids = new Set<string>();
  const sessions = value.map(raw => {
    const { sessionId, agentId, end, bytes, throughSha256, sha256, archiveVersionId, payloadVersionId, receiptVersionId,
      conflict, reservations, unreferenced } = object(raw);
    if (!uuid(sessionId) || ids.has(sessionId) || !runs.some(r => r.agentId === agentId) || !size(end) || !size(bytes) ||
        !bytes || bytes < end || !sha(throughSha256) || !sha(sha256) || conflict || end > 0 && !token(archiveVersionId) ||
        !Array.isArray(reservations)) return invalid();
    ids.add(sessionId);
    // For a given session, a prefix has exactly one digest, including cuts shorter than the final snapshot.
    const prefixes = new Map([[0, createHash("sha256").digest("hex")], [bytes, sha256]]);
    const remember = (offset: number, hash: string) => {
      const prior = prefixes.get(offset);
      if (prior && prior !== hash) throw new ConflictingPrefix(sessionId, offset, prior, hash);
      prefixes.set(offset, hash);
    };
    remember(end, throughSha256);
    const imported = bytes > end || unreferenced === true;
    if (imported && (!token(receiptVersionId) || !token(payloadVersionId))) return invalid();
    return { sessionId, agentId, bytes, end, throughSha256, sha256, ...(end ? { archiveVersionId } : {}),
      ...(imported ? { receiptVersionId, payloadVersionId } : {}), ...(unreferenced === true ? { unreferenced: true } : {}),
      reservations: reservations.map(item => {
        const cut = object(item);
        if (!runs.some(r => r.runId === cut.runId && r.agentId === agentId) || !size(cut.part) || !cut.part ||
          !size(cut.end) || cut.end > bytes || !sha(cut.throughSha256)) return invalid();
        remember(cut.end, cut.throughSha256);
        return { runId: cut.runId, part: cut.part, end: cut.end, throughSha256: cut.throughSha256 };
      }) };
  });
  for (const run of runs) if (!sessions.some(s => s.agentId === run.agentId) ||
    run.sessionIds.some(id => !sessions.some(s => s.sessionId === id && s.agentId === run.agentId))) return invalid();
  return sessions;
}

type Outcome = { patch: Fields; covered?: boolean; waitMs?: number };
const held = (reason: string): Outcome => ({ patch: { reason, submitted: false }, waitMs: 5 * minute });

async function askHistory(row: CustodyDebt): Promise<Outcome> {
  const { runs, runIds, acquiredAt, stopOperationId, dispatchedAt, pin, submitted, unknown, unquiesced_at_stop } = row.evidence;
  if (!isBoatBox(row)) return held("custody_provider_unsupported");
  if (row.evidence.stopFailure && !stopOperationId) return held("custody_stop_failed");
  if (row.evidence.manual) return held(row.evidence.unquiesced_at_stop ? "custody_workspace_frozen_copy_required" : "custody_owner_changed");
  if (row.evidence.reservation) return held("custody_resume_unconfirmed");
  if (!stopOperationId || !dispatchedAt) return held("custody_missing_stop");
  if (unknown || !Array.isArray(runs) || !runs.length) return held("custody_unknown_binding");
  const configured = process.env.PAPERCLIP_PI_CUSTODY_URL;
  const { kid, key } = object(object(JSON.parse(process.env.PAPERCLIP_PI_CUSTODY_KEYS ?? "{}"))[row.companyId]);
  if (!configured || !token(kid) || !token(key)) return held("custody_not_configured");
  const url = new URL(configured);
  if (url.pathname !== "/v1/pi-custody" || url.search || url.hash || url.username || url.password ||
    !(url.protocol === "https:" || url.protocol === "http:" && ["127.0.0.1", "[::1]"].includes(url.hostname))) return held("custody_not_configured");
  const debtId = jobId(row), headers = { authorization: `Bearer ${kid}.${key}`, "content-type": "application/json" };
  const scope = bindings(row);
  const signal = AbortSignal.timeout(10_000);
  if (!submitted) {
    const body = JSON.stringify({ ...scope, acquiredAt, runIds, stopOperationId, dispatchedAt, pin,
      runs: runs.map(run => ({ ...run, supervisionUnconfirmed: unquiesced_at_stop === true })) });
    const res = await fetch(url, { method: "POST", signal, headers, redirect: "error", body });
    if (res.status !== 202) { await res.body?.cancel(); return held("custody_enqueue_failed"); }
    const job = object(await res.json());
    if (job.debtId !== debtId || job.generation !== row.epoch) return invalid();
  }
  const res = await fetch(`${url}/${debtId}`, { headers, signal, redirect: "error", cache: "no-store" });
  if (res.status !== 200) { await res.body?.cancel(); return held("custody_poll_failed"); }
  const result = object(await res.json());
  if (result.debtId !== debtId || Object.entries(scope).some(([k, v]) => result[k] !== v) || !isDeepStrictEqual(runIds, result.runIds)) return invalid();
  if (result.state === "held") return held(typeof result.reason === "string" && historyReasons.has(result.reason) ? result.reason : "custody_held");
  if (result.state === "queued") return { patch: { submitted: true, reason: "custody_queued" } };
  const observed = pinOf(row, result.pin);
  if (pin && !isDeepStrictEqual(pin, observed)) return invalid();
  // A first response never carries release authority: persist the pin first, then echo it from a later claim.
  if (result.state === "pinned") return { patch: { pin: observed, submitted: false, reason: "custody_pinned" }, waitMs: 0 };
  if (!pin || result.state !== "covered" || result.covered !== true) return invalid();
  return { covered: true, patch: { sessions: sessionsOf(row, result.sessions), covered: true, reason: "snapshot-covered" } };
}

/** No network under a lease lock. The deadline on a claim can expire; the debt cannot. A worker that lost the
 * epoch, lease, run set, owner, or dispatch while waiting may not publish even a valid History response. */
type Inspect = (row: CustodyDebt) => Promise<{ providerLeaseId?: string | null; state: string } | undefined>;
async function processDebt(db: Db, row: CustodyDebt, inspect?: Inspect) {
  const attempt = randomUUID();
  const [claimed] = await db.update(piCustodyDebts).set({ dueAt: new Date(Date.now() + minute), updatedAt: new Date(),
    evidence: sql`${piCustodyDebts.evidence} || ${JSON.stringify({ attempt })}::jsonb` })
    .where(and(eq(piCustodyDebts.epoch, row.epoch), eq(piCustodyDebts.status, "open"), lte(piCustodyDebts.dueAt, new Date()))).returning();
  if (!claimed) return;
  const provisional = isBoatBox(claimed) && claimed.evidence.provisional === true;
  if (isBoatBox(claimed) && !provisional && typeof claimed.evidence.reservation === "string") {
    await settlePiResumeFailure(db, claimed.leaseId, { epoch: claimed.epoch, token: claimed.evidence.reservation, requireLive: false }, false);
    return;
  }
  const observation = provisional && inspect ? await inspect(claimed).catch(() => undefined) : undefined;
  const outcome = provisional ? held("box_not_live") : await askHistory(claimed).catch(error => {
    if (!(error instanceof ConflictingPrefix)) return held("custody_verification_failed");
    const refused = held("custody_conflicting_prefix");
    refused.patch.conflict = { sessionId: error.sessionId, offset: error.offset, hashes: error.hashes };
    return refused;
  });
  let settledCovered: CustodyDebt | null = null;
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, claimed.leaseId),
      eq(environmentLeases.companyId, claimed.companyId), eq(environmentLeases.provider, claimed.provider),
      eq(environmentLeases.providerLeaseId, claimed.providerLeaseId))).for("update");
    const debts = await lockPiBox(tx, claimed), current = debts.find(d => d.epoch === claimed.epoch);
    if (!current || current.status !== "open" || !isDeepStrictEqual(current.evidence, claimed.evidence)) return;
    let next = outcome;
    if (!lease || debts[0]?.epoch !== current.epoch) next = held("custody_owner_changed");
    else if (provisional) {
      // Only a warm reservation can be abandoned on a live observation. It never grants permission to resume a
      // stopped disk. A late handoff cannot consume the marker after this worker has taken it back.
      if (observation?.state === "active" && observation.providerLeaseId === lease.providerLeaseId &&
          ["active", "retained"].includes(lease.status) && lease.acquiredAt.toISOString() === claimed.evidence.acquiredAt &&
          !lease.metadata?.remoteExecutionTermination && !lease.metadata?.sandboxStopAndRetain) {
        next = { covered: true, patch: { consumed: true, reason: "live_handoff_abandoned" } };
      }
    } else if (outcome.covered || outcome.patch.pin) {
      const facts = await piBoxFacts(tx, lease);
      if (facts.unknown || facts.acquiredAt !== claimed.evidence.acquiredAt || !isDeepStrictEqual(facts.runs, claimed.evidence.runs) ||
          !["released", "pending_cleanup", "failed", "expired"].includes(lease.status)) next = held("custody_owner_changed");
    } else if (outcome.patch.reason === "custody_missing_stop" && lease.heartbeatRunId &&
        (claimed.evidence.uncertainResume || !lease.metadata?.remoteExecutionTermination) &&
        !lease.metadata?.workspaceRecoveryCleanup && !lease.metadata?.sandboxStopAndRetain) {
      const [owner] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
      if (owner && ["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(owner.status)) {
        if (claimed.evidence.uncertainResume && lease.status === "released") await prepareHistoricalSandboxStopVerification(tx, lease);
        else await prepareUnconfirmedSourceSandboxStop(tx, lease);
      }
    }
    const { attempt: _done, ...evidence } = claimed.evidence;
    if (provisional) { delete evidence.provisional; delete evidence.reservation; }
    const now = new Date(), age = now.getTime() - current.createdAt.getTime();
    const needsPerson = !next.covered && age >= retryPolicy.activeBudget;
    const escalated = needsPerson && age >= retryPolicy.escalation;
    const failures = next.waitMs ? (size(evidence.failures) ? evidence.failures : 0) + 1 : 0;
    const delay = failures ? Math.min(retryPolicy.maximum, retryPolicy.initial * 2 ** Math.min(5, failures - 1)) : next.waitMs ?? 30_000;
    const untilPage = (escalated ? Infinity : needsPerson ? retryPolicy.escalation : retryPolicy.activeBudget) - age;
    const wait = Math.min(untilPage, needsPerson ? retryPolicy.slow : delay);
    if (lease?.heartbeatRunId && next.patch.conflict && !isDeepStrictEqual(evidence.conflict, next.patch.conflict)) {
      const { sessionId, offset, hashes } = next.patch.conflict as Pick<ConflictingPrefix, "sessionId" | "offset" | "hashes">;
      const [run] = await tx.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
      if (run) await appendHeartbeatRunEvent(tx, { companyId: lease.companyId, agentId: run.agentId, runId: lease.heartbeatRunId,
        eventType: "lifecycle", level: "warn", stream: "system",
        message: `Pi custody needs a person. Stream ${sessionId} has conflicting SHA-256 hashes at byte ${offset}: ${hashes.join(" and ")}. The sandbox stays held.` });
    }
    if (needsPerson && (!evidence.needsPerson || escalated && !evidence.escalated)) {
      const message = escalated ? "Pi custody has been open for seven days. Keep the sandbox and escalate recovery."
        : "Pi custody needs a person. Keep the sandbox and check its saved history before release.";
      logger.error({ epoch: current.epoch, reason: next.patch.reason, escalated }, message);
      if (lease?.heartbeatRunId) {
        const [run] = await tx.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
        if (run) await appendHeartbeatRunEvent(tx, { companyId: lease.companyId, agentId: run.agentId, runId: lease.heartbeatRunId,
          eventType: "lifecycle", level: "warn", stream: "system", message });
      }
    } else if (!next.covered && failures && next.patch.reason !== evidence.reason) {
      logger.warn({ epoch: current.epoch, reason: next.patch.reason }, "Pi custody remains open; do not retire the sandbox");
    }
    await tx.update(piCustodyDebts).set({ status: next.covered ? "covered" : "open", updatedAt: now,
      dueAt: next.covered ? null : new Date(now.getTime() + wait),
      evidence: { ...evidence, ...next.patch, failures, needsPerson, ...(needsPerson ? { paged: true, escalated } : {}) } })
      .where(eq(piCustodyDebts.epoch, claimed.epoch));
    if (next.covered) settledCovered = current;
    if (next.covered && lease) {
      const unreferenced = ((next.patch.sessions ?? []) as Fields[]).filter(s => s.unreferenced).length;
      if (lease.heartbeatRunId && (evidence.unquiesced_at_stop || unreferenced || evidence.stopFailure)) {
        const message = ["snapshot-covered", ...(evidence.unquiesced_at_stop ? ["possible gap after the snapshot point, size unknown"] : []),
          ...(unreferenced ? [`unreferenced child streams saved: ${unreferenced}`] : [])].join("; ");
        const [run] = await tx.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
        if (run) await appendHeartbeatRunEvent(tx, { companyId: lease.companyId, agentId: run.agentId, runId: lease.heartbeatRunId,
          eventType: "lifecycle", level: "warn", stream: "system", message });
      }
      await notifyEnvironmentCleanup(tx, { companyId: lease.companyId, leaseId: lease.id, runId: lease.heartbeatRunId ?? undefined });
      // A queued successor can belong to a different agent than the stopped predecessor.
      const queued = await tx.select({ runId: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.status, "queued"),
        sql`${heartbeatRuns.resultJson}->>'piCustodyWait' = ${current.epoch}`));
      for (const wake of queued) await notifyQueuedRunDispatch(tx, { companyId: lease.companyId, runId: wake.runId });
    }
  });
  if (settledCovered) await settleCoveredQuarantinedRuns(db, settledCovered);
}

async function settleCoveredQuarantinedRuns(db: Db, debt: CustodyDebt) {
  const runIds = Array.isArray(debt.evidence.runIds) ? debt.evidence.runIds.filter(uuid) : [];
  for (const runId of runIds) {
    await db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      const [candidate] = await tx.select({ nativeIssueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, debt.companyId))).limit(1);
      if (!candidate) return;
      const [coordinator] = await tx.select().from(nativeRunFinalizations)
        .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, debt.companyId)))
        .for("update").limit(1);
      const issueId = coordinator?.issueId ?? candidate.nativeIssueId;
      const [issue] = issueId ? await tx.select({ id: issues.id, status: issues.status }).from(issues)
        .where(and(eq(issues.id, issueId), eq(issues.companyId, debt.companyId))).for("update").limit(1) : [];
      const [run] = await tx.select().from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, debt.companyId))).for("update").limit(1);
      if (!run || run.runtimeMode !== "native" || run.status !== "running"
        || run.errorCode !== NATIVE_RUNNER_EXIT_UNVERIFIED_ERROR_CODE || run.nativePhase !== "quarantined") return;
      const [open] = await tx.select({ epoch: piCustodyDebts.epoch }).from(piCustodyDebts).where(and(
        eq(piCustodyDebts.companyId, debt.companyId), eq(piCustodyDebts.provider, debt.provider),
        eq(piCustodyDebts.providerLeaseId, debt.providerLeaseId),
        sql`(${piCustodyDebts.status} = 'open' or ${piCustodyDebts.evidence} ? 'reservation')`)).limit(1);
      if (open) return;
      const [covered] = await tx.select({ epoch: piCustodyDebts.epoch }).from(piCustodyDebts).where(and(
        eq(piCustodyDebts.epoch, debt.epoch), eq(piCustodyDebts.status, "covered"))).limit(1);
      if (!covered) return;
      const now = new Date();
      const [updatedRun] = await tx.update(heartbeatRuns).set({
        status: "failed",
        finishedAt: now,
        executionStatusDeliveryId: randomUUID(),
        nativePhase: "terminal_failure",
        nativePhaseUpdatedAt: now,
        updatedAt: now,
      }).where(and(
        eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, debt.companyId),
        eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.runtimeMode, "native"),
        eq(heartbeatRuns.errorCode, NATIVE_RUNNER_EXIT_UNVERIFIED_ERROR_CODE),
        eq(heartbeatRuns.nativePhase, "quarantined"))).returning();
      if (!updatedRun) return;
      if (coordinator) {
        await tx.update(nativeRunFinalizations).set({
          phase: "terminal_failure",
          recoveryState: "blocked",
          nextAttemptAt: null,
          failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({
            custodyCovered: true, custodyDebtEpoch: debt.epoch })}::jsonb`,
          updatedAt: now,
        }).where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, debt.companyId)));
      }
      if (issue) {
        const blocksTask = ["in_progress", "in_review"].includes(issue.status);
        await tx.update(issues).set({
          ...(blocksTask ? { status: "blocked" } : {}),
          executionRunId: sql`case when ${issues.executionRunId} = ${runId} then null else ${issues.executionRunId} end`,
          checkoutRunId: sql`case when ${issues.checkoutRunId} = ${runId} then null else ${issues.checkoutRunId} end`,
          updatedAt: now,
        }).where(and(eq(issues.id, issue.id), eq(issues.companyId, debt.companyId),
          or(eq(issues.executionRunId, runId), eq(issues.checkoutRunId, runId))));
        if (blocksTask) {
          await tx.update(issueRecoveryActions).set({
            nextAction: "custody covered; monitor lost. Pi History now covers this quarantined run's custody debt, so the run was settled and its task was blocked. Review the task and choose whether to retry or replace the run.",
            evidence: sql`coalesce(${issueRecoveryActions.evidence}, '{}'::jsonb) || ${JSON.stringify({
              custodyCovered: true, custodyDebtEpoch: debt.epoch })}::jsonb`,
            updatedAt: now,
          }).where(and(
            eq(issueRecoveryActions.companyId, debt.companyId),
            eq(issueRecoveryActions.sourceIssueId, issue.id),
            sql`${issueRecoveryActions.status} in ('active', 'escalated')`));
        }
      }
      await appendHeartbeatRunEvent(tx, { companyId: debt.companyId, agentId: run.agentId, runId,
        eventType: "lifecycle", stream: "system", level: "info",
        message: "Pi custody history coverage is complete. The quarantined run is settled and its task is unlocked." });
    });
  }
}

export async function sweepPiCustody(db: Db, inspect?: Inspect) {
  const rows = await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.status, "open"), lte(piCustodyDebts.dueAt, new Date())))
    .orderBy(asc(piCustodyDebts.dueAt), asc(piCustodyDebts.epoch)).limit(16);
  for (const row of rows) await processDebt(db, row, inspect);
}
