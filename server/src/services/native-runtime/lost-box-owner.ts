import { and, eq, gt, isNull, ne, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { nativeRunLostItsBox, withLostBoxEvidence } from "./native-session-resume.js";
import { hasBoundRemoteStopReceipt } from "../remote-execution-termination.js";
import { logger } from "../../middleware/logger.js";

/** A result-less owner whose box the product stopped, judged for ONE stamped continuation of it. Every condition is typed evidence the keep rule and the builder already use
 * (native-session-resume.ts nativeRunLostItsBox / withLostBoxEvidence: the failure's own provider code `notification_transport_failed`, the coordinator's exact_checkpoint_resume
 * verdict, every remote lease of the run carrying the bound stop receipt confirmed before the continuation, no provider-ended event, a Pi session in the checkpoint), plus:
 * the owner is a terminal failure of that same code with no result and no recovery state; the continuation carries the spent keep stamp, retries exactly this owner and
 * names its session; the person is never another person's; the owner has exactly one remote lease, and nothing else claimed that box since the owner's own lease was
 * taken: no lease of the same box, other than the owner's and this continuation's, that was created AFTER the owner's or is still ACTIVE (a reused box also carries the ended leases of the runs BEFORE the owner: those are not claims; an earlier lease that is still active means the box is in someone's hands). The three places that demand a committed result of an owner (the retained-sandbox binding, the Runner state read,
 * the prior-owner verification) all ask THIS one function, so they cannot disagree. */
export async function lostBoxOwnerAdmission(db: Db, input: { companyId: string; issueId: string; priorRunId: string; keptRunId: string }): Promise<{ admitted: true } | { admitted: false; refusedBy: string }> {
  const [owner] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, input.companyId),
    eq(nativeRunFinalizations.issueId, input.issueId), eq(nativeRunFinalizations.runId, input.priorRunId)));
  if (!owner || owner.phase !== "terminal_failure" || owner.resultId || (owner.recoveryState && owner.recoveryState !== "blocked") || owner.failureCode !== "native_provider_terminal_failed") return { admitted: false, refusedBy: "owner_not_a_resultless_provider_terminal_failure" };
  const [kept] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.keptRunId), eq(heartbeatRuns.nativeIssueId, input.issueId)));
  const [prior] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.priorRunId), eq(heartbeatRuns.nativeIssueId, input.issueId)));
  if (!kept || !prior || kept.agentId !== prior.agentId || !kept.nativeSessionId || kept.nativeSessionId !== prior.nativeSessionId || prior.status !== "failed" || prior.driverKind !== "pi_rpc") return { admitted: false, refusedBy: "runs_do_not_share_the_pi_session" };
  const context = (kept.contextSnapshot ?? {}) as Record<string, unknown>;
  if (context.keptSessionContinuation !== true || context.forceFreshSession === true || context.retryOfRunId !== prior.id) return { admitted: false, refusedBy: context.forceFreshSession === true ? "continuation_forced_fresh" : context.keptSessionContinuation !== true ? "continuation_has_no_keep_stamp" : "continuation_does_not_retry_the_owner" };
  // Never another person's: a continuation that names a person is that owner's own person's.
  if (kept.responsibleUserId !== null && kept.responsibleUserId !== prior.responsibleUserId) return { admitted: false, refusedBy: "another_persons_continuation" };
  const judged = await withLostBoxEvidence(db, prior, kept.createdAt, { keptSession: true });
  if (!judged || !nativeRunLostItsBox(judged)) return { admitted: false, refusedBy: "no_lost_box_evidence_no_confirmed_stop_receipt_on_the_owners_leases" };
  const leases = await db.select({ provider: environmentLeases.provider, providerLeaseId: environmentLeases.providerLeaseId, createdAt: environmentLeases.createdAt }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.priorRunId)));
  const box = leases.length === 1 ? leases[0]! : null;
  if (!box || !box.provider || !box.providerLeaseId || box.provider === "local") return { admitted: false, refusedBy: "owner_has_not_exactly_one_remote_lease" };
  const [claimed] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.provider, box.provider), eq(environmentLeases.providerLeaseId, box.providerLeaseId), or(gt(environmentLeases.createdAt, box.createdAt), eq(environmentLeases.status, "active")),
    or(isNull(environmentLeases.heartbeatRunId), and(ne(environmentLeases.heartbeatRunId, input.priorRunId), ne(environmentLeases.heartbeatRunId, input.keptRunId))))).limit(1);
  return claimed ? { admitted: false, refusedBy: "another_run_claimed_the_box_since_the_owner" } : { admitted: true };
}

/** The yes/no of the same predicate (every demand for the admission asks THIS, so they cannot disagree). */
export async function lostBoxOwnerAdmitted(db: Db, input: { companyId: string; issueId: string; priorRunId: string; keptRunId: string }): Promise<boolean> {
  return (await lostBoxOwnerAdmission(db, input)).admitted;
}

/** A cheap look at the continuation's own row: it carries the keep stamp, retries a run, and is not forced fresh. Only such a run can be admitted as the settler of a stopped
 * box's owner (the full predicate is `lostBoxOwnerAdmitted`); anything else needs nothing kept ahead of time. */
export async function isKeptContinuationCandidate(db: Db, input: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const rows: unknown = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.nativeIssueId, input.issueId)));
  // A database that answers is an array of rows; a failure to answer throws (it is never suppressed). An answer that is not a rowset is no row.
  const row = Array.isArray(rows) ? rows[0] as { context?: unknown } | undefined : undefined;
  const context = (row?.context ?? {}) as Record<string, unknown>;
  return context.keptSessionContinuation === true && context.forceFreshSession !== true && typeof context.retryOfRunId === "string" && context.retryOfRunId.length > 0;
}

/**
 * The settle's one attempt per owner, shared across servers: a small record on the owner's ended lease row (`lostBoxCustody`): who claimed it, and the state it reached, in order
 * claimed -> copied -> dispatch_intent -> dispatch_consumed -> saved (the intent is committed BEFORE the external launch and the consumed state after it, so nothing between can fall back to copied). Every move is a compare-and-set in the database, so a second settler, on another server with another local root, finds the claim
 * (or the consumed dispatch) and settles nothing. The local attempt file stays the same root's own check.
 */
export type LostBoxClaimState = "claimed" | "copied" | "dispatch_intent" | "dispatch_consumed" | "saved" | "abandoned";
type ClaimDb = Pick<Db, "update" | "select">;

export async function claimLostBoxCustody(db: ClaimDb, input: { companyId: string; leaseId: string; settlerRunId: string; now?: Date }): Promise<boolean> {
  const rows = await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || jsonb_build_object('lostBoxCustody',
    jsonb_build_object('claimedBy', ${input.settlerRunId}::text, 'state', 'claimed', 'at', ${(input.now ?? new Date()).toISOString()}::text))` })
    .where(and(eq(environmentLeases.id, input.leaseId), eq(environmentLeases.companyId, input.companyId),
      sql`NOT jsonb_exists(coalesce(${environmentLeases.metadata}, '{}'::jsonb), 'lostBoxCustody')`)).returning({ id: environmentLeases.id });
  return rows.length === 1;
}

/** One move of the claim: only by its claimant, only from the named state; `extra` fields are added to the record. False when the claim is not exactly there. */
export async function advanceLostBoxClaim(db: ClaimDb, input: { companyId: string; leaseId: string; settlerRunId: string; from: LostBoxClaimState; to: LostBoxClaimState;
  extra?: Record<string, unknown>; now?: Date }): Promise<boolean> {
  const rows = await db.update(environmentLeases).set({ metadata: sql`jsonb_set(coalesce(${environmentLeases.metadata}, '{}'::jsonb), '{lostBoxCustody}',
    (${environmentLeases.metadata}->'lostBoxCustody') || ${JSON.stringify({ ...(input.extra ?? {}), state: input.to, at: (input.now ?? new Date()).toISOString() })}::jsonb)` })
    .where(and(eq(environmentLeases.id, input.leaseId), eq(environmentLeases.companyId, input.companyId),
      sql`${environmentLeases.metadata}->'lostBoxCustody'->>'claimedBy' = ${input.settlerRunId}`, sql`${environmentLeases.metadata}->'lostBoxCustody'->>'state' = ${input.from}`))
    .returning({ id: environmentLeases.id });
  return rows.length === 1;
}

/** The claim on an owner's lease row, as it stands. */
export async function readLostBoxClaim(db: ClaimDb, input: { companyId: string; leaseId: string }): Promise<{ claimedBy: string | null; state: LostBoxClaimState | null }> {
  const [row] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(eq(environmentLeases.id, input.leaseId), eq(environmentLeases.companyId, input.companyId)));
  const claim = (row?.metadata as { lostBoxCustody?: { claimedBy?: unknown; state?: unknown } } | null)?.lostBoxCustody;
  return { claimedBy: typeof claim?.claimedBy === "string" ? claim.claimedBy : null,
    state: ["claimed", "copied", "dispatch_intent", "dispatch_consumed", "saved", "abandoned"].includes(String(claim?.state)) ? claim!.state as LostBoxClaimState : null };
}

/**
 * The settle's failure, recorded on the claim of the run that attempted it (its code and the time), for a settle that was dispatched (the intent committed or the launch recorded) and
 * did not reach its saved state. Written by the one place that sees the failure of the attempt; it decides nothing by itself: it is half of the proof that lets the hold end
 * (see lostBoxSettleIncomplete). Returns the number of claims it was written on.
 */
export async function recordLostBoxSettleFailure(db: ClaimDb, input: { companyId: string; runId: string; code: string; now?: Date }): Promise<number> {
  const [run] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const context = (run?.context ?? {}) as Record<string, unknown>;
  if (context.keptSessionContinuation !== true || typeof context.retryOfRunId !== "string") return 0;
  const rows = await db.update(environmentLeases).set({ metadata: sql`jsonb_set(coalesce(${environmentLeases.metadata}, '{}'::jsonb), '{lostBoxCustody}',
    (${environmentLeases.metadata}->'lostBoxCustody') || ${JSON.stringify({ settleFailure: { code: input.code.slice(0, 300), at: (input.now ?? new Date()).toISOString() } })}::jsonb)` })
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, context.retryOfRunId),
      sql`${environmentLeases.metadata}->'lostBoxCustody'->>'claimedBy' = ${input.runId}`,
      sql`${environmentLeases.metadata}->'lostBoxCustody'->>'state' in ('dispatch_intent', 'dispatch_consumed')`)).returning({ id: environmentLeases.id });
  return rows.length;
}

/**
 * True when an attempt recorded its intent to launch the settle's relaunch (the launch may have happened) or launched it, and never saved: the box may be half settled, and nothing may go
 * on as if the original were untouched. It stops holding in ONE case, with a recorded reason: the settle's own failure was recorded AND the product re-stopped the settler's lease on the
 * same box AFTER that failure (a bound stop receipt confirmed later than the failure): the settle-only Runner admits no business turn, nothing is running any more, and the original is kept
 * in custody, so the ordinary recovery may run on the box as it stands. Never a rollback to 'copied': the one try stays spent.
 */
export async function lostBoxSettleIncomplete(db: ClaimDb, input: { companyId: string; ownerRunId: string }): Promise<boolean> {
  const rows = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.ownerRunId)));
  let holding = false;
  for (const row of rows) {
    const claim = (row.metadata as { lostBoxCustody?: { state?: unknown; claimedBy?: unknown; settleFailure?: { at?: unknown } } } | null)?.lostBoxCustody;
    if (!claim || !["dispatch_intent", "dispatch_consumed"].includes(String(claim.state))) continue;
    const failedAt = Date.parse(String(claim.settleFailure?.at));
    if (typeof claim.claimedBy === "string" && Number.isFinite(failedAt) && row.provider && row.providerLeaseId) {
      const settlers = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, claim.claimedBy),
        eq(environmentLeases.provider, row.provider), eq(environmentLeases.providerLeaseId, row.providerLeaseId)));
      const restopped = settlers.map(lease => hasBoundRemoteStopReceipt(lease) ? Date.parse(String((lease.metadata as { remoteExecutionTermination?: { confirmedAt?: unknown } }).remoteExecutionTermination?.confirmedAt)) : Number.NaN)
        .filter(at => Number.isFinite(at) && at > failedAt);
      if (restopped.length > 0) {
        const released = await db.update(environmentLeases).set({ metadata: sql`jsonb_set(coalesce(${environmentLeases.metadata}, '{}'::jsonb), '{lostBoxCustody}',
          (${environmentLeases.metadata}->'lostBoxCustody') || ${JSON.stringify({ state: "abandoned", releasedBy: "settle_failed_box_restopped", at: new Date().toISOString(),
            restoppedAt: new Date(Math.max(...restopped)).toISOString() })}::jsonb)` })
          .where(and(eq(environmentLeases.id, row.id), sql`${environmentLeases.metadata}->'lostBoxCustody'->>'state' in ('dispatch_intent', 'dispatch_consumed')`)).returning({ id: environmentLeases.id });
        if (released.length > 0) continue;
      }
    }
    holding = true;
    // A held settle must not be silent: the task's next start fails visibly, and this line names it for whoever watches the log (a task woken only by agents or the system has no person pressing Retry).
    logger.error({ ownerRunId: input.ownerRunId, companyId: input.companyId, claimedBy: claim.claimedBy, state: claim.state, settleFailureRecorded: claim.settleFailure !== undefined },
      "a stopped box's settle is held: no run of this task starts until a person releases it (the original is kept in custody)");
  }
  return holding;
}

/**
 * The way out of the hold: a dispatched settle that never saved holds every new run of the session until a person has looked at the thread. This is the one recorded release (who,
 * when), only from dispatch_intent or dispatch_consumed; the kept original stays where it is. Returns false when the owner has no such attempt.
 */
export async function abandonLostBoxSettle(db: ClaimDb, input: { companyId: string; ownerRunId: string; releasedBy: string; now?: Date }): Promise<boolean> {
  const rows = await db.update(environmentLeases).set({ metadata: sql`jsonb_set(coalesce(${environmentLeases.metadata}, '{}'::jsonb), '{lostBoxCustody}',
    (${environmentLeases.metadata}->'lostBoxCustody') || ${JSON.stringify({ state: "abandoned", releasedBy: input.releasedBy, at: (input.now ?? new Date()).toISOString() })}::jsonb)` })
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.ownerRunId),
      sql`${environmentLeases.metadata}->'lostBoxCustody'->>'state' in ('dispatch_intent', 'dispatch_consumed')`)).returning({ id: environmentLeases.id });
  return rows.length >= 1;
}
