import { and, eq, gt, isNull, ne, or } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { nativeRunLostItsBox, withLostBoxEvidence } from "./native-session-resume.js";

/** A result-less owner whose box the product stopped, judged for ONE stamped continuation of it. Every condition is typed evidence the keep rule and the builder already use
 * (native-session-resume.ts nativeRunLostItsBox / withLostBoxEvidence: the failure's own provider code `notification_transport_failed`, the coordinator's exact_checkpoint_resume
 * verdict, every remote lease of the run carrying the bound stop receipt confirmed before the continuation, no provider-ended event, a Pi session in the checkpoint), plus:
 * the owner is a terminal failure of that same code with no result and no recovery state; the continuation carries the spent keep stamp, retries exactly this owner and
 * names its session; the person is never another person's; the owner has exactly one remote lease, and nothing else claimed that box since the owner's own lease was
 * taken: no lease of the same box, other than the owner's and this continuation's, that was created AFTER the owner's or is still ACTIVE (a reused box also carries the ended leases of the runs BEFORE the owner: those are not claims; an earlier lease that is still active means the box is in someone's hands). The three places that demand a committed result of an owner (the retained-sandbox binding, the Runner state read,
 * the prior-owner verification) all ask THIS one function, so they cannot disagree. */
export async function lostBoxOwnerAdmitted(db: Db, input: { companyId: string; issueId: string; priorRunId: string; keptRunId: string }): Promise<boolean> {
  const [owner] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, input.companyId),
    eq(nativeRunFinalizations.issueId, input.issueId), eq(nativeRunFinalizations.runId, input.priorRunId)));
  if (!owner || owner.phase !== "terminal_failure" || owner.resultId || (owner.recoveryState && owner.recoveryState !== "blocked") || owner.failureCode !== "native_provider_terminal_failed") return false;
  const [kept] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.keptRunId), eq(heartbeatRuns.nativeIssueId, input.issueId)));
  const [prior] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.priorRunId), eq(heartbeatRuns.nativeIssueId, input.issueId)));
  if (!kept || !prior || kept.agentId !== prior.agentId || !kept.nativeSessionId || kept.nativeSessionId !== prior.nativeSessionId || prior.status !== "failed" || prior.driverKind !== "pi_rpc") return false;
  const context = (kept.contextSnapshot ?? {}) as Record<string, unknown>;
  if (context.keptSessionContinuation !== true || context.forceFreshSession === true || context.retryOfRunId !== prior.id) return false;
  // Never another person's: a continuation that names a person is that owner's own person's.
  if (kept.responsibleUserId !== null && kept.responsibleUserId !== prior.responsibleUserId) return false;
  const judged = await withLostBoxEvidence(db, prior, kept.createdAt, { keptSession: true });
  if (!judged || !nativeRunLostItsBox(judged)) return false;
  const leases = await db.select({ provider: environmentLeases.provider, providerLeaseId: environmentLeases.providerLeaseId, createdAt: environmentLeases.createdAt }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.priorRunId)));
  const box = leases.length === 1 ? leases[0]! : null;
  if (!box || !box.provider || !box.providerLeaseId || box.provider === "local") return false;
  const [claimed] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.provider, box.provider), eq(environmentLeases.providerLeaseId, box.providerLeaseId), or(gt(environmentLeases.createdAt, box.createdAt), eq(environmentLeases.status, "active")),
    or(isNull(environmentLeases.heartbeatRunId), and(ne(environmentLeases.heartbeatRunId, input.priorRunId), ne(environmentLeases.heartbeatRunId, input.keptRunId))))).limit(1);
  return !claimed;
}

/** A cheap look at the continuation's own row: it carries the keep stamp, retries a run, and is not forced fresh. Only such a run can be admitted as the settler of a stopped
 * box's owner (the full predicate is `lostBoxOwnerAdmitted`); anything else needs nothing kept ahead of time. */
export async function isKeptContinuationCandidate(db: Db, input: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const [row] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.nativeIssueId, input.issueId)));
  const context = (row?.context ?? {}) as Record<string, unknown>;
  return context.keptSessionContinuation === true && context.forceFreshSession !== true && typeof context.retryOfRunId === "string" && context.retryOfRunId.length > 0;
}
