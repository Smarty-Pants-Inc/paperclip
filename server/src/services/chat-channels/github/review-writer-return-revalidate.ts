import { and, desc, eq, sql } from "drizzle-orm";
import {
  agentWakeupRequests, agents, chatActions, heartbeatRuns, issueRecoveryActions, chatEndpointResources, chatEndpoints, chatGitHubReviews, companies, issueWorkProducts, issues, type Db,
} from "@paperclipai/db";
import type { GitHubReviewAssessment } from "@paperclipai/shared";
import { authorizationService } from "../../authorization.js";
import {
  githubReviewReturnAuthority, githubReviewReturnAuthorityChange, githubReviewReturnAuthorityUsable,
} from "../../chat-github-client.js";
import { githubChatReviewService, readReturnOrder } from "../../chat-github-reviews.js";
import { failureOwnsBlock } from "../../fresh-continuation-eligibility.js";
import { personOwnedRunFailure } from "../../fresh-continuation-fallback.js";
import { resolveRegisteredPullRequestWriter, type RegisteredWriter } from "./review-writer-owner.js";
import {
  REVIEW_RETURN_MAX_ATTEMPTS, REVIEW_RETURN_TASK_STATUSES, isReviewReturnOpen, lockReviewReturn, reviewReturnWakeKey, tagReviewReturn,
  type ReviewReturnPhase,
  type ReviewReturnDecision, type ReviewReturnRow,
} from "./review-writer-return.js";

/**
 * One check, four gates: the worker's database preflight, heartbeat admission,
 * the queued run's claim and the seal just before `turn.start`. The same
 * function re-checks authority, order, owner and recipient at each.
 *
 * Lock order, always:
 *  1. the writer task row (held by the caller at admission, claim and seal),
 *     the run row (claim and seal; held by the caller), then the writer agent
 *     and the company FOR KEY SHARE;
 *  2. the return row FOR UPDATE, the bound work-product row FOR SHARE;
 *  3. the endpoint and resource rows FOR SHARE, the config lock shared;
 *  4. the PR's order lock, shared (`readReturnOrder`);
 *  5. last, the non-blocking registration try-lock (`resolveRegisteredPullRequestWriter`).
 * A 2 s lock timeout inside a savepoint turns a long wait in steps 1-4 into
 * `wait{lock_timeout}`. No provider or GitHub call happens here.
 */
export type ReviewReturnGate = "preflight" | "admission" | "claim" | "seal";

export type RevalidatedReturn = {
  row: ReviewReturnRow;
  review: typeof chatGitHubReviews.$inferSelect;
  owner: RegisteredWriter;
  issueStatusVersion: number;
  issueStatus: string;
};

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];

function isLockTimeout(error: unknown): boolean {
  for (let current = error as { code?: unknown; cause?: unknown } | undefined, depth = 0; current && depth < 5; depth++) {
    if (current.code === "55P03") return true;
    current = current.cause as typeof current;
  }
  return false;
}

export async function revalidateReturn(
  tx: Db | Tx,
  input: {
    companyId: string;
    returnId: string;
    gate: ReviewReturnGate;
    /** Admission and later: the attempt the caller carries. */
    attempt?: number;
    /** Admission: the writer task status version the request was built with. */
    expectedIssueStatusVersion?: number | null;
    /** False inside a transaction that already carries this return's tag (the read's freshness recheck). */
    trace?: boolean;
  },
): Promise<ReviewReturnDecision<RevalidatedReturn>> {
  const db = tx as unknown as Db;
  try {
    return await db.transaction(async (savepoint) => {
      const [previous] = await savepoint.execute(sql`select current_setting('lock_timeout') as value`) as unknown as Array<{ value: string }>;
      await savepoint.execute(sql`select set_config('lock_timeout', '2s', true)`);
      const result = await revalidateLocked(savepoint as unknown as Db, input);
      // Restore the caller's own setting for the rest of its transaction.
      await savepoint.execute(sql`select set_config('lock_timeout', ${previous?.value ?? "0"}, true)`);
      return result;
    });
  } catch (error) {
    if (isLockTimeout(error)) return { kind: "wait", reason: "lock_timeout" };
    throw error;
  }
}

async function revalidateLocked(
  tx: Db,
  input: { companyId: string; returnId: string; gate: ReviewReturnGate; attempt?: number; expectedIssueStatusVersion?: number | null;
    trace?: boolean },
): Promise<ReviewReturnDecision<RevalidatedReturn>> {
  const { companyId, returnId, gate } = input;
  // The preflight's steps are source, owner and recipient; every other gate is its own phase.
  const phase = async (preflightStep: ReviewReturnPhase) => {
    if (input.trace !== false) await tagReviewReturn(tx, returnId, gate === "preflight" ? preflightStep : gate);
  };
  await phase("source");
  // Read the immutable binding first (no lock), so the task and agent rows
  // can be locked before the return row, in the gates' common order.
  const [peek] = await tx.select({ result: chatActions.result }).from(chatActions)
    .where(and(eq(chatActions.id, returnId), eq(chatActions.companyId, companyId))).limit(1);
  const boundOwner = (peek?.result as { owner?: RegisteredWriter } | null)?.owner ?? null;

  // 1. Writer task (held by the caller at admission, claim and seal; the
  // preflight is a read and locks no task), agent, company.
  if (boundOwner) {
    await tx.select({ id: agents.id }).from(agents)
      .where(and(eq(agents.id, boundOwner.agentId), eq(agents.companyId, companyId))).for("key share");
  }
  await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("key share");

  // 2. The return row, then the bound work product.
  const row = await lockReviewReturn(tx, { companyId, returnId });
  if (!row) return { kind: "terminal", reason: "delivery_failed", detail: { why: "return_missing" } };
  const state = row.result?.state;
  if (!isReviewReturnOpen(state) || row.result?.final === true || row.payload.disposition !== "deliver")
    return { kind: "terminal", reason: "delivery_failed", detail: { why: "not_open", state } };
  if (input.attempt !== undefined && row.result?.attempt !== input.attempt)
    return { kind: "terminal", reason: "delivery_failed", detail: { why: "attempt_superseded" } };
  if (Date.parse(row.payload.expiresAt) <= Date.now()) return { kind: "terminal", reason: "expired" };
  if (boundOwner)
    await tx.select({ id: issueWorkProducts.id }).from(issueWorkProducts)
      .where(and(eq(issueWorkProducts.id, boundOwner.workProductId), eq(issueWorkProducts.companyId, companyId))).for("share");

  // 3. Endpoint, resource, configuration.
  await tx.select({ id: chatEndpoints.id }).from(chatEndpoints)
    .where(and(eq(chatEndpoints.id, row.endpointId), eq(chatEndpoints.companyId, companyId))).for("share");
  await tx.select({ id: chatEndpointResources.id }).from(chatEndpointResources)
    .where(and(eq(chatEndpointResources.id, row.payload.resourceId), eq(chatEndpointResources.companyId, companyId))).for("share");
  await tx.execute(sql`select pg_advisory_xact_lock_shared(hashtextextended(${`github-config:${row.endpointId}`}, 0))`);

  // Bound authority (the repository opt-in is read with the continuing authority below).
  const bound = row.payload.authority;
  if (!bound) return { kind: "terminal", reason: "connection_changed", detail: { why: "unbound" } };
  const current = await tx.transaction(savepoint => githubReviewReturnAuthority(savepoint,
    { companyId, endpointId: row.endpointId, resourceId: row.payload.resourceId })).catch((error: unknown) => {
    if (isLockTimeout(error)) throw error;
    return null;
  });
  if (!current) return { kind: "terminal", reason: "connection_changed", detail: { why: "unavailable" } };
  const changed = githubReviewReturnAuthorityChange(bound, current);
  if (changed) return { kind: "terminal", reason: changed === "resourceEnabled" ? "disabled" : "connection_changed", detail: { field: changed } };
  if (!githubReviewReturnAuthorityUsable(current)) return { kind: "terminal", reason: "disabled", detail: { why: "unusable" } };
  // Continuing publication authority, and the repository's current opt-in.
  let policy;
  try {
    ({ policy } = await tx.transaction(savepoint =>
      githubChatReviewService(savepoint as unknown as Db).returnPublicationAuthority(row.payload.assessmentActionId, companyId)));
  } catch (error) {
    if (isLockTimeout(error)) throw error;
    return { kind: "terminal", reason: "connection_changed", detail: { why: "publication_authority" } };
  }
  if (policy.returnFailuresToRegisteredTask !== true) return { kind: "terminal", reason: "disabled", detail: { why: "opt_out" } };

  // The assessment row (immutable once published).
  const [review] = await tx.select().from(chatGitHubReviews).where(and(
    eq(chatGitHubReviews.id, row.payload.reviewId), eq(chatGitHubReviews.companyId, companyId))).limit(1);
  if (!review?.assessment) return { kind: "terminal", reason: "delivery_failed", detail: { why: "review_missing" } };

  // 4. Order, under the PR's shared order lock.
  const order = await readReturnOrder(tx, returnId);
  if (order.decision === "unsettled") return { kind: "wait", reason: "publication_pending" };
  if (order.decision === "superseded" || order.decision === "retired_by")
    return { kind: "terminal", reason: "superseded", detail: { order: order.decision, bySequence: order.bySequence } };
  if (order.decision === "void") return { kind: "terminal", reason: "superseded", detail: { order: "void", why: order.reason } };

  // 5. Owner, last: the non-blocking registration lock, then a fresh recount.
  if (gate === "preflight") await phase("owner");
  // Always inside the gate's savepoint (revalidateReturn), so this is a transaction.
  const resolved = await resolveRegisteredPullRequestWriter(tx as unknown as Parameters<typeof resolveRegisteredPullRequestWriter>[0], {
    companyId, canonicalUrl: row.payload.canonicalUrl, bound: boundOwner,
  });
  if (resolved.kind === "wait") return { kind: "wait", reason: resolved.reason };
  if (resolved.kind === "terminal") return { kind: "terminal", reason: resolved.reason, detail: resolved.detail };
  const owner = resolved.owner;
  // Admission, claim and seal always run with the owner bound by the preflight.
  if (!boundOwner && gate !== "preflight")
    return { kind: "terminal", reason: "delivery_failed", detail: { why: "owner_unbound" } };
  if (owner.issueId === row.payload.reviewerIssueId)
    return { kind: "terminal", reason: "owner_ambiguous", detail: { why: "reviewer_task" } };

  // The writer task's state guard.
  const [task] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
    assigneeUserId: issues.assigneeUserId, statusVersion: issues.statusVersion })
    .from(issues).where(and(eq(issues.id, owner.issueId), eq(issues.companyId, companyId))).limit(1);
  if (!task || task.assigneeAgentId !== owner.agentId || task.assigneeUserId)
    return { kind: "terminal", reason: "owner_changed", detail: { why: "reassigned" } };
  if (["done", "cancelled"].includes(task.status))
    return { kind: "terminal", reason: "owner_changed", detail: { why: "task_closed" } };
  // A task blocked by the failure of this return's own last attempt is the
  // ledger's to continue: admission settles that attempt's hold, which releases
  // the block, and admits the next attempt in a fresh session. Any other block waits.
  // Only while it may still re-admit (fewer than REVIEW_RETURN_MAX_ATTEMPTS failed runs); once it gives up, a
  // board-owned block stays for the board.
  // A block from an attempt that failed for a reason only a person can act on
  // ends the return: the block and its hold stay with that person.
  const ownBlock = gate !== "claim" && gate !== "seal" && task.status === "blocked"
    ? await ownAttemptOwnsBlock(tx, { companyId, returnId, issueId: owner.issueId }) : null;
  if (ownBlock?.personFailure)
    return { kind: "terminal", reason: "delivery_failed", detail: { why: "attempt_needs_person", failure: ownBlock.personFailure } };
  if (!REVIEW_RETURN_TASK_STATUSES.includes(task.status)
      && !(ownBlock && Number(row.result?.failedRuns ?? 0) < REVIEW_RETURN_MAX_ATTEMPTS))
    return { kind: "wait", reason: "task_status" };
  if (gate === "admission" && input.expectedIssueStatusVersion != null && task.statusVersion !== input.expectedIssueStatusVersion)
    return { kind: "wait", reason: "task_changed" };

  // Recipient: the writer agent can read the reviewer's task.
  if (gate === "preflight") await phase("recipient");
  const [writer] = await tx.select({ adapterType: agents.adapterType, status: agents.status }).from(agents)
    .where(and(eq(agents.id, owner.agentId), eq(agents.companyId, companyId))).limit(1);
  if (!writer) return { kind: "terminal", reason: "owner_missing", detail: { why: "agent_missing" } };
  const read = await authorizationService(tx).decide({
    actor: { type: "agent", agentId: owner.agentId, companyId },
    action: "issue:read",
    resource: { type: "issue", companyId, issueId: row.payload.reviewerIssueId },
  });
  if (!read.allowed) return { kind: "terminal", reason: "recipient_unauthorized" };
  // Only the native runtime has a seal; any other writer never gets one.
  if (writer.adapterType !== "paperclip_runner") return { kind: "terminal", reason: "runtime_unsupported" };

  return { kind: "ok", value: { row, review, owner, issueStatusVersion: task.statusVersion, issueStatus: task.status } };
}

/** When the writer task's Blocked status is owned by the failure of this return's latest attempt run: that
 * failure's person-owned reason, if any. Null when the block is not that attempt's. */
async function ownAttemptOwnsBlock(tx: Pick<Db, "select">, input: { companyId: string; returnId: string; issueId: string }) {
  const [attempt] = await tx.select({ run: heartbeatRuns }).from(agentWakeupRequests)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, agentWakeupRequests.runId), eq(heartbeatRuns.companyId, input.companyId)))
    .where(and(eq(agentWakeupRequests.companyId, input.companyId),
      sql`${agentWakeupRequests.idempotencyKey} like ${`${reviewReturnWakeKey(input.returnId, 0).slice(0, -1)}%`}`))
    .orderBy(desc(agentWakeupRequests.createdAt)).limit(1);
  const run = attempt?.run;
  if (!run?.finishedAt || !["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) return null;
  const [issue] = await tx.select({ id: issues.id, status: issues.status, statusVersion: issues.statusVersion,
    lastStatusDecisionId: issues.lastStatusDecisionId, blockedTransitionAt: issues.blockedTransitionAt })
    .from(issues).where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId))).limit(1);
  if (issue?.status !== "blocked") return null;
  const holds = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`));
  if (!holds.length || !failureOwnsBlock(holds, issue, run)) return null;
  return { personFailure: personOwnedRunFailure(run) };
}

/** The seal's source check: the stored assessment still matches its bound digest. */
export function reviewReturnAssessment(review: typeof chatGitHubReviews.$inferSelect): GitHubReviewAssessment | null {
  return (review.assessment as GitHubReviewAssessment | null) ?? null;
}
