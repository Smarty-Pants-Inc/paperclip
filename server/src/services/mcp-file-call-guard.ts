import { and, eq, inArray, isNull, lte, ne, or, sql } from "drizzle-orm";
import { toolActionRequests, toolInvocations, type Db } from "@paperclipai/db";
import { toolRequestIdentityHash, TOOL_ACTION_REQUEST_SIGNING_GRACE_MS } from "./tool-content-guards.js";
import { notifyToolReviewChange } from "./tool-review-work-notifications.js";

/** Only for a review that ended before dispatch. Never release an interrupted execution. */
export function undispatchedFileReview() {
  const calls = toolInvocations;
  const unstarted = sql`${calls.policyExplanation}->>'mcpFiles' is not null
    and ${calls.status} = 'awaiting_approval' and ${calls.startedAt} is null`;
  return {
    idempotencyKey: sql`case when ${unstarted} then null else ${calls.idempotencyKey} end`,
    policyExplanation: sql`case when ${unstarted} then ${calls.policyExplanation} || '{"mcpFileAction":"not_run"}'::jsonb
      else ${calls.policyExplanation} end`,
  };
}

/**
 * At admission the caller must insert the invocation (and any review) in this
 * transaction. The short lock closes the gap between looking and inserting;
 * after commit the invocation itself holds the place, including across a crash.
 * Never hold the lock while opening files, waiting for a person or doing I/O
 * with the app. A previously approved call checks again before dispatch.
 *
 * This is a veto, not a result cache. A different agent must not inherit the
 * first agent's review, answer, error text or authority.
 */
export async function mcpFileCallConflict(
  tx: Pick<Db, "select" | "execute" | "update">,
  scope: { companyId: string; issueId: string; connectionId: string; toolName: string;
    parameters: unknown; fingerprint: string; signingSecret?: string },
  dispatchingId?: string,
) {
  const { companyId, issueId, connectionId, toolName, fingerprint } = scope;
  const argumentsHash = toolRequestIdentityHash(scope.parameters, scope.signingSecret);
  const key = JSON.stringify(["mcp-file", companyId, issueId, connectionId, toolName, argumentsHash, fingerprint]);
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);

  const calls = toolInvocations;
  const prior = await tx.select({ id: calls.id, status: calls.status }).from(calls).where(and(
    eq(calls.companyId, companyId), eq(calls.issueId, issueId), eq(calls.connectionId, connectionId),
    eq(calls.toolName, toolName), eq(calls.argumentsHash, argumentsHash),
    sql`${calls.policyExplanation}->>'mcpFiles' = ${fingerprint}`,
    dispatchingId ? ne(calls.id, dispatchingId) : undefined,
    or(
      inArray(calls.status, ["authorized", "executing"]),
      // An interrupted execution has no mark. Only positive evidence releases a failed attempt.
      and(inArray(calls.status, ["failed", "timed_out", "rate_limited", "cancelled"]),
        sql`${calls.policyExplanation}->>'mcpFileAction' is distinct from 'not_run'`),
      // Don't create a second card, including while the first is still being signed.
      // An app question is not itself a review. The existing answer claim governs its continuation.
      dispatchingId ? undefined : and(eq(calls.status, "awaiting_approval"), sql`exists (
        select 1 from ${toolActionRequests} where ${toolActionRequests.companyId} = ${companyId}
          and ${toolActionRequests.invocationId} = ${calls.id}
          and ${toolActionRequests.status} in ('pending', 'approved', 'executing'))`),
    ),
  ));
  const held = prior.find(row => row.status !== "awaiting_approval");
  if (held) return heldMcpFileCall(held.status === "authorized" || held.status === "executing");

  // A successor cannot replay another agent's review. Retire a dead one under
  // the same claim, rechecking that signing or approval did not win the race.
  for (const row of prior) {
    const now = new Date();
    const [expired] = await tx.update(toolActionRequests).set({ status: "expired", resolvedAt: now, updatedAt: now })
      .where(and(eq(toolActionRequests.companyId, companyId), eq(toolActionRequests.issueId, issueId),
        eq(toolActionRequests.invocationId, row.id), eq(toolActionRequests.status, "pending"),
        or(lte(toolActionRequests.expiresAt, now), and(isNull(toolActionRequests.signedArguments),
          lte(toolActionRequests.createdAt, new Date(now.getTime() - TOOL_ACTION_REQUEST_SIGNING_GRACE_MS))))))
      .returning({ id: toolActionRequests.id });
    if (!expired) return {
      code: "approval_required", message: "Tool action requires approval. This file call already has a review on this task. No second request was made.",
    };
    await tx.update(calls).set({ ...undispatchedFileReview(), status: "failed", approvalState: "expired",
      errorCode: "action_expired", errorMessage: "The approval request expired before a decision.", completedAt: now, updatedAt: now })
      .where(and(eq(calls.companyId, companyId), eq(calls.id, row.id), eq(calls.status, "awaiting_approval")));
    await notifyToolReviewChange(tx, companyId);
  }
  return null;
}

export function heldMcpFileCall(active: boolean) {
  return {
    code: "failed_call_not_repeated",
    message: "This exact call with this file was NOT sent again. It may have run on this task."
      + (active ? " A previous attempt is still running or was interrupted; it may go through." : "")
      + " Check in the app. Only if it did not run, copy the file to a new name or attach it again and send that.",
  };
}
