import { sql } from "drizzle-orm";
import type { Epoch, Tx } from "./epochs.js";
import type { RetryRulePin } from "./config.js";

/**
 * A verdict is a processed PCR assessment (idle-history-proof's predicate) on a head of the pull request, staged
 * inside the epoch. It is `required_*` only on the pinned App, repository, base and threshold, for an automatic
 * review; anything else is `not_required` evidence. Only `required_failure` can close an attempt.
 */
export type Verdict = {
  actionId: string;
  reviewId: string;
  headSha: string;
  conclusion: string | null;
  kind: "required_failure" | "required_other" | "not_required";
  notRequiredReason: string | null;
  findings: number;
  createdAt: Date;
};

export type HeadReviewState = { reviews: number; unsettled: number };

export type PullFacts = { verdicts: Verdict[]; heads: Map<string, HeadReviewState> };

type Row = {
  action_id: string; review_id: string; head_sha: string; conclusion: string | null; base_branch: string | null;
  event: string | null; threshold: string | null; app_id: string | null; findings: number | null; created_at: Date | string;
};

export async function loadPullFacts(tx: Tx, input: {
  companyId: string; pin: RetryRulePin; epoch: Pick<Epoch, "startedAt" | "endedAt">; number: number;
}): Promise<PullFacts> {
  const { companyId, pin, epoch, number } = input;
  const ended = epoch.endedAt ?? null;
  const rows = (await tx.execute(sql`
    select action.id::text as action_id, review.id::text as review_id, review.head_sha, review.conclusion,
      review.event->>'baseBranch' as base_branch, review.event->>'event' as event,
      review.policy_snapshot->>'ratingThreshold' as threshold, endpoint.bot_external_id as app_id,
      coalesce(jsonb_array_length(review.assessment->'findings'), 0) as findings, action.created_at
    from chat_github_reviews review
    join chat_endpoints endpoint on endpoint.id = review.endpoint_id and endpoint.company_id = review.company_id
    join chat_actions action on action.company_id = review.company_id and action.endpoint_id = review.endpoint_id
      and action.kind = 'github_review_publication' and action.status = 'processed'
      and action.payload->>'operation' = 'assessment'
      and action.payload->>'reviewId' = review.id::text and action.result->>'reviewId' = review.id::text
      and action.payload->>'reviewedCommit' = review.head_sha
    where review.endpoint_id = ${pin.endpointId} and review.repository_id = ${pin.repositoryId}
      and review.pull_number = ${number} and review.company_id = ${companyId}
      and review.assessment is not null and review.check_id is not null and review.check_url = action.result->>'checkUrl'
      and action.created_at >= ${epoch.startedAt.toISOString()}::timestamptz
      and (${ended ? ended.toISOString() : null}::timestamptz is null or action.created_at < ${ended ? ended.toISOString() : null}::timestamptz)
    order by action.created_at, action.id`)) as unknown as Row[];
  const verdicts = rows.map((row): Verdict => {
    const reasons = [
      row.app_id !== pin.appId ? "app_not_pinned" : null,
      row.base_branch !== pin.base ? "base_not_pinned" : null,
      row.threshold !== String(pin.ratingThreshold) ? "threshold_not_pinned" : null,
      row.event === "mention" || row.event === "comment" || !row.event ? "manual_review" : null,
    ].filter((reason): reason is string => reason !== null);
    const kind = reasons.length ? "not_required" : row.conclusion === "failure" ? "required_failure" : "required_other";
    return { actionId: row.action_id, reviewId: row.review_id, headSha: row.head_sha, conclusion: row.conclusion, kind,
      notRequiredReason: reasons[0] ?? null, findings: Number(row.findings ?? 0), createdAt: new Date(row.created_at) };
  });
  // A head is settled when no review of it is still queued or running and no assessment publication of it may
  // still be processed (received, or failed and retryable).
  const states = (await tx.execute(sql`
    select review.head_sha, count(*)::int as reviews,
      count(*) filter (where review.state in ('queued', 'running') or exists (
        select 1 from chat_actions action where action.company_id = review.company_id
          and action.endpoint_id = review.endpoint_id and action.kind = 'github_review_publication'
          and action.payload->>'reviewId' = review.id::text
          and (action.status = 'received' or (action.status = 'failed' and action.result->>'retryable' = 'true'))))::int
        as unsettled
    from chat_github_reviews review
    where review.endpoint_id = ${pin.endpointId} and review.repository_id = ${pin.repositoryId}
      and review.pull_number = ${number} and review.company_id = ${companyId}
    group by review.head_sha`)) as unknown as Array<{ head_sha: string; reviews: number; unsettled: number }>;
  return { verdicts, heads: new Map(states.map(row => [row.head_sha, { reviews: row.reviews, unsettled: row.unsettled }])) };
}
