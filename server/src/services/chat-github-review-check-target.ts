import { createHash } from "node:crypto";
import { and, desc, eq, isNotNull, sql } from "drizzle-orm";
import { chatActions, chatGitHubReviews, type Db } from "@paperclipai/db";

// Omitting non-private Details can default to the App homepage on POST or retain an old URL on PATCH.
const GITHUB_REVIEW_SETUP_GUIDE_URL = "https://docs.paperclip.ing/connectors/github-review-bot-setup/";

export type GitHubReviewPullHead = {
  head: { sha: string };
  base?: { repo?: { id?: number; private?: boolean; visibility?: string } | null } | null;
};

export function githubReviewAllowsBoardMetadata(pull: GitHubReviewPullHead, repositoryId: string) {
  // A fork's head may have different visibility. Only the bound base repo can authorize Board metadata.
  const repo = pull.base?.repo;
  return repo?.private === true && repo.visibility === "private" &&
    Number.isSafeInteger(repo.id) && String(repo.id) === repositoryId;
}

type GitHubReviewCheckRun = {
  id: number;
  name?: string;
  head_sha?: string;
  status?: string;
  external_id?: string;
  app?: { id?: number };
};

type CheckHead = { repositoryId: string; endpointId: string; number: number; headSha: string };

/** Read under the PR publication lease. Queuing can precede a review row, and
 * the assessment or a second delivery for the same head can have a different action ID. */
export async function githubReviewCheckReceipt(db: Db, head: CheckHead & {
  companyId: string; runtimeGeneration: number;
}) {
  const [action] = await db.select({ result: chatActions.result }).from(chatActions).where(and(
    eq(chatActions.companyId, head.companyId), eq(chatActions.endpointId, head.endpointId),
    eq(chatActions.kind, "github_review_check"),
    sql`${chatActions.payload}->>'runtimeGeneration' = ${String(head.runtimeGeneration)}`,
    sql`${chatActions.payload}->'event'->>'repositoryId' = ${head.repositoryId}`,
    sql`${chatActions.payload}->'event'->>'pullNumber' = ${String(head.number)}`,
    sql`${chatActions.payload}->'event'->>'headSha' = ${head.headSha}`,
    sql`${chatActions.result}->>'checkReceipt' is not null`,
  )).orderBy(desc(chatActions.updatedAt), desc(chatActions.id)).limit(1);
  if (typeof action?.result?.checkReceipt === "string") return action.result.checkReceipt;
  // An assessment can be the first publisher (no status action).
  const [review] = await db.select({ checkId: chatGitHubReviews.checkId }).from(chatGitHubReviews).where(and(
    eq(chatGitHubReviews.companyId, head.companyId), eq(chatGitHubReviews.endpointId, head.endpointId),
    eq(chatGitHubReviews.repositoryId, head.repositoryId), eq(chatGitHubReviews.pullNumber, head.number),
    eq(chatGitHubReviews.headSha, head.headSha), isNotNull(chatGitHubReviews.checkId),
  )).orderBy(desc(chatGitHubReviews.createdAt), desc(chatGitHubReviews.id)).limit(1);
  return review?.checkId ?? null;
}

export async function githubReviewCheckCandidates(
  request: <T>(path: string) => Promise<T>, headSha: string, confirmedId: string | null,
) {
  const { check_runs: checks } = await request<{ check_runs: GitHubReviewCheckRun[] }>(
    `/commits/${headSha}/check-runs?check_name=Paperclip%20Review&per_page=100`,
  );
  if (confirmedId === null) return checks;
  const listed = checks.find(item => String(item.id) === confirmedId);
  if (listed) return [listed];
  // Lists can omit a confirmed check. Propagate a by-ID 404 rather than
  // treating it as permission to create or selecting a different run.
  const check = await request<GitHubReviewCheckRun>(`/check-runs/${encodeURIComponent(confirmedId)}`);
  if (String(check.id) !== confirmedId || check.head_sha !== headSha || check.name !== "Paperclip Review") {
    throw new Error("GitHub Review check receipt does not match the bound head");
  }
  return [check];
}

export function githubReviewCheckTarget(
  binding: CheckHead & { appId: string | null },
  allowBoardMetadata: boolean,
  checks: readonly GitHubReviewCheckRun[],
  confirmedId: string | null,
) {
  const { repositoryId, endpointId, number, headSha, appId } = binding;
  const legacyId = `${endpointId}:${number}:${headSha}`;
  const externalId = allowBoardMetadata ? legacyId : createHash("sha256")
    .update(JSON.stringify(["paperclip.github.review-check.v1", repositoryId, endpointId, number, headSha]))
    .digest("hex");
  const matches = (check: GitHubReviewCheckRun, key: string) =>
    check.external_id === key && String(check.app?.id) === appId;
  const candidates = confirmedId === null ? checks : checks.filter(item => String(item.id) === confirmedId);
  const check = candidates.find(item => matches(item, externalId)) ??
    (allowBoardMetadata ? undefined : candidates.find(item =>
      (confirmedId !== null || item.status === "queued" || item.status === "in_progress") && matches(item, legacyId)));
  if (confirmedId !== null && !check) throw new Error("GitHub Review check receipt does not match the bound App and review");
  return { check, externalId, nonPrivateDetailsUrl: GITHUB_REVIEW_SETUP_GUIDE_URL };
}
