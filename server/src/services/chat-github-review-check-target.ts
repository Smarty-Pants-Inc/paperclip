import { createHash } from "node:crypto";
import { and, desc, eq, sql } from "drizzle-orm";
import { chatActions, type Db } from "@paperclipai/db";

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

type CheckAttempt = { repositoryId: string; endpointId: string; number: number; headSha: string;
  deliveryId: string; runtimeGeneration: number };

/** Read under the PR publication lease. A queued check can precede its review
 * row, but another delivery for the same head never lends its receipt. */
export async function githubReviewCheckReceipt(db: Db, attempt: CheckAttempt & { companyId: string }) {
  const [action] = await db.select({ result: chatActions.result }).from(chatActions).where(and(
    eq(chatActions.companyId, attempt.companyId), eq(chatActions.endpointId, attempt.endpointId),
    eq(chatActions.kind, "github_review_check"),
    eq(chatActions.providerActionId, `github-check:${attempt.deliveryId}`),
    sql`${chatActions.payload}->>'runtimeGeneration' = ${String(attempt.runtimeGeneration)}`,
    sql`${chatActions.payload}->'event'->>'repositoryId' = ${attempt.repositoryId}`,
    sql`${chatActions.payload}->'event'->>'pullNumber' = ${String(attempt.number)}`,
    sql`${chatActions.payload}->'event'->>'headSha' = ${attempt.headSha}`,
  )).limit(1);
  return typeof action?.result?.checkReceipt === "string" ? action.result.checkReceipt : null;
}

/** True when the action's result came from the pre-change code: it wrote no checkReceipt
 * key. The status writer keeps that evidence as legacyCheck until the attempt has a receipt. */
export function githubReviewLegacyCheckResult(result: Record<string, unknown> | null | undefined) {
  if (!result || typeof result !== "object") return false;
  return !("checkReceipt" in result) || (result.legacyCheck === true && result.checkReceipt === null);
}

/** The pre-change code marked its check by head only and shared it across the head's
 * attempts, so its open check belongs to the newest attempt that code served. It belongs to
 * this attempt only when this attempt's action is the newest check action for the head whose
 * result came from that code (githubReviewLegacyCheckResult). An attempt queued after the
 * upgrade never has such a result, so it neither owns nor displaces the old check. */
export async function githubReviewLegacyCheckOwner(db: Db, attempt: CheckAttempt & { companyId: string }) {
  const [newest] = await db.select({ providerActionId: chatActions.providerActionId, result: chatActions.result })
    .from(chatActions).where(and(
      eq(chatActions.companyId, attempt.companyId), eq(chatActions.endpointId, attempt.endpointId),
      eq(chatActions.kind, "github_review_check"),
      sql`${chatActions.payload}->'event'->>'repositoryId' = ${attempt.repositoryId}`,
      sql`${chatActions.payload}->'event'->>'pullNumber' = ${String(attempt.number)}`,
      sql`${chatActions.payload}->'event'->>'headSha' = ${attempt.headSha}`,
      sql`jsonb_typeof(${chatActions.result}) = 'object'`,
      sql`((${chatActions.result}->'checkReceipt') is null or (${chatActions.result}->>'legacyCheck' = 'true'
        and ${chatActions.result}->'checkReceipt' = 'null'::jsonb))`,
    )).orderBy(desc(chatActions.createdAt)).limit(1);
  return newest?.providerActionId === `github-check:${attempt.deliveryId}` &&
    githubReviewLegacyCheckResult(newest.result);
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
  binding: CheckAttempt & { appId: string | null },
  checks: readonly GitHubReviewCheckRun[],
  confirmedId: string | null,
  legacyOwner = false,
) {
  const { repositoryId, endpointId, number, headSha, deliveryId, runtimeGeneration, appId } = binding;
  const head = [repositoryId, endpointId, number, headSha];
  const marker = (version: string, ...suffix: unknown[]) => createHash("sha256")
    .update(JSON.stringify([`paperclip.github.review-check.${version}`, ...head, ...suffix]))
    .digest("hex");
  const externalId = marker("v2", deliveryId, runtimeGeneration);
  // Head-only markers have no attempt identity. Use them only with a confirmed receipt,
  // or for the attempt that proves it owns the open check (legacyOwner).
  const headOnly = [marker("v1"), `${endpointId}:${number}:${headSha}`];
  const acceptedMarkers = confirmedId === null ? [externalId] : [externalId, ...headOnly];
  const check = checks.find(item =>
    String(item.app?.id) === appId && acceptedMarkers.includes(item.external_id ?? "") &&
    (confirmedId === null || String(item.id) === confirmedId)) ??
    // Without a receipt, adopt an open head-only check only for its provable owner.
    (confirmedId === null && legacyOwner ? checks.find(item =>
      String(item.app?.id) === appId && headOnly.includes(item.external_id ?? "") &&
      (item.status === "queued" || item.status === "in_progress")) : undefined);
  if (confirmedId !== null && !check) throw new Error("GitHub Review check receipt does not match the bound App and review");
  return { check, externalId, nonPrivateDetailsUrl: GITHUB_REVIEW_SETUP_GUIDE_URL };
}
