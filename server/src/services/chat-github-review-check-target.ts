import { createHash } from "node:crypto";

// Omitting non-private Details can default to the App homepage on POST or retain an old URL on PATCH.
const GITHUB_REVIEW_SETUP_GUIDE_URL = "https://docs.paperclip.ing/connectors/github-review-bot-setup/";

export type GitHubReviewPullHead = {
  state: string;
  merged?: boolean;
  head: { sha: string };
  base?: { repo?: { id?: number; private?: boolean; visibility?: string } | null } | null;
};

export function githubReviewAllowsBoardMetadata(pull: GitHubReviewPullHead, repositoryId: string) {
  // A fork's head may have different visibility. Only the bound base repo can authorize Board metadata.
  const repo = pull.base?.repo;
  return repo?.private === true && repo.visibility === "private" &&
    Number.isSafeInteger(repo.id) && String(repo.id) === repositoryId;
}

export type GitHubReviewCheckRun = {
  id: number;
  status?: string;
  external_id?: string;
  app?: { id?: number };
};

/** Callers list runs for the exact head in the bound repository. */
export function githubReviewCheckTarget(
  binding: { repositoryId: string; endpointId: string; number: number; headSha: string; appId: string | null },
  allowBoardMetadata: boolean,
  checks: readonly GitHubReviewCheckRun[],
) {
  const { repositoryId, endpointId, number, headSha, appId } = binding;
  const legacyId = `${endpointId}:${number}:${headSha}`;
  const externalId = allowBoardMetadata ? legacyId : createHash("sha256")
    .update(JSON.stringify(["paperclip.github.review-check.v1", repositoryId, endpointId, number, headSha]))
    .digest("hex");
  const matches = (check: GitHubReviewCheckRun, key: string) =>
    check.external_id === key && String(check.app?.id) === appId;
  const check = checks.find(item => matches(item, externalId)) ??
    (allowBoardMetadata ? undefined : checks.find(item =>
      (item.status === "queued" || item.status === "in_progress") && matches(item, legacyId)));
  return { check, externalId, nonPrivateDetailsUrl: GITHUB_REVIEW_SETUP_GUIDE_URL };
}
