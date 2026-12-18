import { createHash } from "node:crypto";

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

export type GitHubReviewCheckRun = {
  id: number;
  status?: string;
  external_id?: string;
  app?: { id?: number };
  name?: string;
  html_url?: string;
  details_url?: string;
  conclusion?: string | null;
  output?: { title?: string; summary?: string };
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

// A terminal check write this action sent without seeing the reply: the run it
// PATCHed, or the newest listed run (null for none) when it POSTed a new one.
// It also keeps a digest of what it sent and, once recorded, the release
// ledger attempt that bracketed the send.
type UnconfirmedCheckWrite = { method: "POST" | "PATCH"; check: string | null; sent?: string; attempt?: string };

function unconfirmedCheckWrite(value: unknown): UnconfirmedCheckWrite | undefined {
  const write = value as Partial<UnconfirmedCheckWrite> | null | undefined;
  return (write?.method === "POST" || write?.method === "PATCH") &&
    (write.check === null || typeof write.check === "string")
    ? { method: write.method, check: write.check,
      ...(typeof write.sent === "string" ? { sent: write.sent } : {}),
      ...(typeof write.attempt === "string" ? { attempt: write.attempt } : {}) }
    : undefined;
}

// A completed run stays with the review that wrote it, even if a new
// review starts with identical output. After a lost reply the action knows
// its PATCH target, or which run was newest just before its POST.
export function githubReviewCheckAttempt(
  listed: GitHubReviewCheckRun | undefined,
  review: { checkId: string | null } | undefined,
  unconfirmedWrite: unknown,
  desired: {
    status: string;
    external_id: string;
    details_url?: string;
    conclusion?: string;
    output: { title: string; summary: string };
  },
) {
  const pending = unconfirmedCheckWrite(unconfirmedWrite);
  const listedId = listed ? String(listed.id) : null;
  // A refused event has no review and keeps the head's run. GitHub retains
  // the conclusion on a PATCH back to in_progress, so always POST then.
  const own = !review || review.checkId === listedId ||
    (pending?.method === "PATCH" && pending.check === listedId) ||
    (pending?.method === "POST" && pending.check !== listedId);
  const check = listed?.status === "completed" && (desired.status !== "completed" || !own)
    ? undefined : listed;
  const sent = createHash("sha256").update(JSON.stringify([desired.status, desired.conclusion ?? null,
    desired.external_id, desired.details_url ?? null, desired.output.title, desired.output.summary])).digest("hex");
  const write: UnconfirmedCheckWrite = { method: check ? "PATCH" : "POST", check: listedId, sent };
  // Queued and running share a status, but not their output.
  const receipt = check?.html_url && check.external_id === desired.external_id && check.status === desired.status &&
    (check.conclusion ?? null) === (desired.conclusion ?? null) &&
    (!desired.details_url || check.details_url === desired.details_url) &&
    check.output?.title === desired.output.title && check.output.summary === desired.output.summary
    ? { id: check.id, html_url: check.html_url } : undefined;
  // The recorded write's own run reads back as exactly what that write sent:
  // it landed though its reply was lost. Its ledger attempt now has an outcome.
  const landed = receipt && pending?.attempt && pending.sent === sent &&
    (pending.method === "PATCH" ? pending.check === listedId : pending.check !== listedId)
    ? { attempt: pending.attempt, conclusion: check!.conclusion ?? null } : undefined;
  return { check, write, receipt, landed };
}
