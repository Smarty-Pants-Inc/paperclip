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
  renamedReview?: { checkId: string | null },
) {
  const { repositoryId, endpointId, number, headSha, appId } = binding;
  const legacyId = `${endpointId}:${number}:${headSha}`;
  const hashedId = createHash("sha256")
    .update(JSON.stringify(["paperclip.github.review-check.v1", repositoryId, endpointId, number, headSha]))
    .digest("hex");
  const externalId = allowBoardMetadata ? legacyId : hashedId;
  // Release follows the greatest run ID for each name from this app. Pick
  // that run before matching a binding, even in the all-names rename lookup.
  const latest = new Map<string | undefined, GitHubReviewCheckRun>();
  for (const item of checks) {
    if (String(item.app?.id) !== appId) continue;
    const prior = latest.get(item.name);
    if (!prior || item.id > prior.id) latest.set(item.name, item);
  }
  const candidates = [...latest.values()].filter(item => !renamedReview ||
    (renamedReview.checkId ? String(item.id) === renamedReview.checkId : item.status !== "completed"));
  // A visibility change switches the binding's ID form, in either direction.
  // An unfinished run with the other form is still this binding's newest run.
  const otherId = allowBoardMetadata ? hashedId : legacyId;
  const check = candidates.find(item => item.external_id === externalId) ??
    candidates.find(item => (item.status === "queued" || item.status === "in_progress") && item.external_id === otherId);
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
  const sent = createHash("sha256").update(JSON.stringify([desired.status, desired.conclusion ?? null,
    desired.external_id, desired.details_url ?? null, desired.output.title, desired.output.summary])).digest("hex");
  // Queued and running share a status, but not their output.
  const matches = listed?.html_url && listed.external_id === desired.external_id && listed.status === desired.status &&
    (listed.conclusion ?? null) === (desired.conclusion ?? null) &&
    (!desired.details_url || listed.details_url === desired.details_url) &&
    listed.output?.title === desired.output.title && listed.output.summary === desired.output.summary;
  // A POST with a lost reply can claim only a newer run showing what it
  // sent. A different run alone is not permission to PATCH another attempt.
  const readBack = matches && pending?.sent === sent && (pending.method === "PATCH"
    ? pending.check === listedId : pending.check === null || listed.id > Number(pending.check));
  // A refusal has no review. An unbound review can adopt an unfinished
  // run, but a correction cannot take over a newer attempt.
  const own = !review || review.checkId === listedId || readBack ||
    (pending?.method === "PATCH" && pending.check === listedId);
  const canAdopt = !review?.checkId && listed?.status !== "completed";
  // GitHub retains the conclusion on a PATCH back to in_progress.
  const restarting = listed?.status === "completed" && desired.status !== "completed";
  const check = !restarting && (own || canAdopt) ? listed : undefined;
  const write: UnconfirmedCheckWrite = { method: check ? "PATCH" : "POST", check: listedId, sent };
  const receipt = matches && check?.html_url ? { id: check.id, html_url: check.html_url } : undefined;
  const landed = readBack && pending.attempt
    ? { attempt: pending.attempt, conclusion: listed.conclusion ?? null } : undefined;
  return { check, write, receipt, landed };
}
