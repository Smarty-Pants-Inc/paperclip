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
  const runs = checks.filter(item => String(item.app?.id) === appId);
  const latest = new Map<string | undefined, GitHubReviewCheckRun>();
  for (const item of runs) {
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
  return { check, externalId, runs, nonPrivateDetailsUrl: GITHUB_REVIEW_SETUP_GUIDE_URL };
}

// A check write this action sent without seeing the reply: the run it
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

// What a check write sends, as GitHub shows it on the run it wrote.
function checkRunDigest(run: { status?: string; conclusion?: string | null; external_id?: string;
  details_url?: string | null; output?: { title?: string; summary?: string } }) {
  return createHash("sha256").update(JSON.stringify([run.status, run.conclusion ?? null, run.external_id,
    run.details_url ?? null, run.output?.title, run.output?.summary])).digest("hex");
}

/**
 * Where a review stands among the reviews of its head, in the order that
 * elects the head's check owner. A refusal writes only while no review exists.
 */
export type GitHubReviewCheckStanding = { newest: boolean; claimed: readonly string[] };

/**
 * The one rule for every write of the head's review check, by the check
 * worker and by the assessment publisher alike. It sees only the newest run
 * (`listed`), the run the release reads.
 *
 * - The head's newest review finishes or adopts an unfinished newest run and
 *   never writes a new run over it, so no run is left unfinished below it.
 * - A completed run is revised only by the review that wrote it, or by a
 *   correction of it; a new status or another review starts a new run.
 * - An older review writes only its own unfinished run, while no newer review
 *   has claimed it. Otherwise it steps aside (`superseded`).
 * - A write whose reply was lost is read back where it landed, even below a
 *   newer run, so its release ledger attempt is settled once (`landed`).
 */
export function githubReviewCheckAttempt(
  runs: readonly GitHubReviewCheckRun[],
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
  standing: GitHubReviewCheckStanding = { newest: true, claimed: [] },
) {
  const pending = unconfirmedCheckWrite(unconfirmedWrite);
  const listedId = listed ? String(listed.id) : null;
  const sent = checkRunDigest(desired);
  // Queued and running share a status, but not their output.
  const matches = listed?.html_url && listed.external_id === desired.external_id && listed.status === desired.status &&
    (listed.conclusion ?? null) === (desired.conclusion ?? null) &&
    (!desired.details_url || listed.details_url === desired.details_url) &&
    listed.output?.title === desired.output.title && listed.output.summary === desired.output.summary;
  // A lost PATCH landed on its target; a lost POST on a run newer than the
  // newest one before it. GitHub may fill in a Details URL that was omitted.
  const landedOn = pending?.sent === undefined ? undefined : runs.find(run =>
    (pending.method === "PATCH" ? String(run.id) === pending.check
      : pending.check === null || run.id > Number(pending.check)) &&
    [run.details_url ?? null, null].some(url => checkRunDigest({ ...run, details_url: url }) === pending.sent));
  const readBack = landedOn !== undefined && landedOn.id === listed?.id;
  const unfinished = listed !== undefined && listed.status !== "completed";
  const own = !review || review.checkId === listedId || readBack;
  const check = !listed ? undefined : standing.newest
    ? unfinished || (desired.status === "completed" && own) ? listed : undefined
    : unfinished && review?.checkId === listedId && !standing.claimed.includes(String(listed.id)) ? listed : undefined;
  const write: UnconfirmedCheckWrite = { method: check ? "PATCH" : "POST", check: listedId, sent };
  // An older review's own write that already shows on the newest run needs no new one.
  const receipt = matches && listed?.html_url && (check || readBack)
    ? { id: listed.id, html_url: listed.html_url } : undefined;
  const landed = landedOn && pending?.attempt
    ? { attempt: pending.attempt, conclusion: landedOn.conclusion ?? null } : undefined;
  const superseded = !standing.newest && !check && !receipt;
  return { check, write, receipt, landed, superseded };
}
