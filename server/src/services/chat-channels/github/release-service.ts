import { and, asc, desc, eq, gt, inArray, isNull, lte, or, sql } from "drizzle-orm";
import {
  chatActions,
  chatEndpoints,
  chatGitHubReleaseAlarms,
  chatGitHubReleaseEdges,
  chatGitHubReleaseHeadClaims,
  chatGitHubReleaseIntents,
  chatGitHubReleasePolicyApplications,
  chatGitHubReleases,
  chatGitHubReleaseTransfers,
  type Db,
} from "@paperclipai/db";
import type { GitHubReviewReleasePolicy } from "@paperclipai/shared";
import { HttpError } from "../../../errors.js";
import { logActivity } from "../../activity-log.js";
import { githubReleaseEffectClient } from "../../chat-github-client.js";
import { githubReviewAllowsBoardMetadata, githubReviewCheckTarget } from "../../chat-github-review-check-target.js";
import { GitHubPublicationLeaseLost, withGitHubPublicationLease } from "../../chat-github-publication-lease.js";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../../scoped-deadline-work.js";
import {
  FIRST_RELEASE_SEQUENCE,
  HANDOFF_CHECK,
  POLICY_APPLIED_CHECK,
  RELEASE_CHECK,
  RELEASE_INVESTIGATION_LIMIT,
  RELEASE_LABEL,
  REVIEW_CHECK,
  REVIEWED_LABEL,
  handoffTitle,
  headOwner,
  newestRun,
  parseReleaseProjection,
  policyAppliedTitle,
  releaseHeld,
  releaseKey,
  releaseLabels,
  releasePath,
  releasePolicyRevision,
  releaseTitle,
  suspendTitle,
  withdrawTitle,
  type ReleaseCheckRun,
  type ReleasePull,
} from "./release-decision.js";
import {
  RELEASE_WORK_KIND,
  acquireGitHubReleaseHeadClaim,
  appendGitHubReleaseEdge,
  githubRepositoryRelease,
  githubWriteFailure,
  stageGitHubReleaseWork,
  unresolvedGitHubReleasePcrWrites,
  type ReleaseScope,
} from "./release-ledger.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Lease = { fetch: typeof fetch; commit<R>(write: (tx: Transaction) => Promise<R>): Promise<R> };
type Release = typeof chatGitHubReleases.$inferSelect;
type Intent = typeof chatGitHubReleaseIntents.$inferSelect;
type Transfer = typeof chatGitHubReleaseTransfers.$inferSelect;
type Client = Awaited<ReturnType<typeof githubReleaseEffectClient>>;
type Gh = <T>(path: string, options?: { method?: string; body?: unknown }) => Promise<T>;
type Pull = ReleasePull & { nodeId: string; allowBoardMetadata: boolean };
type Outcome = "landed" | "rejected" | "not_sent" | "unknown";
type Step =
  | { kind: "done"; code: string; detail?: Record<string, unknown>; waitForPolicy?: true }
  | { kind: "again"; code: string; dueAt?: Date; detail?: Record<string, unknown> };

const LIVE_STATES = ["issuing", "announced", "standing", "suspended", "withdrawing"] as const;
const OPEN_INTENT = ["sending", "unknown"] as const;
const MAX_PAGES = 10;
const ISSUE_EVENT_KINDS = new Set(["convert_to_draft", "ready_for_review", "base_ref_changed",
  "head_ref_force_pushed", "closed", "reopened", "labeled", "unlabeled"]);
/** These GraphQL error types are GitHub refusing the mutation; that is final for the send. */
const GRAPHQL_REJECTIONS = new Set(["FORBIDDEN", "NOT_FOUND", "UNPROCESSABLE"]);
const RETRY_LIMIT = 8;
const READY_MUTATION = "mutation($id: ID!) { markPullRequestReadyForReview(input: { pullRequestId: $id }) { pullRequest { isDraft } } }";
const DRAFT_MUTATION = "mutation($id: ID!) { convertPullRequestToDraft(input: { pullRequestId: $id }) { pullRequest { isDraft } } }";
const backoff = (attempt: number) => new Date(Date.now() + Math.min(300_000, 1000 * 2 ** attempt));
/** A write GitHub did not take (401, 408, 429) is sent again after 60 s, doubling up to 3600 s, at most RETRY_LIMIT times. */
const notSentBackoff = (attempt: number) => new Date(Date.now() + Math.min(3_600_000, 60_000 * 2 ** attempt));
const UNSETTLED_APPLICATION = ["pending", "applied"];

class ReleaseReadUnknown extends Error {
  constructor(readonly code: string) { super(code); }
}

/**
 * Paperclip Review's native release step: reconcile one PR toward the state
 * its fresh reads say it should be in, one provider mutation per pass. Off by
 * default; a repository opts in with `release.mode`.
 */
export function githubReleaseService(db: Db, fetchImpl: typeof fetch = fetch) {
  async function alarm(tx: Transaction | Db, scope: Pick<ReleaseScope, "companyId" | "endpointId" | "repositoryId">
    & { pullNumber?: number | null }, input: { key: string; code: string; owner?: string; releaseId?: string | null;
    intentId?: string | null; detail?: Record<string, unknown> }) {
    await tx.insert(chatGitHubReleaseAlarms).values({ companyId: scope.companyId, endpointId: scope.endpointId,
      repositoryId: scope.repositoryId, pullNumber: scope.pullNumber ?? null, releaseId: input.releaseId ?? null,
      intentId: input.intentId ?? null, owner: input.owner ?? "release", code: input.code, alarmKey: input.key,
      detail: input.detail ?? {} }).onConflictDoNothing();
  }

  async function activity(tx: Transaction, release: Pick<Release, "companyId" | "id">, action: string,
    details: Record<string, unknown>) {
    await logActivity(tx as unknown as Db, { companyId: release.companyId, actorType: "system",
      actorId: "github-review-release", action, entityType: "chat_github_release", entityId: release.id, details });
  }

  /** Only a failure before transport, a 401, or GitHub's 408 or 429 proves GitHub did not act. */
  function classify(error: unknown): { outcome: Outcome; detail: Record<string, unknown> } {
    if (error instanceof GitHubPublicationLeaseLost) return { outcome: "unknown", detail: { code: "lease_lost" } };
    return githubWriteFailure(error);
  }

  async function maxPosition(scope: ReleaseScope, head?: string) {
    const [row] = await db.select({ value: sql<number>`coalesce(max(${chatGitHubReleaseEdges.position}), 0)` })
      .from(chatGitHubReleaseEdges).where(and(eq(chatGitHubReleaseEdges.endpointId, scope.endpointId),
        eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId),
        head ? eq(chatGitHubReleaseEdges.headSha, head) : eq(chatGitHubReleaseEdges.pullNumber, scope.pullNumber)));
    return Number(row?.value ?? 0);
  }

  async function reconcilePull(scope: ReleaseScope, lease: Lease, predecessor: string): Promise<Step> {
    const release = await githubRepositoryRelease(db, scope.endpointId, scope.repositoryId);
    const [endpoint] = await db.select().from(chatEndpoints).where(and(eq(chatEndpoints.id, scope.endpointId),
      eq(chatEndpoints.companyId, scope.companyId)));
    const pullFilter = and(eq(chatGitHubReleases.endpointId, scope.endpointId),
      eq(chatGitHubReleases.repositoryId, scope.repositoryId), eq(chatGitHubReleases.pullNumber, scope.pullNumber));
    const [live] = await db.select().from(chatGitHubReleases)
      .where(and(pullFilter, inArray(chatGitHubReleases.state, [...LIVE_STATES])));
    const openIntents = await db.select().from(chatGitHubReleaseIntents).where(and(
      eq(chatGitHubReleaseIntents.endpointId, scope.endpointId),
      eq(chatGitHubReleaseIntents.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseIntents.pullNumber, scope.pullNumber),
      inArray(chatGitHubReleaseIntents.state, [...OPEN_INTENT])));
    const [transfer] = await db.select().from(chatGitHubReleaseTransfers).where(and(
      eq(chatGitHubReleaseTransfers.endpointId, scope.endpointId),
      eq(chatGitHubReleaseTransfers.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseTransfers.pullNumber, scope.pullNumber))).orderBy(desc(chatGitHubReleaseTransfers.epoch)).limit(1);
    // Off: nothing, unless this PR still has something of ours to retire or settle.
    if (!release && !live && !openIntents.length && transfer?.toReleaser !== "self") return { kind: "done", code: "off" };
    if (!endpoint) return { kind: "done", code: "endpoint_missing" };
    // To retire or issue, the endpoint must be `active`. Otherwise the
    // obligation is kept and alarmed; nothing spins.
    if (endpoint.status !== "active") {
      await alarm(db, scope, { key: `endpoint:${endpoint.id}:${endpoint.status}`, code: "endpoint_not_active",
        detail: { status: endpoint.status } });
      return { kind: "done", code: "endpoint_not_active" };
    }
    const client = await githubReleaseEffectClient(db, scope.companyId, scope.endpointId, scope.repositoryId, lease.fetch);
    const repoPath = `/repos/${scope.repository.split("/").map(encodeURIComponent).join("/")}`;
    const gh: Gh = (path, options) => client.request(`${repoPath}${path}`, options);
    const appId = Number(endpoint.botExternalId);

    // Issue events are the record. A delivery only wakes this read.
    await ingestIssueEvents(scope, gh);
    const pull = await readPull(gh, scope);
    const botUserId = await readBotUserId(client, endpoint.botUsername);
    await giveUpClaims(scope, claim => pull.state !== "open" || pull.headSha !== claim.headSha);

    const policy = await readProjection(gh, release?.policyFile ?? null);
    const files = pull.changedFiles <= 99 ? await readFiles(gh, scope.pullNumber, pull.changedFiles) : null;
    const path = policy ? releasePath(policy.projection, pull, files) : { kind: "unknown" as const, reason: "no_projection" };
    // Only `release` takes ownership. `watch` never does, so it never owes a
    // handoff; an obligation left from an earlier `release` is retired as in `off`.
    const owner = release?.mode !== "release" ? "none" : path.kind === "ours" ? "self" : path.kind === "not_ours" ? "none" : null;
    const recorded = transfer?.toReleaser ?? "none";
    // Every change of owner opens a fresh transfer epoch, but only after the previous one drained.
    if (owner && owner !== recorded && transfer?.state !== "open") {
      const next = (transfer?.epoch ?? 0) + 1;
      const departing = recorded === "self";
      await lease.commit(async tx => {
        await tx.insert(chatGitHubReleaseTransfers).values({ companyId: scope.companyId, endpointId: scope.endpointId,
          repositoryId: scope.repositoryId, pullNumber: scope.pullNumber, epoch: next, fromReleaser: recorded,
          toReleaser: owner, state: departing ? "open" : "drained", drainedAt: departing ? null : new Date() })
          .onConflictDoNothing();
      });
      return { kind: "again", code: "transfer_opened", detail: { epoch: next, owner } };
    }

    // An open intent on the PR, on any head, fences it until positively settled.
    if (openIntents.length) return (await settleIntents(scope, lease, gh, openIntents, botUserId))
      ?? { kind: "again", code: "intents_settled" };
    if (live?.state === "withdrawing") return withdrawStep(scope, lease, gh, client, live, pull, release);
    if (transfer?.state === "open" && transfer.fromReleaser === "self") {
      // When ownership leaves this server: withdraw, wait for every write on
      // the PR to have an outcome, then acknowledge the epoch.
      if (live) return startWithdraw(lease, live, "not_ours", false);
      return drainAndHandoff(scope, lease, gh, client, transfer, pull);
    }
    if (transfer?.state === "open") return { kind: "done", code: "awaiting_other_releaser_handoff" };
    // Policy applications, and their acknowledgments, belong to `release` alone.
    const applications = policy && release?.mode === "release"
      ? await syncApplications(scope, gh, policy.defaultBranch, predecessor) : null;

    const evaluation = await evaluate(scope, gh, release, policy, pull, path, appId, botUserId);
    if (live) return liveStep(scope, lease, gh, client, live, pull, evaluation, release, policy, applications, transfer);
    if (!release) return { kind: "done", code: "off" };
    if (release.mode === "watch")
      return { kind: "done", code: "watch", detail: { wouldIssue: evaluation.issue === true, reason: evaluation.reason } };
    if (pull.state !== "open") return { kind: "done", code: "closed" };
    if (!pull.draft) {
      // A ready PR without a generation: a hand ready after one of ours is
      // returned to draft. Any other ready PR waits for cutover.
      const [previous] = await db.select().from(chatGitHubReleases).where(pullFilter)
        .orderBy(desc(chatGitHubReleases.createdAt)).limit(1);
      if (!previous || !release.readyMarks) return { kind: "done", code: previous ? "ready_without_release" : "awaiting_cutover" };
      const handReady = await latestEdge(scope, previous.edgePosition, edge => edge.kind === "ready_for_review"
        && edge.actorId !== String(botUserId));
      if (!handReady) return { kind: "done", code: "ready_without_release" };
      return sendDraftForHandReady(scope, lease, client, pull, handReady.sourceKey);
    }
    if (evaluation.issue !== true) return { kind: "done", code: "not_issued", detail: { reason: evaluation.reason } };
    // The wait is durable: the acknowledgment that settles the last application wakes it.
    if (!applications?.settled) return { kind: "done", code: "policy_application_pending", waitForPolicy: true };
    if (await blocked(scope, pull.headSha, botUserId)) return { kind: "done", code: "blocked" };
    return issue(scope, lease, pull, evaluation, policy!, applications, transfer, predecessor);
  }

  async function ingestIssueEvents(scope: ReleaseScope, gh: Gh) {
    type Event = { id: number; event: string; actor?: { id?: number } | null; label?: { name?: string } | null;
      created_at?: string };
    const rows: Event[] = [];
    for (let page = 1; ; page++) {
      if (page > MAX_PAGES) throw new ReleaseReadUnknown("issue_events_too_long");
      const batch = await gh<Event[]>(`/issues/${scope.pullNumber}/events?per_page=100&page=${page}`);
      rows.push(...batch);
      if (batch.length < 100) break;
    }
    const kept = rows.filter(row => ISSUE_EVENT_KINDS.has(row.event)).sort((a, b) => a.id - b.id);
    if (!kept.length) return;
    await db.transaction(async tx => {
      for (const row of kept)
        await appendGitHubReleaseEdge(tx, scope, { headSha: null, source: "issue_event", kind: row.event,
          sourceKey: String(row.id), actorId: row.actor?.id ? String(row.actor.id) : null,
          detail: { label: row.label?.name ?? null, createdAt: row.created_at ?? null } });
    });
  }

  async function readPull(gh: Gh, scope: ReleaseScope): Promise<Pull> {
    const raw = await gh<{ number: number; state: string; draft?: boolean; node_id: string; changed_files: number;
      head: { sha: string; repo?: { full_name?: string } | null };
      base: { ref: string; repo?: { id?: number; private?: boolean; visibility?: string } | null };
      labels: Array<{ name: string }>; user?: { login?: string } }>(`/pulls/${scope.pullNumber}`);
    return { number: raw.number, state: raw.state, draft: raw.draft === true, nodeId: raw.node_id,
      allowBoardMetadata: githubReviewAllowsBoardMetadata(raw, scope.repositoryId),
      headSha: raw.head.sha, headRepository: raw.head.repo?.full_name ?? null, repository: scope.repository,
      baseRef: raw.base.ref, labels: raw.labels.map(label => label.name), changedFiles: raw.changed_files,
      authorLogin: raw.user?.login ?? "" };
  }

  async function readFiles(gh: Gh, number: number, expected: number) {
    const files = await gh<Array<{ filename: string }>>(`/pulls/${number}/files?per_page=100`);
    return files.length === expected ? files.map(file => file.filename) : null;
  }

  async function readBotUserId(client: Client, login: string | null) {
    if (!login) throw new ReleaseReadUnknown("bot_login_missing");
    const user = await client.request<{ id?: number; type?: string; login?: string }>(`/users/${encodeURIComponent(login)}`);
    if (user.type !== "Bot" || user.login !== login || !Number.isSafeInteger(user.id)) throw new ReleaseReadUnknown("bot_identity");
    return user.id!;
  }

  /** Read the default branch's tip once; the projection must name that tip's `.mergify.yml` blob. */
  async function readProjection(gh: Gh, policyFile: string | null) {
    if (!policyFile) return null;
    const repo = await gh<{ default_branch: string }>("");
    const branch = await gh<{ commit: { sha: string } }>(`/branches/${encodeURIComponent(repo.default_branch)}`);
    const tip = branch.commit.sha;
    const fileRef = (path: string) => `/contents/${path.split("/").map(encodeURIComponent).join("/")}?ref=${tip}`;
    let file: { content?: string; encoding?: string };
    let source: { sha?: string };
    try {
      file = await gh(fileRef(policyFile));
      source = await gh(fileRef(".mergify.yml"));
    } catch (error) {
      if (error instanceof HttpError && (error.details as { providerStatus?: number } | undefined)?.providerStatus === 404)
        return null;
      throw error;
    }
    if (file.encoding !== "base64" || typeof file.content !== "string") return null;
    const projection = parseReleaseProjection(Buffer.from(file.content, "base64").toString("utf8"));
    if (!projection || projection.source.blobSha !== source.sha) return null;
    return { projection, tip, defaultBranch: repo.default_branch, revision: releasePolicyRevision(projection) };
  }
  type Policy = NonNullable<Awaited<ReturnType<typeof readProjection>>>;

  /**
   * Called in the transaction that acknowledges an application. When no
   * application is left unsettled, every reconcile that recorded a wait for
   * policy is queued again and its wait is consumed. A waiter commits under a
   * lock on the unsettled rows (see `dispatch`), so it either sees this
   * acknowledgment or is seen by it.
   */
  async function wakePolicyWaiters(tx: Transaction, scope: Omit<ReleaseScope, "pullNumber">, applicationId: string) {
    const [unsettled] = await tx.select({ id: chatGitHubReleasePolicyApplications.id }).from(chatGitHubReleasePolicyApplications)
      .where(and(eq(chatGitHubReleasePolicyApplications.endpointId, scope.endpointId),
        eq(chatGitHubReleasePolicyApplications.repositoryId, scope.repositoryId),
        inArray(chatGitHubReleasePolicyApplications.state, UNSETTLED_APPLICATION))).limit(1);
    if (unsettled) return;
    const waiters = await tx.select({ id: chatActions.id, payload: chatActions.payload }).from(chatActions).where(and(
      eq(chatActions.endpointId, scope.endpointId), eq(chatActions.kind, RELEASE_WORK_KIND),
      sql`${chatActions.payload}->>'repositoryId' = ${scope.repositoryId}`,
      sql`${chatActions.result}->>'waitsForPolicy' = 'true'`));
    for (const waiter of waiters) {
      const pullNumber = Number(waiter.payload.pullNumber);
      if (Number.isSafeInteger(pullNumber) && pullNumber > 0)
        await stageGitHubReleaseWork(tx, { ...scope, pullNumber }, `wake:${scope.repositoryId}:${pullNumber}:${applicationId}`);
      await tx.update(chatActions).set({ result: sql`${chatActions.result} || '{"waitsForPolicy":false}'::jsonb`,
        updatedAt: new Date() }).where(eq(chatActions.id, waiter.id));
    }
  }

  /**
   * Each policy-changing commit on the default branch gets its own durable
   * application, ordered by epoch. Issuance waits until every application is
   * acknowledged and is decided against the current tip.
   */
  async function syncApplications(scope: ReleaseScope, gh: Gh, defaultBranch: string, predecessor: string) {
    const commits = await gh<Array<{ sha: string }>>(
      `/commits?sha=${encodeURIComponent(defaultBranch)}&path=.mergify.yml&per_page=100`);
    const appFilter = and(eq(chatGitHubReleasePolicyApplications.endpointId, scope.endpointId),
      eq(chatGitHubReleasePolicyApplications.repositoryId, scope.repositoryId));
    const known = await db.select().from(chatGitHubReleasePolicyApplications).where(appFilter)
      .orderBy(asc(chatGitHubReleasePolicyApplications.epoch));
    const fresh: string[] = [];
    if (!known.length) {
      if (!commits[0]) throw new ReleaseReadUnknown("policy_history_empty");
    } else {
      const shas = new Set(known.map(row => row.commitSha));
      let found = false;
      for (const commit of commits) {
        if (shas.has(commit.sha)) { found = true; break; }
        fresh.unshift(commit.sha);
      }
      if (!found) throw new ReleaseReadUnknown("policy_history_gap");
    }
    if (!known.length || fresh.length)
      await db.transaction(async tx => {
        if (!known.length) {
          await tx.insert(chatGitHubReleasePolicyApplications).values({ companyId: scope.companyId,
            endpointId: scope.endpointId, repositoryId: scope.repositoryId, commitSha: commits[0]!.sha, epoch: 1,
            state: "baseline" }).onConflictDoNothing();
          return;
        }
        let epoch = known[known.length - 1]!.epoch;
        for (const sha of fresh) {
          const [row] = await tx.insert(chatGitHubReleasePolicyApplications).values({ companyId: scope.companyId,
            endpointId: scope.endpointId, repositoryId: scope.repositoryId, commitSha: sha, epoch: ++epoch,
            state: "pending" }).onConflictDoNothing().returning();
          if (row) await stageGitHubReleaseWork(tx, { ...scope, pullNumber: null, applicationId: row.id },
            `pol:${scope.repositoryId}:${row.id}`);
        }
      });
    const rows = await db.select().from(chatGitHubReleasePolicyApplications).where(appFilter);
    // The earliest unsettled application is driven again when no work for it is queued, for example
    // after it paused outside `release`.
    const first = rows.filter(row => UNSETTLED_APPLICATION.includes(row.state)).sort((a, b) => a.epoch - b.epoch)[0];
    if (first) {
      const [queued] = await db.select({ id: chatActions.id }).from(chatActions).where(and(
        eq(chatActions.endpointId, scope.endpointId), eq(chatActions.kind, RELEASE_WORK_KIND),
        sql`${chatActions.payload}->>'applicationId' = ${first.id}`, pending)).limit(1);
      if (!queued) await db.transaction(tx => stageGitHubReleaseWork(tx, { ...scope, pullNumber: null, applicationId: first.id },
        `pol:${scope.repositoryId}:${first.id}:resume:${predecessor}`));
    }
    return { epoch: Math.max(...rows.map(row => row.epoch)),
      settled: rows.every(row => row.state === "baseline" || row.state === "acknowledged") };
  }

  type Evaluation = { issue: boolean | null; reason: string; held: boolean; required: string[]; path: string | null;
    releaser: { appId: number; botUserId: number } | null };

  async function evaluate(scope: ReleaseScope, gh: Gh, release: GitHubReviewReleasePolicy | null, policy: Policy | null,
    pull: Pull, path: ReturnType<typeof releasePath>, appId: number, botUserId: number): Promise<Evaluation> {
    const none = { held: false, required: [], releaser: null, path: null };
    if (pull.state !== "open") return { ...none, issue: false, reason: "closed" };
    if (pull.headRepository?.toLowerCase() !== scope.repository.toLowerCase()) return { ...none, issue: false, reason: "fork_head" };
    if (!policy || !release) return { ...none, issue: null, reason: "projection_unbound" };
    if (path.kind !== "ours") return { ...none, issue: path.kind === "unknown" ? null : false, reason: path.reason };
    const held = releaseHeld(policy.projection, pull);
    const common = { held, required: path.required, releaser: path.releaser, path: path.path };
    if (path.releaser.appId !== appId || path.releaser.botUserId !== botUserId)
      return { ...common, issue: null, reason: "releaser_pins_differ" };
    // Issue only when this server is the projection's only releaser.
    if (policy.projection.releasers.some(item => item.appId !== appId || item.botUserId !== botUserId))
      return { ...common, issue: false, reason: "not_single_releaser" };
    if (!release.paths.some(entry => entry.base === pull.baseRef && entry.path === path.path))
      return { ...common, issue: false, reason: "path_not_listed" };
    if (held) return { ...common, issue: false, reason: "held" };
    // The newest Paperclip Review result on the head must be a success.
    const suites = await gh<{ total_count: number }>(`/commits/${pull.headSha}/check-suites?per_page=1`);
    const newest = newestRun(await listRuns(gh, pull.headSha, REVIEW_CHECK), REVIEW_CHECK, appId, suites.total_count);
    if (await unresolvedPcrIntent(scope, pull.headSha)) return { ...common, issue: null, reason: "pcr_intent_unresolved" };
    if (newest.kind === "unknown") return { ...common, issue: null, reason: newest.reason };
    if (newest.kind === "none" || newest.run.conclusion !== "success") return { ...common, issue: false, reason: "review_not_passing" };
    // The pass must be this PR's own result: the run's external id is bound to the PR number and head.
    const { externalId } = githubReviewCheckTarget({ repositoryId: scope.repositoryId, endpointId: scope.endpointId,
      number: pull.number, headSha: pull.headSha, appId: String(appId) }, pull.allowBoardMetadata, []);
    if (newest.run.external_id !== externalId) return { ...common, issue: false, reason: "review_result_of_other_pr" };
    // The head's owner is the lowest-numbered open PR on it, from GitHub's full list.
    const open = await listOpenPulls(gh);
    const pathLabel = path.label.toLowerCase();
    const mine = pull.labels.some(label => label.toLowerCase() === pathLabel);
    if (open.some(other => other.headSha === pull.headSha && other.number !== pull.number
      && (other.baseRef !== pull.baseRef || other.labels.includes(pathLabel) !== mine)))
      return { ...common, issue: false, reason: "same_head_conflict" };
    if (headOwner(open, pull.headSha) !== pull.number) {
      // A PR that does not own its head gives up a claim it took for a write, once nothing of its own is in flight.
      if (release.mode === "release") await giveUpClaims(scope, claim => claim.headSha === pull.headSha);
      return { ...common, issue: false, reason: "head_owned_by_other_pr" };
    }
    return { ...common, issue: true, reason: "lines_hold" };
  }

  async function listRuns(gh: Gh, head: string, name: string) {
    const runs: ReleaseCheckRun[] = [];
    for (let page = 1; ; page++) {
      if (page > MAX_PAGES) throw new ReleaseReadUnknown("check_runs_too_long");
      const batch = await gh<{ check_runs: ReleaseCheckRun[] }>(
        `/commits/${head}/check-runs?check_name=${encodeURIComponent(name)}&filter=all&per_page=100&page=${page}`);
      runs.push(...batch.check_runs);
      if (batch.check_runs.length < 100) return runs;
    }
  }

  async function listOpenPulls(gh: Gh) {
    const pulls: Array<{ number: number; headSha: string; baseRef: string; labels: string[] }> = [];
    for (let page = 1; ; page++) {
      if (page > MAX_PAGES) throw new ReleaseReadUnknown("open_pulls_too_long");
      const batch = await gh<Array<{ number: number; head: { sha: string }; base: { ref: string };
        labels?: Array<{ name: string }> }>>(`/pulls?state=open&per_page=100&page=${page}`);
      pulls.push(...batch.map(row => ({ number: row.number, headSha: row.head.sha, baseRef: row.base.ref,
        labels: (row.labels ?? []).map(label => label.name.toLowerCase()) })));
      if (batch.length < 100) return pulls;
    }
  }

  /** The review result is unknown while the latest Paperclip Review edge on the head is an intent or an unknown outcome. */
  async function unresolvedPcrIntent(scope: ReleaseScope, head: string) {
    const [latest] = await db.select({ kind: chatGitHubReleaseEdges.kind }).from(chatGitHubReleaseEdges).where(and(
      eq(chatGitHubReleaseEdges.endpointId, scope.endpointId), eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseEdges.headSha, head), eq(chatGitHubReleaseEdges.source, "pcr")))
      .orderBy(desc(chatGitHubReleaseEdges.position)).limit(1);
    return latest?.kind === "pcr_intent" || latest?.kind === "pcr_unknown";
  }

  async function latestEdge(scope: ReleaseScope, after: number,
    match: (edge: typeof chatGitHubReleaseEdges.$inferSelect) => boolean) {
    const edges = await db.select().from(chatGitHubReleaseEdges).where(and(
      eq(chatGitHubReleaseEdges.endpointId, scope.endpointId), eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseEdges.pullNumber, scope.pullNumber), gt(chatGitHubReleaseEdges.position, after)))
      .orderBy(desc(chatGitHubReleaseEdges.position));
    return edges.find(match) ?? null;
  }

  /** A deliberate draft blocks re-issue on that head until a later hand ready, or a new head. */
  async function blocked(scope: ReleaseScope, head: string, botUserId: number) {
    const [last] = await db.select().from(chatGitHubReleases).where(and(eq(chatGitHubReleases.endpointId, scope.endpointId),
      eq(chatGitHubReleases.repositoryId, scope.repositoryId), eq(chatGitHubReleases.pullNumber, scope.pullNumber),
      eq(chatGitHubReleases.headSha, head))).orderBy(desc(chatGitHubReleases.createdAt)).limit(1);
    if (!last || last.blocking !== 1) return false;
    const [withdrawal] = await db.select({ value: sql<number>`coalesce(max(${chatGitHubReleaseEdges.position}), 0)` })
      .from(chatGitHubReleaseEdges).where(and(eq(chatGitHubReleaseEdges.endpointId, scope.endpointId),
        eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId), eq(chatGitHubReleaseEdges.pullNumber, scope.pullNumber),
        lte(chatGitHubReleaseEdges.createdAt, last.updatedAt)));
    return !(await latestEdge(scope, Number(withdrawal?.value ?? 0), edge => edge.kind === "ready_for_review"
      && edge.actorId !== String(botUserId)));
  }

  /** Any later edge that changes what a generation rests on invalidates it, even if since reverted. */
  async function invalidation(scope: ReleaseScope, generation: Release, holdLabels: string[], pathLabel: string) {
    const edges = await db.select().from(chatGitHubReleaseEdges).where(and(
      eq(chatGitHubReleaseEdges.endpointId, scope.endpointId), eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseEdges.pullNumber, scope.pullNumber), gt(chatGitHubReleaseEdges.position, generation.edgePosition)))
      .orderBy(asc(chatGitHubReleaseEdges.position));
    for (const edge of edges) {
      const label = String(edge.detail.label ?? "").toLowerCase();
      if (edge.source === "pcr") {
        if (edge.headSha === generation.headSha && edge.kind !== "pcr_pass") return { reason: "review_changed", blocking: false };
        continue;
      }
      if (edge.kind === "convert_to_draft") return { reason: "made_draft", blocking: true };
      if (edge.kind === "ready_for_review" && edge.actorId !== generation.releaserUserId) return { reason: "hand_ready", blocking: false };
      if (edge.kind === "base_ref_changed") return { reason: "new_base", blocking: false };
      if (edge.kind === "head_ref_force_pushed") return { reason: "new_head", blocking: false };
      if (edge.kind === "closed") return { reason: "closed", blocking: false };
      if ((edge.kind === "labeled" || edge.kind === "unlabeled") && label === pathLabel) return { reason: "path_changed", blocking: false };
      if ((edge.kind === "labeled" || edge.kind === "unlabeled") && holdLabels.includes(label)) return { reason: "held", blocking: false };
    }
    return null;
  }

  async function liveStep(scope: ReleaseScope, lease: Lease, gh: Gh, client: Client, generation: Release, pull: Pull,
    evaluation: Evaluation, release: GitHubReviewReleasePolicy | null, policy: Policy | null,
    applications: { epoch: number; settled: boolean } | null, transfer: Transfer | undefined): Promise<Step> {
    const intents = await generationIntents(generation.id);
    const readySent = intents.some(intent => intent.kind === "ready" && intent.state !== "not_sent");
    if (pull.state !== "open") return startWithdraw(lease, generation, "closed", false);
    if (pull.headSha !== generation.headSha) return startWithdraw(lease, generation, "new_head", false);
    if (pull.baseRef !== generation.baseRef) return startWithdraw(lease, generation, "new_base", false);
    const base = policy?.projection.bases[generation.baseRef];
    const changed = await invalidation(scope, generation, base?.hold.labels.map(label => label.toLowerCase()) ?? [],
      (base?.release?.label ?? generation.path).toLowerCase());
    if (evaluation.held || changed?.reason === "held") {
      if (evaluation.held) return holdStep(scope, lease, gh, client, generation, readySent);
      return startWithdraw(lease, generation, "hold_changed", false);
    }
    if (changed) return startWithdraw(lease, generation, changed.reason, changed.blocking);
    if (!policy || policy.revision !== generation.policyRevision) return startWithdraw(lease, generation, "policy_changed", false);
    if ((transfer?.epoch ?? 0) !== generation.transferEpoch) return startWithdraw(lease, generation, "ownership_changed", false);
    if (evaluation.issue === false) return startWithdraw(lease, generation, evaluation.reason, false);
    if (evaluation.issue === null) {
      await alarm(db, scope, { key: `unknown:${generation.id}:${evaluation.reason}`, code: "release_decision_unknown",
        releaseId: generation.id, detail: { reason: evaluation.reason } });
      return { kind: "done", code: "decision_unknown", detail: { reason: evaluation.reason } };
    }
    if (generation.state !== "issuing") return { kind: "done", code: generation.state };
    // Never release under a superseded application: issuance pauses until every one is acknowledged.
    if (!applications?.settled || applications.epoch !== generation.policyEpoch)
      return applications?.settled ? startWithdraw(lease, generation, "policy_changed", false)
        : { kind: "done", code: "policy_application_pending", waitForPolicy: true };
    return issueStep(scope, lease, gh, client, generation, pull, intents, release!);
  }

  async function generationIntents(releaseId: string) {
    return db.select().from(chatGitHubReleaseIntents).where(eq(chatGitHubReleaseIntents.releaseId, releaseId))
      .orderBy(asc(chatGitHubReleaseIntents.createdAt));
  }

  const landedIn = (intents: Intent[], kind: string, target?: string) => intents.some(intent => intent.kind === kind
    && (target === undefined || intent.target === target)
    && (intent.state === "landed" || (intent.state === "resolved" && intent.outcome?.landed === true)));

  async function issue(scope: ReleaseScope, lease: Lease, pull: ReleasePull, evaluation: Evaluation, policy: Policy,
    applications: { epoch: number }, transfer: Transfer | undefined, predecessor: string): Promise<Step> {
    const restsOn = Math.max(await maxPosition(scope), await maxPosition(scope, pull.headSha));
    return lease.commit(async (tx): Promise<Step> => {
      // The claim is the database's write token for the head. A PR takes it before its first write
      // and gives it up only from its own reconcile, once nothing of its own is in flight on the head.
      const claim = await acquireGitHubReleaseHeadClaim(tx, { ...scope, headSha: pull.headSha });
      if (!claim.allowed) {
        await alarm(tx, scope, { key: `refused:${pull.number}:${pull.headSha}`, code: "same_head_refused",
          detail: { owner: claim.owner, head: pull.headSha } });
        return { kind: "done", code: "claim_held_by_other_pr", detail: { owner: claim.owner } };
      }
      const [{ count }] = await tx.select({ count: sql<number>`count(*)::int` }).from(chatGitHubReleases).where(and(
        eq(chatGitHubReleases.endpointId, scope.endpointId), eq(chatGitHubReleases.repositoryId, scope.repositoryId),
        eq(chatGitHubReleases.pullNumber, pull.number), eq(chatGitHubReleases.headSha, pull.headSha)));
      const sequence = FIRST_RELEASE_SEQUENCE + Number(count);
      const [row] = await tx.insert(chatGitHubReleases).values({ companyId: scope.companyId, endpointId: scope.endpointId,
        repositoryId: scope.repositoryId, repository: scope.repository, pullNumber: pull.number, headSha: pull.headSha,
        baseRef: pull.baseRef, path: evaluation.path!, releaseKey: releaseKey(pull.number, pull.headSha, sequence), sequence,
        policyRevision: policy.revision, policyEpoch: applications.epoch, transferEpoch: transfer?.epoch ?? 0,
        required: evaluation.required, appId: String(evaluation.releaser!.appId),
        releaserUserId: String(evaluation.releaser!.botUserId), edgePosition: restsOn, state: "issuing", step: "release_run" })
        .returning();
      await activity(tx, row!, "chat_github.release_recorded", { releaseKey: row!.releaseKey, pullNumber: pull.number,
        headSha: pull.headSha, predecessor });
      return { kind: "again", code: "recorded", detail: { releaseKey: row!.releaseKey } };
    });
  }

  /**
   * Gives up this PR's open claims that `stale` selects, each only while the
   * PR has nothing in flight on that head. The row lock orders this against
   * a PCR intent, which re-checks the claim in its own transaction.
   */
  async function giveUpClaims(scope: ReleaseScope, stale: (claim: typeof chatGitHubReleaseHeadClaims.$inferSelect) => boolean) {
    const held = await db.select().from(chatGitHubReleaseHeadClaims).where(and(
      eq(chatGitHubReleaseHeadClaims.endpointId, scope.endpointId), eq(chatGitHubReleaseHeadClaims.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseHeadClaims.pullNumber, scope.pullNumber), isNull(chatGitHubReleaseHeadClaims.endedAt)));
    for (const claim of held.filter(stale))
      await db.transaction(async tx => {
        const [locked] = await tx.select().from(chatGitHubReleaseHeadClaims).where(and(
          eq(chatGitHubReleaseHeadClaims.id, claim.id), isNull(chatGitHubReleaseHeadClaims.endedAt))).for("update");
        if (!locked || await claimBusy(tx, scope, claim.pullNumber, claim.headSha)) return;
        await tx.update(chatGitHubReleaseHeadClaims).set({ endedAt: new Date() }).where(eq(chatGitHubReleaseHeadClaims.id, claim.id));
      });
  }

  /**
   * A claim is kept while its PR has, on the head, a live generation, an open
   * intent, or a PCR write with no outcome.
   */
  async function claimBusy(tx: Transaction, scope: ReleaseScope, pullNumber: number, head: string) {
    const [live] = await tx.select({ id: chatGitHubReleases.id }).from(chatGitHubReleases).where(and(
      eq(chatGitHubReleases.endpointId, scope.endpointId), eq(chatGitHubReleases.repositoryId, scope.repositoryId),
      eq(chatGitHubReleases.pullNumber, pullNumber), eq(chatGitHubReleases.headSha, head),
      inArray(chatGitHubReleases.state, [...LIVE_STATES]))).limit(1);
    if (live) return true;
    const [intent] = await tx.select({ id: chatGitHubReleaseIntents.id }).from(chatGitHubReleaseIntents).where(and(
      eq(chatGitHubReleaseIntents.endpointId, scope.endpointId), eq(chatGitHubReleaseIntents.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseIntents.pullNumber, pullNumber), eq(chatGitHubReleaseIntents.headSha, head),
      inArray(chatGitHubReleaseIntents.state, [...OPEN_INTENT]))).limit(1);
    if (intent) return true;
    // A queued PCR check or publication is not in flight: it passes the guard, and its intent
    // re-checks the claim in the transaction that records it.
    return (await unresolvedGitHubReleasePcrWrites(tx, { ...scope, pullNumber, headSha: head })).length > 0;
  }

  /** Issuance: the release run, both labels after any other reserved label is removed, then the ready mark. Each is read back. */
  async function issueStep(scope: ReleaseScope, lease: Lease, gh: Gh, client: Client, generation: Release, pull: Pull,
    intents: Intent[], release: GitHubReviewReleasePolicy): Promise<Step> {
    const [reviewed, own] = releaseLabels(generation.headSha, generation.releaseKey) as [string, string];
    const marker = `${generation.releaseKey}:release:1`;
    if (!landedIn(intents, "release_run", marker)) {
      const record = { id: generation.releaseKey, repositoryId: scope.repositoryId, pr: generation.pullNumber,
        head: generation.headSha, base: generation.baseRef, path: generation.path, policy: generation.policyRevision,
        required: generation.required };
      return send(scope, lease, client, generation, { kind: "release_run", target: marker, headSha: generation.headSha },
        () => gh<ReleaseCheckRun>("/check-runs", { method: "POST", body: { name: RELEASE_CHECK, head_sha: generation.headSha,
          external_id: marker, status: "completed", conclusion: "success",
          output: { title: releaseTitle(generation.releaseKey, generation.baseRef, generation.path, generation.policyRevision),
            summary: "```json\n" + JSON.stringify(record) + "\n```" } } }),
        run => run?.external_id === marker && run.conclusion === "success");
    }
    const stale = pull.labels.filter(label => (RELEASE_LABEL.test(label) || REVIEWED_LABEL.test(label))
      && label !== reviewed && label !== own);
    if (stale.length) return removeLabel(scope, lease, gh, client, generation, stale[0]!);
    const reserved = pull.labels.filter(label => RELEASE_LABEL.test(label) || REVIEWED_LABEL.test(label));
    if (!(reserved.length === 2 && reserved.includes(reviewed) && reserved.includes(own))) {
      if (landedIn(intents, "labels_add")) return startWithdraw(lease, generation, "labels_changed", false);
      return send(scope, lease, client, generation, { kind: "labels_add", target: `${reviewed},${own}`, headSha: generation.headSha },
        () => gh<Array<{ name: string }>>(`/issues/${generation.pullNumber}/labels`, { method: "POST", body: { labels: [reviewed, own] } }),
        rows => Array.isArray(rows) && [reviewed, own].every(name => rows.some(row => row.name === name)));
    }
    if (!release.readyMarks) {
      await lease.commit(async tx => {
        await tx.update(chatGitHubReleases).set({ state: "standing", step: "standing", version: generation.version + 1,
          updatedAt: new Date() }).where(and(eq(chatGitHubReleases.id, generation.id), eq(chatGitHubReleases.version, generation.version)));
        await activity(tx, generation, "chat_github.release_standing", { releaseKey: generation.releaseKey });
      });
      return { kind: "done", code: "standing" };
    }
    if (intents.some(intent => intent.kind === "ready" && intent.state !== "not_sent")) {
      // After the ready lands: its actor, the head, base, path and labels once more.
      const actor = await latestEdge(scope, generation.edgePosition, edge => edge.kind === "ready_for_review");
      if (pull.draft || actor?.actorId !== generation.releaserUserId)
        return startWithdraw(lease, generation, "ready_mismatch", pull.draft);
      await lease.commit(async tx => {
        await tx.update(chatGitHubReleases).set({ state: "announced", step: "announced", version: generation.version + 1,
          updatedAt: new Date() }).where(and(eq(chatGitHubReleases.id, generation.id), eq(chatGitHubReleases.version, generation.version)));
        await activity(tx, generation, "chat_github.released", { releaseKey: generation.releaseKey });
      });
      return { kind: "done", code: "announced" };
    }
    // Before the ready intent: a PR that is already ready aborts the issuance,
    // and the newest release run must be this generation's success.
    if (!pull.draft) return startWithdraw(lease, generation, "ready_before_send", false);
    const newest = newestRun(await listRuns(gh, generation.headSha, RELEASE_CHECK), RELEASE_CHECK, Number(generation.appId), 0);
    if (newest.kind !== "run" || newest.run.external_id !== marker || newest.run.conclusion !== "success")
      return startWithdraw(lease, generation, "release_run_not_newest", false);
    return send(scope, lease, client, generation, { kind: "ready", target: generation.releaseKey, headSha: generation.headSha,
      readBefore: { edgePosition: await maxPosition(scope) } },
      () => client.request<GraphqlReply>("/graphql", { method: "POST", body: { query: READY_MUTATION, variables: { id: pull.nodeId } } }),
      graphqlLanded("markPullRequestReadyForReview", false));
  }

  type GraphqlReply = { data?: Record<string, { pullRequest?: { isDraft?: boolean } } | null>; errors?: Array<{ type?: string }> };
  function graphqlLanded(field: string, draft: boolean) {
    return (body: GraphqlReply): boolean | "rejected" => {
      if (body?.errors?.length)
        return body.errors.some(error => GRAPHQL_REJECTIONS.has(String(error.type))) ? "rejected" : false;
      return body?.data?.[field]?.pullRequest?.isDraft === draft;
    };
  }

  async function removeLabel(scope: ReleaseScope, lease: Lease, gh: Gh, client: Client, generation: Release, label: string) {
    // GitHub's 404 for this DELETE means the label is not on the PR, which is what the write is for.
    return send(scope, lease, client, generation, { kind: "label_remove", target: label, headSha: generation.headSha },
      () => gh<unknown>(`/issues/${generation.pullNumber}/labels/${encodeURIComponent(label)}`, { method: "DELETE" })
        .catch(error => {
          if (error instanceof HttpError && (error.details as { providerStatus?: number } | undefined)?.providerStatus === 404)
            return null;
          throw error;
        }),
      () => true);
  }

  /**
   * Every mutation: commit the intent under the PR's lease with the
   * authority revision, make one provider call, then commit its outcome.
   */
  async function send<T>(scope: ReleaseScope, lease: Lease, client: Client, generation: Release | null,
    input: { kind: string; target: string; headSha: string; readBefore?: Record<string, unknown> },
    call: () => Promise<T>, verify: (body: T) => boolean | "rejected"): Promise<Step> {
    if ((await client.currentAuthorityRevision()) !== client.authorityRevision) return { kind: "again", code: "authority_changed" };
    // A write GitHub did not take is sent again later, a bounded number of times. Each
    // not-sent attempt keeps its backoff, so another wake of the PR does not send it early.
    const [{ notSent, waitUntil }] = await db.select({ notSent: sql<number>`count(*)::int`,
      waitUntil: sql<string | null>`max(${chatGitHubReleaseIntents.nextReadAt})` }).from(chatGitHubReleaseIntents).where(and(
      eq(chatGitHubReleaseIntents.endpointId, scope.endpointId), eq(chatGitHubReleaseIntents.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseIntents.pullNumber, generation?.pullNumber ?? scope.pullNumber),
      eq(chatGitHubReleaseIntents.kind, input.kind), eq(chatGitHubReleaseIntents.target, input.target),
      generation ? eq(chatGitHubReleaseIntents.releaseId, generation.id) : isNull(chatGitHubReleaseIntents.releaseId),
      eq(chatGitHubReleaseIntents.state, "not_sent")));
    if (Number(notSent) >= RETRY_LIMIT) {
      await alarm(db, scope, { key: `not_sent:${generation?.id ?? "none"}:${input.kind}:${input.target}`,
        code: "release_effect_not_sent", releaseId: generation?.id, detail: { kind: input.kind, target: input.target } });
      return { kind: "done", code: "effect_not_sent_exhausted", detail: { kind: input.kind } };
    }
    if (waitUntil && Date.parse(waitUntil) > Date.now())
      return { kind: "again", code: "intent_not_sent_waiting", dueAt: new Date(waitUntil), detail: { kind: input.kind } };
    const intent = await lease.commit(async tx => {
      if (generation) {
        const [current] = await tx.select({ version: chatGitHubReleases.version }).from(chatGitHubReleases)
          .where(eq(chatGitHubReleases.id, generation.id)).for("update");
        if (current?.version !== generation.version) return null;
      }
      const [row] = await tx.insert(chatGitHubReleaseIntents).values({ companyId: scope.companyId,
        endpointId: scope.endpointId, repositoryId: scope.repositoryId, pullNumber: generation?.pullNumber ?? scope.pullNumber,
        headSha: input.headSha, releaseId: generation?.id ?? null, kind: input.kind, target: input.target,
        authorityRevision: client.authorityRevision,
        readBefore: { ...(input.readBefore ?? {}), ...(generation ? { phase: generation.state } : {}) },
        state: "sending" }).returning();
      return row!;
    });
    if (!intent) return { kind: "again", code: "stale_generation" };
    let outcome: Outcome;
    let detail: Record<string, unknown>;
    try {
      const verdict = verify(await call());
      outcome = verdict === true ? "landed" : verdict === "rejected" ? "rejected" : "unknown";
      detail = verdict === true ? { confirmed: true } : { code: verdict === "rejected" ? "graphql_rejected" : "reply_mismatch" };
    } catch (error) {
      ({ outcome, detail } = classify(error));
    }
    return finishIntent(scope, lease, intent, generation, outcome, detail, Number(notSent));
  }

  async function finishIntent(scope: ReleaseScope, lease: Lease, intent: Intent, generation: Release | null,
    outcome: Outcome, detail: Record<string, unknown>, notSentBefore = 0): Promise<Step> {
    // An unknown write is read again after its backoff; a not-sent write is sent again after its own.
    const nextReadAt = outcome === "unknown" ? backoff(0) : outcome === "not_sent" ? notSentBackoff(notSentBefore) : null;
    await lease.commit(async tx => {
      await tx.update(chatGitHubReleaseIntents).set({ state: outcome, outcome: detail,
        nextReadAt, updatedAt: new Date() })
        .where(eq(chatGitHubReleaseIntents.id, intent.id));
      const [current] = generation ? await tx.select().from(chatGitHubReleases).where(eq(chatGitHubReleases.id, generation.id)) : [];
      if (outcome === "rejected") {
        // Final for the send: the generation is withdrawn, the head blocked, an alarm stored.
        await alarm(tx, scope, { key: `rejected:${intent.id}`, code: "release_effect_rejected", releaseId: generation?.id,
          intentId: intent.id, detail: { kind: intent.kind, ...detail } });
        if (current) {
          // A rejected cleanup write never ends the withdrawal: the generation stays `withdrawing`,
          // live and fenced, and the rejected write is not sent again until the owner resolves it.
          const cleanup = current.state === "withdrawing";
          await tx.update(chatGitHubReleases).set({ state: "withdrawing",
            reason: cleanup ? current.reason : "effect_rejected", blocking: 1, version: current.version + 1,
            updatedAt: new Date() }).where(eq(chatGitHubReleases.id, current.id));
          await activity(tx, current, cleanup ? "chat_github.release_cleanup_rejected" : "chat_github.release_withdrawing",
            { releaseKey: current.releaseKey, reason: "effect_rejected", kind: intent.kind });
        }
      } else if (current) {
        await tx.update(chatGitHubReleases).set({ version: current.version + 1, updatedAt: new Date() })
          .where(eq(chatGitHubReleases.id, current.id));
      }
    });
    if (outcome === "unknown") return { kind: "again", code: "intent_unknown", dueAt: nextReadAt!, detail: { kind: intent.kind } };
    if (outcome === "not_sent")
      return { kind: "again", code: "intent_not_sent", dueAt: nextReadAt!, detail: { kind: intent.kind, ...detail } };
    return { kind: "again", code: `intent_${outcome}`, detail: { kind: intent.kind } };
  }

  /**
   * Settle open intents from exact evidence only: the run with this marker,
   * the labels as read, or a ready or draft event by our bot after the
   * intent. No timer ends the fence; after the bounded reads it stays, alarmed.
   */
  async function settleIntents(scope: ReleaseScope, lease: Lease, gh: Gh, intents: Intent[], botUserId: number): Promise<Step | null> {
    let next = null as Date | null;
    let fenced = false;
    for (const intent of intents) {
      if (intent.investigations >= RELEASE_INVESTIGATION_LIMIT) { fenced = true; continue; }
      if (intent.nextReadAt && intent.nextReadAt.getTime() > Date.now()) {
        fenced = true;
        next = !next || intent.nextReadAt < next ? intent.nextReadAt : next;
        continue;
      }
      const found = await evidence(scope, gh, intent, botUserId);
      const [generation] = intent.releaseId
        ? await db.select().from(chatGitHubReleases).where(eq(chatGitHubReleases.id, intent.releaseId)) : [];
      if (found) {
        await finishIntent(scope, lease, intent, generation ?? null, "landed", { evidence: found });
        continue;
      }
      fenced = true;
      const investigations = intent.investigations + 1;
      const readAt = investigations >= RELEASE_INVESTIGATION_LIMIT ? null : backoff(investigations);
      await lease.commit(async tx => {
        await tx.update(chatGitHubReleaseIntents).set({ state: "unknown", investigations, nextReadAt: readAt,
          updatedAt: new Date() }).where(eq(chatGitHubReleaseIntents.id, intent.id));
        if (!readAt)
          await alarm(tx, scope, { key: `unresolved:${intent.id}`, code: "release_intent_unresolved",
            releaseId: intent.releaseId, intentId: intent.id, detail: { kind: intent.kind, target: intent.target } });
      });
      if (readAt) next = !next || readAt < next ? readAt : next;
    }
    if (!fenced) return null;
    return next ? { kind: "again", code: "fenced", dueAt: next } : { kind: "done", code: "fenced_alarmed" };
  }

  async function evidence(scope: ReleaseScope, gh: Gh, intent: Intent, botUserId: number) {
    const runName = ({ release_run: RELEASE_CHECK, failure_run: RELEASE_CHECK, suspend_run: RELEASE_CHECK,
      handoff_run: HANDOFF_CHECK, policy_ack: POLICY_APPLIED_CHECK } as Record<string, string>)[intent.kind];
    if (runName) {
      const run = (await listRuns(gh, intent.headSha, runName)).find(item => item.external_id === intent.target
        && item.name === runName);
      return run ? { runId: run.id } : null;
    }
    if (intent.kind === "labels_add" || intent.kind === "label_remove") {
      const pull = await readPull(gh, { ...scope, pullNumber: intent.pullNumber });
      const wanted = intent.target.split(",");
      return intent.kind === "labels_add"
        ? (wanted.every(name => pull.labels.includes(name)) ? { labels: wanted } : null)
        : (!pull.labels.includes(intent.target) ? { absent: intent.target } : null);
    }
    if (intent.kind === "ready" || intent.kind === "draft") {
      const [edge] = await db.select().from(chatGitHubReleaseEdges).where(and(
        eq(chatGitHubReleaseEdges.endpointId, scope.endpointId), eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId),
        eq(chatGitHubReleaseEdges.pullNumber, intent.pullNumber),
        eq(chatGitHubReleaseEdges.kind, intent.kind === "ready" ? "ready_for_review" : "convert_to_draft"),
        eq(chatGitHubReleaseEdges.actorId, String(botUserId)),
        gt(chatGitHubReleaseEdges.position, Number(intent.readBefore.edgePosition ?? 0)))).limit(1);
      return edge ? { eventId: edge.sourceKey } : null;
    }
    return null;
  }

  async function startWithdraw(lease: Lease, generation: Release, reason: string, blocking: boolean): Promise<Step> {
    await lease.commit(async tx => {
      await tx.update(chatGitHubReleases).set({ state: "withdrawing", step: "failure_run", reason,
        blocking: blocking ? 1 : generation.blocking, version: generation.version + 1, updatedAt: new Date() })
        .where(and(eq(chatGitHubReleases.id, generation.id), eq(chatGitHubReleases.version, generation.version)));
      await activity(tx, generation, "chat_github.release_withdrawing", { releaseKey: generation.releaseKey, reason });
    });
    return { kind: "again", code: "withdrawing", detail: { reason } };
  }

  /** A new failure run, draft, `reviewed-<head>` off, `release-<ID>` off last, then `withdrawn`. */
  async function withdrawStep(scope: ReleaseScope, lease: Lease, gh: Gh, client: Client, generation: Release, pull: Pull,
    release: GitHubReviewReleasePolicy | null): Promise<Step> {
    const intents = await generationIntents(generation.id);
    const marker = `${generation.releaseKey}:withdraw:1`;
    const reason = generation.reason ?? "withdrawn";
    // A cleanup write GitHub rejected keeps the withdrawal open and alarmed until the owner resolves it.
    const rejected = intents.find(intent => intent.state === "rejected" && intent.readBefore.phase === "withdrawing");
    if (rejected) return { kind: "done", code: "withdrawal_write_rejected", detail: { kind: rejected.kind } };
    if (landedIn(intents, "release_run") && !landedIn(intents, "failure_run"))
      return send(scope, lease, client, generation, { kind: "failure_run", target: marker, headSha: generation.headSha },
        () => gh<ReleaseCheckRun>("/check-runs", { method: "POST", body: { name: RELEASE_CHECK, head_sha: generation.headSha,
          external_id: marker, status: "completed", conclusion: "failure",
          output: { title: withdrawTitle(generation.releaseKey, generation.pullNumber, reason),
            summary: `Release ${generation.releaseKey} no longer stands: ${reason}.` } } }),
        run => run?.external_id === marker && run.conclusion === "failure");
    const readySent = intents.some(intent => intent.kind === "ready" && intent.state !== "not_sent");
    if (release?.readyMarks && readySent && !["made_draft", "closed"].includes(reason) && pull.state === "open"
      && !pull.draft && !landedIn(intents, "draft"))
      return send(scope, lease, client, generation, { kind: "draft", target: generation.releaseKey, headSha: generation.headSha,
        readBefore: { edgePosition: await maxPosition(scope) } },
        () => client.request<GraphqlReply>("/graphql", { method: "POST", body: { query: DRAFT_MUTATION, variables: { id: pull.nodeId } } }),
        graphqlLanded("convertPullRequestToDraft", true));
    const [reviewed, own] = releaseLabels(generation.headSha, generation.releaseKey) as [string, string];
    const otherRelease = pull.labels.some(label => RELEASE_LABEL.test(label) && label !== own);
    if (pull.labels.includes(reviewed) && !otherRelease) return removeLabel(scope, lease, gh, client, generation, reviewed);
    if (pull.labels.includes(own)) return removeLabel(scope, lease, gh, client, generation, own);
    await lease.commit(async tx => {
      await tx.update(chatGitHubReleases).set({ state: "withdrawn", step: "withdrawn", version: generation.version + 1,
        updatedAt: new Date() }).where(and(eq(chatGitHubReleases.id, generation.id), eq(chatGitHubReleases.version, generation.version)));
      await activity(tx, generation, "chat_github.release_withdrawn", { releaseKey: generation.releaseKey, reason });
      // The commit that sets `withdrawn` queues the next reconcile of this PR and of the PRs refused on its head.
      await stageGitHubReleaseWork(tx, scope, `step:${scope.repositoryId}:${scope.pullNumber}:${generation.id}:withdrawn`);
      const waiting = await tx.select({ pullNumber: chatGitHubReleaseAlarms.pullNumber }).from(chatGitHubReleaseAlarms).where(and(
        eq(chatGitHubReleaseAlarms.endpointId, scope.endpointId), eq(chatGitHubReleaseAlarms.repositoryId, scope.repositoryId),
        eq(chatGitHubReleaseAlarms.code, "same_head_refused"), sql`${chatGitHubReleaseAlarms.detail}->>'head' = ${generation.headSha}`,
        isNull(chatGitHubReleaseAlarms.resolvedAt)));
      for (const row of waiting)
        if (row.pullNumber) await stageGitHubReleaseWork(tx, { ...scope, pullNumber: row.pullNumber },
          `step:${scope.repositoryId}:${row.pullNumber}:${generation.id}:successor`);
    });
    return { kind: "done", code: "withdrawn", detail: { reason } };
  }

  /**
   * Hold. With no ready intent it withdraws. After one, a neutral suspend run
   * goes first. Run claims are not read here, so the generation stays
   * suspended and an alarm is stored.
   */
  async function holdStep(scope: ReleaseScope, lease: Lease, gh: Gh, client: Client, generation: Release, readySent: boolean): Promise<Step> {
    if (!readySent) return startWithdraw(lease, generation, "held", false);
    if (generation.state === "suspended") return { kind: "done", code: "suspended" };
    const marker = `${generation.releaseKey}:suspend:1`;
    if (!landedIn(await generationIntents(generation.id), "suspend_run"))
      return send(scope, lease, client, generation, { kind: "suspend_run", target: marker, headSha: generation.headSha },
        () => gh<ReleaseCheckRun>("/check-runs", { method: "POST", body: { name: RELEASE_CHECK, head_sha: generation.headSha,
          external_id: marker, status: "completed", conclusion: "neutral",
          output: { title: suspendTitle(generation.releaseKey, generation.pullNumber), summary: "Held." } } }),
        run => run?.external_id === marker && run.conclusion === "neutral");
    await lease.commit(async tx => {
      await tx.update(chatGitHubReleases).set({ state: "suspended", step: "suspended", version: generation.version + 1,
        updatedAt: new Date() }).where(and(eq(chatGitHubReleases.id, generation.id), eq(chatGitHubReleases.version, generation.version)));
      await alarm(tx, scope, { key: `suspended:${generation.id}`, code: "release_suspended_claims_unread", owner: "ci",
        releaseId: generation.id });
    });
    return { kind: "done", code: "suspended" };
  }

  /** Acknowledges an ownership epoch once every write on the PR, on any head, has an outcome. */
  async function drainAndHandoff(scope: ReleaseScope, lease: Lease, gh: Gh, client: Client, transfer: Transfer,
    pull: ReleasePull): Promise<Step> {
    const [last] = await db.select().from(chatGitHubReleases).where(and(eq(chatGitHubReleases.endpointId, scope.endpointId),
      eq(chatGitHubReleases.repositoryId, scope.repositoryId), eq(chatGitHubReleases.pullNumber, scope.pullNumber)))
      .orderBy(desc(chatGitHubReleases.createdAt)).limit(1);
    const marker = `handoff:${scope.pullNumber}:${transfer.epoch}`;
    const sent = await db.select().from(chatGitHubReleaseIntents).where(and(
      eq(chatGitHubReleaseIntents.endpointId, scope.endpointId), eq(chatGitHubReleaseIntents.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseIntents.kind, "handoff_run"), eq(chatGitHubReleaseIntents.target, marker)));
    const ack = landedIn(sent, "handoff_run", marker);
    // A rejected handoff is final for the send: the epoch stays open and alarmed until the owner resolves it.
    if (!ack && sent.some(intent => intent.state === "rejected"))
      return { kind: "done", code: "handoff_rejected", detail: { epoch: transfer.epoch } };
    if (!ack) {
      // Paperclip Review's own writes on the PR, on every head and attempt, are inside the drain too.
      const unresolved = await unresolvedGitHubReleasePcrWrites(db, scope);
      if (unresolved.length) {
        for (const write of unresolved)
          await alarm(db, scope, { key: `pcr:${scope.pullNumber}:${write.attemptKey}`, code: "release_drain_pcr_unresolved",
            detail: { attemptKey: write.attemptKey, headSha: write.headSha, outcome: write.outcome, epoch: transfer.epoch } });
        // An outcome or a resolution edge wakes this PR again.
        return { kind: "done", code: "drain_waits_on_pcr_writes", detail: { writes: unresolved.length } };
      }
    }
    if (!ack)
      return send(scope, lease, client, null, { kind: "handoff_run", target: marker, headSha: pull.headSha },
        () => gh<ReleaseCheckRun>("/check-runs", { method: "POST", body: { name: HANDOFF_CHECK, head_sha: pull.headSha,
          external_id: marker, status: "completed", conclusion: "neutral",
          output: { title: handoffTitle(scope.pullNumber, pull.headSha, last?.releaseKey ?? null, transfer.epoch),
            summary: "Every write this releaser made on the pull request has an outcome." } } }),
        run => run?.external_id === marker);
    await lease.commit(async tx => {
      await tx.update(chatGitHubReleaseTransfers).set({ state: "drained", drainedAt: new Date() })
        .where(eq(chatGitHubReleaseTransfers.id, transfer.id));
    });
    return { kind: "again", code: "handoff_drained", detail: { epoch: transfer.epoch } };
  }

  /** A hand ready is counted once by its event id, and the PR is returned to draft. */
  async function sendDraftForHandReady(scope: ReleaseScope, lease: Lease, client: Client, pull: Pull, eventId: string): Promise<Step> {
    const [prior] = await db.select().from(chatGitHubReleaseIntents).where(and(
      eq(chatGitHubReleaseIntents.endpointId, scope.endpointId), eq(chatGitHubReleaseIntents.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseIntents.pullNumber, scope.pullNumber), eq(chatGitHubReleaseIntents.kind, "draft"),
      eq(chatGitHubReleaseIntents.target, `hand_ready:${eventId}`), sql`${chatGitHubReleaseIntents.state} <> 'not_sent'`)).limit(1);
    if (prior) return { kind: "done", code: "hand_ready_counted" };
    return send(scope, lease, client, null, { kind: "draft", target: `hand_ready:${eventId}`, headSha: pull.headSha,
      readBefore: { edgePosition: await maxPosition(scope) } },
      () => client.request<GraphqlReply>("/graphql", { method: "POST", body: { query: DRAFT_MUTATION, variables: { id: pull.nodeId } } }),
      graphqlLanded("convertPullRequestToDraft", true));
  }

  /**
   * One policy application: serialized by epoch, applied against the current
   * tip, then acknowledged with a public run on its own commit.
   */
  async function processApplication(scope: Omit<ReleaseScope, "pullNumber">, applicationId: string, lease: Lease): Promise<Step> {
    const [application] = await db.select().from(chatGitHubReleasePolicyApplications)
      .where(eq(chatGitHubReleasePolicyApplications.id, applicationId));
    if (!application || application.state === "acknowledged" || application.state === "baseline")
      return { kind: "done", code: "application_settled" };
    const [earlier] = await db.select().from(chatGitHubReleasePolicyApplications).where(and(
      eq(chatGitHubReleasePolicyApplications.endpointId, scope.endpointId),
      eq(chatGitHubReleasePolicyApplications.repositoryId, scope.repositoryId),
      sql`${chatGitHubReleasePolicyApplications.epoch} < ${application.epoch}`,
      inArray(chatGitHubReleasePolicyApplications.state, ["pending", "applied"]))).limit(1);
    // The acknowledgment of the earlier application queues this one again.
    if (earlier) return { kind: "done", code: "application_waits_for_earlier" };
    const release = await githubRepositoryRelease(db, scope.endpointId, scope.repositoryId);
    // Only `release` applies or acknowledges; the next reconcile in `release` drives this application again.
    if (release?.mode !== "release") return { kind: "done", code: "application_paused" };
    const client = await githubReleaseEffectClient(db, scope.companyId, scope.endpointId, scope.repositoryId, lease.fetch);
    const repoPath = `/repos/${scope.repository.split("/").map(encodeURIComponent).join("/")}`;
    const gh: Gh = (path, options) => client.request(`${repoPath}${path}`, options);
    const pscope = { ...scope, pullNumber: 0 };
    if (application.state === "pending") {
      const policy = await readProjection(gh, release?.policyFile ?? null);
      await lease.commit(async tx => {
        // Each PR the database holds a generation or a claim for is decided again. No PR list comes from GitHub.
        const pulls = new Set<number>();
        for (const row of await tx.select({ pullNumber: chatGitHubReleases.pullNumber }).from(chatGitHubReleases).where(and(
          eq(chatGitHubReleases.endpointId, scope.endpointId), eq(chatGitHubReleases.repositoryId, scope.repositoryId),
          inArray(chatGitHubReleases.state, [...LIVE_STATES])))) pulls.add(row.pullNumber);
        for (const row of await tx.select({ pullNumber: chatGitHubReleaseHeadClaims.pullNumber }).from(chatGitHubReleaseHeadClaims)
          .where(and(eq(chatGitHubReleaseHeadClaims.endpointId, scope.endpointId),
            eq(chatGitHubReleaseHeadClaims.repositoryId, scope.repositoryId), isNull(chatGitHubReleaseHeadClaims.endedAt))))
          pulls.add(row.pullNumber);
        for (const pullNumber of pulls)
          await stageGitHubReleaseWork(tx, { ...scope, pullNumber }, `pol:${scope.repositoryId}:${application.id}:${pullNumber}`);
        await tx.update(chatGitHubReleasePolicyApplications).set({ state: "applied",
          appliedRevision: policy?.revision ?? "unbound", appliedTipSha: policy?.tip ?? null, updatedAt: new Date() })
          .where(eq(chatGitHubReleasePolicyApplications.id, application.id));
        await logActivity(tx as unknown as Db, { companyId: scope.companyId, actorType: "system",
          actorId: "github-review-release", action: "chat_github.release_policy_applied",
          entityType: "chat_github_release_policy_application", entityId: application.id,
          details: { epoch: application.epoch, commitSha: application.commitSha, revision: policy?.revision ?? null,
            pulls: [...pulls] } });
      });
      return { kind: "again", code: "application_applied" };
    }
    const marker = `policy:${application.id}`;
    const sent = await db.select().from(chatGitHubReleaseIntents).where(and(
      eq(chatGitHubReleaseIntents.endpointId, scope.endpointId), eq(chatGitHubReleaseIntents.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseIntents.kind, "policy_ack"), eq(chatGitHubReleaseIntents.target, marker)));
    if (landedIn(sent, "policy_ack", marker)) {
      await lease.commit(async tx => {
        await tx.update(chatGitHubReleasePolicyApplications).set({ state: "acknowledged", acknowledgedAt: new Date(),
          updatedAt: new Date() }).where(eq(chatGitHubReleasePolicyApplications.id, application.id));
        const [next] = await tx.select().from(chatGitHubReleasePolicyApplications).where(and(
          eq(chatGitHubReleasePolicyApplications.endpointId, scope.endpointId),
          eq(chatGitHubReleasePolicyApplications.repositoryId, scope.repositoryId),
          eq(chatGitHubReleasePolicyApplications.epoch, application.epoch + 1)));
        if (next) await stageGitHubReleaseWork(tx, { ...scope, pullNumber: null, applicationId: next.id },
          `pol:${scope.repositoryId}:${next.id}:after:${application.id}`);
        await wakePolicyWaiters(tx, scope, application.id);
      });
      return { kind: "done", code: "application_acknowledged" };
    }
    // A rejected acknowledgment is final for the send: the application stays unsettled and alarmed.
    if (sent.some(intent => intent.state === "rejected")) return { kind: "done", code: "application_ack_rejected" };
    const ack = sent.find(intent => intent.state === "sending" || intent.state === "unknown");
    if (ack) return (await settleIntents(pscope, lease, gh, [ack], 0)) ?? { kind: "again", code: "ack_settled" };
    return send(pscope, lease, client, null, { kind: "policy_ack", target: marker, headSha: application.commitSha },
      () => gh<ReleaseCheckRun>("/check-runs", { method: "POST", body: { name: POLICY_APPLIED_CHECK,
        head_sha: application.commitSha, external_id: marker, status: "completed", conclusion: "success",
        output: { title: policyAppliedTitle(application.appliedRevision ?? "unbound", application.epoch),
          summary: `Applied against the default branch at ${application.appliedTipSha ?? "an unreadable tip"}.` } } }),
      run => run?.external_id === marker);
  }

  async function dispatch(actionId: string, canContinue: () => boolean = () => true) {
    if (!canContinue()) return;
    const [action] = await db.select().from(chatActions)
      .where(and(eq(chatActions.id, actionId), eq(chatActions.kind, RELEASE_WORK_KIND))).limit(1);
    if (!action || ["processed", "cancelled"].includes(action.status)) return;
    if (action.status === "failed" && action.result?.retryable !== true) return;
    const payload = action.payload as { repositoryId: string; repository: string; pullNumber: number | null; applicationId?: string };
    const scope = { companyId: action.companyId, endpointId: action.endpointId, repositoryId: payload.repositoryId,
      repository: payload.repository };
    const guardedFetch: typeof fetch = (input, init) => {
      if (!canContinue()) throw new GitHubPublicationLeaseLost();
      return fetchImpl(input, init);
    };
    let leased = false;
    await withGitHubPublicationLease(db, { ...scope, number: payload.pullNumber ?? 0 }, guardedFetch, async lease => {
      leased = true;
      const [fresh] = await db.select().from(chatActions).where(eq(chatActions.id, actionId));
      if (!fresh || ["processed", "cancelled"].includes(fresh.status)) return;
      const attempts = Number(fresh.result?.attempts ?? 0);
      let step: Step;
      try {
        step = payload.applicationId
          ? await processApplication(scope, payload.applicationId, lease)
          : await reconcilePull({ ...scope, pullNumber: payload.pullNumber! }, lease, actionId);
      } catch (error) {
        if (error instanceof GitHubPublicationLeaseLost || !canContinue()) return;
        const next = attempts + 1;
        const code = error instanceof ReleaseReadUnknown ? error.code : "release_read_failed";
        await lease.commit(async tx => {
          // Exhausted work inserts its alarm in the same transaction.
          if (next >= RETRY_LIMIT)
            await alarm(tx, { ...scope, pullNumber: payload.pullNumber }, { key: `exhausted:${actionId}`,
              code: "release_work_exhausted", detail: { code } });
          await tx.update(chatActions).set({ status: "failed", result: { attempts: next, retryable: next < RETRY_LIMIT,
            retryAt: backoff(next).toISOString(), code, ...(next >= RETRY_LIMIT ? { alarm: `exhausted:${actionId}` } : {}) },
            updatedAt: new Date() }).where(eq(chatActions.id, actionId));
        });
        return;
      }
      await lease.commit(async tx => {
        // A wait for policy is recorded on this item, under a lock on the unsettled applications.
        // If none is left by the time the lock is held, the PR is decided again instead.
        let waits = false;
        if (step.kind === "done" && step.waitForPolicy) {
          const unsettled = await tx.select({ id: chatGitHubReleasePolicyApplications.id })
            .from(chatGitHubReleasePolicyApplications).where(and(
              eq(chatGitHubReleasePolicyApplications.endpointId, scope.endpointId),
              eq(chatGitHubReleasePolicyApplications.repositoryId, scope.repositoryId),
              inArray(chatGitHubReleasePolicyApplications.state, UNSETTLED_APPLICATION))).for("update");
          waits = unsettled.length > 0;
          if (!waits) step = { kind: "again", code: "policy_settled_meanwhile" };
        }
        await tx.update(chatActions).set({ status: "processed",
          result: { code: step.code, ...(step.detail ?? {}), ...(waits ? { waitsForPolicy: true } : {}) },
          updatedAt: new Date() }).where(eq(chatActions.id, actionId));
        // Each successor is inserted in the transaction that ends its predecessor.
        if (step.kind === "again")
          await stageGitHubReleaseWork(tx, { ...scope, pullNumber: payload.pullNumber,
            ...(payload.applicationId ? { applicationId: payload.applicationId } : {}) },
            `step:${scope.repositoryId}:${payload.pullNumber ?? payload.applicationId}:${actionId}`, step.dueAt);
      });
    });
    if (!leased)
      await db.update(chatActions).set({ result: { ...(action.result ?? {}), retryAt: new Date(Date.now() + 5_000).toISOString() },
        updatedAt: new Date() }).where(eq(chatActions.id, actionId));
  }

  const pending = and(eq(chatActions.kind, RELEASE_WORK_KIND), or(eq(chatActions.status, "received"),
    and(eq(chatActions.status, "failed"), sql`${chatActions.result}->>'retryable' = 'true'`)));
  const due = and(pending, sql`(${chatActions.result}->>'retryAt' is null or (${chatActions.result}->>'retryAt')::timestamptz <= now())`);

  async function processPending(limit = 20) {
    const rows = await db.select({ id: chatActions.id }).from(chatActions).where(due).orderBy(asc(chatActions.createdAt)).limit(limit);
    for (const row of rows) await dispatch(row.id);
    return rows.length;
  }

  /** The repository's full name, as the release work for it recorded it. */
  async function repositoryName(tx: Transaction, endpointId: string, repositoryId: string) {
    const [row] = await tx.select({ payload: chatActions.payload }).from(chatActions).where(and(
      eq(chatActions.endpointId, endpointId), eq(chatActions.kind, RELEASE_WORK_KIND),
      sql`${chatActions.payload}->>'repositoryId' = ${repositoryId}`)).orderBy(desc(chatActions.createdAt)).limit(1);
    return typeof row?.payload.repository === "string" ? row.payload.repository : null;
  }

  /**
   * The owner's audited resolution of a fenced intent, or of a write GitHub
   * rejected. `landed: false` on a rejected write lets it be sent again.
   */
  async function resolveIntent(input: { companyId: string; intentId: string; landed: boolean; actorUserId: string; note: string }) {
    return db.transaction(async tx => {
      const [intent] = await tx.select().from(chatGitHubReleaseIntents).where(and(
        eq(chatGitHubReleaseIntents.id, input.intentId), eq(chatGitHubReleaseIntents.companyId, input.companyId),
        inArray(chatGitHubReleaseIntents.state, [...OPEN_INTENT, "rejected"]))).for("update");
      if (!intent) return null;
      await tx.update(chatGitHubReleaseIntents).set({ state: "resolved", nextReadAt: null, updatedAt: new Date(),
        outcome: { landed: input.landed, resolvedBy: input.actorUserId, note: input.note } })
        .where(eq(chatGitHubReleaseIntents.id, intent.id));
      await tx.update(chatGitHubReleaseAlarms).set({ resolvedAt: new Date() })
        .where(and(eq(chatGitHubReleaseAlarms.intentId, intent.id), isNull(chatGitHubReleaseAlarms.resolvedAt)));
      await logActivity(tx as unknown as Db, { companyId: intent.companyId, actorType: "user", actorId: input.actorUserId,
        action: "chat_github.release_intent_resolved", entityType: "chat_github_release_intent", entityId: intent.id,
        details: { landed: input.landed, kind: intent.kind, note: input.note } });
      const repository = await repositoryName(tx, intent.endpointId, intent.repositoryId);
      const base = { companyId: intent.companyId, endpointId: intent.endpointId, repositoryId: intent.repositoryId };
      if (repository && intent.kind === "policy_ack")
        await stageGitHubReleaseWork(tx, { ...base, repository, pullNumber: null,
          applicationId: intent.target.replace(/^policy:/, "") }, `resolved:${intent.repositoryId}:${intent.id}`);
      else if (repository)
        await stageGitHubReleaseWork(tx, { ...base, repository, pullNumber: intent.pullNumber },
          `resolved:${intent.repositoryId}:${intent.id}`);
      return intent.id;
    });
  }

  /**
   * The owner's audited resolution of a Paperclip Review write with no
   * outcome. Its resolution edge settles the write for the drain and wakes
   * the PR's reconcile.
   */
  async function resolvePcrWrite(input: { companyId: string; endpointId: string; repositoryId: string; pullNumber: number;
    attemptKey: string; landed: boolean; actorUserId: string; note: string }) {
    return db.transaction(async tx => {
      const writes = await unresolvedGitHubReleasePcrWrites(tx, input);
      const write = writes.find(item => item.attemptKey === input.attemptKey);
      const [endpoint] = await tx.select({ id: chatEndpoints.id }).from(chatEndpoints)
        .where(and(eq(chatEndpoints.id, input.endpointId), eq(chatEndpoints.companyId, input.companyId)));
      const repository = await repositoryName(tx, input.endpointId, input.repositoryId);
      if (!write || !endpoint || !repository) return null;
      const scope = { companyId: input.companyId, endpointId: input.endpointId, repositoryId: input.repositoryId,
        repository, pullNumber: input.pullNumber };
      await appendGitHubReleaseEdge(tx, scope, { headSha: write.headSha, source: "pcr", kind: "pcr_resolved",
        sourceKey: `${input.attemptKey}:resolved`, actorId: null,
        detail: { landed: input.landed, resolvedBy: input.actorUserId, note: input.note } });
      await tx.update(chatGitHubReleaseAlarms).set({ resolvedAt: new Date() }).where(and(
        eq(chatGitHubReleaseAlarms.endpointId, input.endpointId),
        eq(chatGitHubReleaseAlarms.alarmKey, `pcr:${input.pullNumber}:${input.attemptKey}`),
        isNull(chatGitHubReleaseAlarms.resolvedAt)));
      await logActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "user", actorId: input.actorUserId,
        action: "chat_github.release_pcr_write_resolved", entityType: "chat_github_release_pcr_write",
        entityId: `${input.repositoryId}:${input.pullNumber}:${input.attemptKey}`,
        details: { landed: input.landed, headSha: write.headSha, note: input.note } });
      return input.attemptKey;
    });
  }

  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    type Entry = { id: string; companyId: string; endpointId: string; dueAt: number };
    type Scope = { companyId: string; endpointId: string };
    const entry = (row: typeof chatActions.$inferSelect): Entry => ({ id: row.id, companyId: row.companyId,
      endpointId: row.endpointId, dueAt: row.result?.retryAt ? Date.parse(String(row.result.retryAt)) : 0 });
    return registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.chatGitHubReleases,
      decodeScope: (hint: string): Scope | undefined => hint === "*" ? undefined : JSON.parse(hint) as Scope,
      matches: (value: Entry, scope?: Scope) => !scope || (value.companyId === scope.companyId && value.endpointId === scope.endpointId),
      // Restart rebuilds every received or retryable item from the database.
      load: async (scope?: Scope) => (await db.select().from(chatActions).where(and(pending,
        scope ? eq(chatActions.companyId, scope.companyId) : undefined,
        scope ? eq(chatActions.endpointId, scope.endpointId) : undefined)).orderBy(asc(chatActions.id))).map(entry),
      check: async (value: Entry, signal?: AbortSignal) => {
        const [row] = await db.select().from(chatActions).where(and(pending, eq(chatActions.id, value.id)));
        if (!row) return null;
        const current = entry(row);
        if (current.dueAt > Date.now() || !canRun() || signal?.aborted) return current;
        await dispatch(row.id, () => canRun() && !signal?.aborted);
        const [remaining] = await db.select().from(chatActions).where(and(pending, eq(chatActions.id, value.id)));
        return remaining ? entry(remaining) : null;
      },
    }, canRun);
  }

  return { dispatch, processPending, resolveIntent, resolvePcrWrite, register };
}
