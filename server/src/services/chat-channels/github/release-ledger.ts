import { and, eq, isNull } from "drizzle-orm";
import {
  chatActions,
  chatGitHubConfigurations,
  chatGitHubReleaseAlarms,
  chatGitHubReleaseEdges,
  chatGitHubReleaseHeadClaims,
  type Db,
} from "@paperclipai/db";
import { HttpError } from "../../../errors.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { githubReleasePolicy } from "./release-decision.js";

type Writer = Pick<Db, "select" | "insert" | "update">;
type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

export type ReleaseScope = {
  companyId: string;
  endpointId: string;
  repositoryId: string;
  repository: string;
  pullNumber: number;
};

export const RELEASE_WORK_KIND = "github_review_release";

/** What a GitHub write's failure proves about the write. */
export type GitHubWriteOutcome = "rejected" | "not_sent" | "unknown";

/**
 * Only a failure before transport, a 401, or GitHub's 408 or 429 proves that
 * GitHub did not act: those are `not_sent` and safe to send again later. Any
 * other 4xx is GitHub refusing the write. Everything else may have landed.
 */
export function githubWriteFailure(error: unknown): { outcome: GitHubWriteOutcome; detail: Record<string, unknown> } {
  if (error instanceof HttpError) {
    const details = (error.details && typeof error.details === "object" ? error.details : {}) as
      { providerStatus?: number; code?: string };
    const status = details.providerStatus;
    if (status === 401 || status === 408 || status === 429) return { outcome: "not_sent", detail: { status } };
    if (status && status >= 400 && status < 500) return { outcome: "rejected", detail: { status, message: error.message } };
    if (error.status === 403 && !status) return { outcome: "not_sent", detail: { code: "invalid_request_path" } };
    return { outcome: "unknown", detail: { status: status ?? null, code: details.code ?? null } };
  }
  return { outcome: "unknown", detail: { code: "transport" } };
}

/** A Paperclip Review write refused because another open PR holds the head's claim. */
export class GitHubReleaseHeadOwned extends Error {
  constructor(readonly owner: number) { super("github_review_head_owned"); }
}

const PCR_SETTLED = new Set(["pcr_pass", "pcr_non_pass", "pcr_not_landed"]);

/**
 * PCR writes on a PR, across every attempt and head, that have no outcome
 * yet: an intent with no outcome, or an unknown outcome nobody resolved.
 */
export async function unresolvedGitHubReleasePcrWrites(
  db: Pick<Db, "select">,
  scope: Pick<ReleaseScope, "companyId" | "endpointId" | "repositoryId" | "pullNumber"> & { headSha?: string },
) {
  const edges = await db.select().from(chatGitHubReleaseEdges).where(and(
    eq(chatGitHubReleaseEdges.companyId, scope.companyId), eq(chatGitHubReleaseEdges.endpointId, scope.endpointId),
    eq(chatGitHubReleaseEdges.repositoryId, scope.repositoryId),
    eq(chatGitHubReleaseEdges.pullNumber, scope.pullNumber), eq(chatGitHubReleaseEdges.source, "pcr"),
    scope.headSha ? eq(chatGitHubReleaseEdges.headSha, scope.headSha) : undefined));
  const byKey = new Map(edges.map(edge => [edge.sourceKey, edge]));
  return edges.filter(edge => edge.kind === "pcr_intent").flatMap(edge => {
    const attemptKey = edge.sourceKey.replace(/:intent$/, "");
    const outcome = byKey.get(`${attemptKey}:outcome`);
    if (byKey.has(`${attemptKey}:resolved`) || (outcome && PCR_SETTLED.has(outcome.kind))) return [];
    return [{ attemptKey, headSha: edge.headSha, outcome: outcome?.kind ?? null }];
  });
}

/**
 * Takes the head's claim for a PR, or reports the open PR that holds it. The
 * partial unique index keeps one open claim per head; the row lock orders
 * this against a claim being given up.
 */
export async function acquireGitHubReleaseHeadClaim(
  tx: Writer,
  scope: { companyId: string; endpointId: string; repositoryId: string; pullNumber: number; headSha: string },
): Promise<{ allowed: true } | { allowed: false; owner: number }> {
  const held = () => tx.select({ pullNumber: chatGitHubReleaseHeadClaims.pullNumber }).from(chatGitHubReleaseHeadClaims)
    .where(and(eq(chatGitHubReleaseHeadClaims.companyId, scope.companyId),
      eq(chatGitHubReleaseHeadClaims.endpointId, scope.endpointId),
      eq(chatGitHubReleaseHeadClaims.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseHeadClaims.headSha, scope.headSha), isNull(chatGitHubReleaseHeadClaims.endedAt)))
    .limit(1).for("update");
  let [claim] = await held();
  if (!claim) {
    await tx.insert(chatGitHubReleaseHeadClaims).values({ companyId: scope.companyId, endpointId: scope.endpointId,
      repositoryId: scope.repositoryId, headSha: scope.headSha, pullNumber: scope.pullNumber }).onConflictDoNothing();
    [claim] = await held();
  }
  return claim?.pullNumber === scope.pullNumber ? { allowed: true } : { allowed: false, owner: claim?.pullNumber ?? 0 };
}

/** The repository's release policy, or null when the step is `off` (or absent). */
export async function githubRepositoryRelease(db: Writer, scope: Pick<ReleaseScope, "companyId" | "endpointId" | "repositoryId">) {
  const [config] = await db.select({ configuration: chatGitHubConfigurations.configuration })
    .from(chatGitHubConfigurations).where(and(eq(chatGitHubConfigurations.companyId, scope.companyId),
      eq(chatGitHubConfigurations.endpointId, scope.endpointId)));
  return githubReleasePolicy(config?.configuration, scope.repositoryId);
}

export async function notifyGitHubReleases(tx: object, scope?: { companyId: string; endpointId: string }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReleases, scope ? JSON.stringify(scope) : "*");
}

/** Queue one reconcile of a PR, or one policy application, under `key`. */
export async function stageGitHubReleaseWork(
  tx: Writer & object,
  scope: Omit<ReleaseScope, "pullNumber"> & { pullNumber: number | null; applicationId?: string },
  key: string,
  dueAt?: Date,
) {
  await notifyGitHubReleases(tx, { companyId: scope.companyId, endpointId: scope.endpointId });
  await tx.insert(chatActions).values({
    companyId: scope.companyId,
    endpointId: scope.endpointId,
    kind: RELEASE_WORK_KIND,
    providerActionId: key,
    payload: { version: 1, repositoryId: scope.repositoryId, repository: scope.repository,
      pullNumber: scope.pullNumber, ...(scope.applicationId ? { applicationId: scope.applicationId } : {}) },
    status: "received",
    ...(dueAt ? { result: { retryAt: dueAt.toISOString() } } : {}),
  }).onConflictDoNothing();
}

/**
 * Append one edge. A PCR edge wakes a reconcile of its PR; an issue-event
 * edge is read inside a reconcile that is already running.
 */
export async function appendGitHubReleaseEdge(
  tx: Writer & object,
  scope: ReleaseScope,
  edge: { headSha: string | null; source: "issue_event" | "pcr"; kind: string; sourceKey: string;
    actorId?: string | null; detail?: Record<string, unknown> },
) {
  const [row] = await tx.insert(chatGitHubReleaseEdges).values({
    companyId: scope.companyId, endpointId: scope.endpointId, repositoryId: scope.repositoryId,
    pullNumber: scope.pullNumber, headSha: edge.headSha, source: edge.source, kind: edge.kind,
    sourceKey: edge.sourceKey, actorId: edge.actorId ?? null, detail: edge.detail ?? {},
  }).onConflictDoNothing().returning({ position: chatGitHubReleaseEdges.position });
  if (row && edge.source === "pcr")
    await stageGitHubReleaseWork(tx, scope, `edge:${scope.repositoryId}:${scope.pullNumber}:${row.position}`);
  return row?.position ?? null;
}

/** The owner and read-back compete for one resolution. Only the winner closes the drain alarm. */
export async function recordGitHubReleasePcrResolution(
  tx: Transaction,
  scope: ReleaseScope,
  headSha: string | null,
  attemptKey: string,
  resolution: { kind: "pcr_pass" | "pcr_non_pass" | "pcr_resolved"; detail: Record<string, unknown> },
) {
  const position = await appendGitHubReleaseEdge(tx, scope, {
    headSha, source: "pcr", sourceKey: `${attemptKey}:resolved`, ...resolution,
  });
  if (position === null) return false;
  await tx.update(chatGitHubReleaseAlarms).set({ resolvedAt: new Date() }).where(and(
    eq(chatGitHubReleaseAlarms.companyId, scope.companyId), eq(chatGitHubReleaseAlarms.endpointId, scope.endpointId),
    eq(chatGitHubReleaseAlarms.alarmKey, `pcr:${scope.pullNumber}:${attemptKey}`),
    isNull(chatGitHubReleaseAlarms.resolvedAt)));
  return true;
}

/**
 * PCR's own publications, for a repository whose release step is not `off`.
 * An intent edge is committed before the `/check-runs` request; the outcome
 * edge after it. A request that may have landed without a recorded outcome
 * leaves the intent unresolved, which makes the head's review result unknown.
 */
export function githubReleasePcrEdges(db: Db, scope: ReleaseScope, headSha: string, attemptKey: string) {
  let release: Awaited<ReturnType<typeof githubRepositoryRelease>> | undefined;
  let open = false;
  const enabled = async () => (release ??= await githubRepositoryRelease(db, scope)) !== null;
  return {
    /**
     * In `release` mode the intent is committed only while this PR holds the
     * head's claim, in the same transaction, so a claim cannot be given up
     * between the check and a write that is about to be sent.
     */
    async intent(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>) {
      if (!(await enabled())) return;
      await commit(async tx => {
        if (release!.mode === "release") {
          const claim = await acquireGitHubReleaseHeadClaim(tx, { ...scope, headSha });
          if (!claim.allowed) throw new GitHubReleaseHeadOwned(claim.owner);
        }
        await appendGitHubReleaseEdge(tx, scope, { headSha, source: "pcr", kind: "pcr_intent",
          sourceKey: `${attemptKey}:intent` });
      });
      open = true;
    },
    async outcome(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>, conclusion: string | null) {
      if (!open) return;
      await commit(tx => appendGitHubReleaseEdge(tx, scope, { headSha, source: "pcr",
        kind: conclusion === "success" ? "pcr_pass" : "pcr_non_pass", sourceKey: `${attemptKey}:outcome`,
        detail: { conclusion } }));
      open = false;
    },
    /**
     * An earlier attempt's write whose reply was lost, read back on GitHub as
     * exactly what it sent: record its outcome without sending it again. It
     * takes the attempt's one resolution key, the one the owner's resolution
     * uses, so it is recorded once, and only while the attempt is unresolved.
     * The resolution also closes the attempt's alarm.
     */
    async readBack(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>, attempt: string,
      conclusion: string | null) {
      await commit(async tx => {
        const writes = await unresolvedGitHubReleasePcrWrites(tx, { ...scope, headSha });
        if (!writes.some(write => write.attemptKey === attempt)) return;
        await recordGitHubReleasePcrResolution(tx, scope, headSha, attempt, {
          kind: conclusion === "success" ? "pcr_pass" : "pcr_non_pass",
          detail: { conclusion, readBack: true } });
      });
    },
    /** A failed write: settled when the failure proves it did not land, otherwise unknown. */
    async unknown(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>, error?: unknown) {
      if (!open) return;
      const failure = error === undefined ? { outcome: "unknown" as const, detail: {} } : githubWriteFailure(error);
      await commit(tx => appendGitHubReleaseEdge(tx, scope, { headSha, source: "pcr",
        kind: failure.outcome === "unknown" ? "pcr_unknown" : "pcr_not_landed", sourceKey: `${attemptKey}:outcome`,
        detail: failure.detail }));
      open = false;
    },
  };
}

/**
 * One guard in front of every PCR check write for a repository in `release`
 * mode: the PR takes the head's claim before it writes, and a head claimed by
 * another open PR refuses the write. It reads only the database. `watch`
 * takes no claim and refuses nothing.
 */
export async function githubReleaseHeadGuard(
  db: Db,
  scope: { companyId: string; endpointId: string; repositoryId: string; pullNumber: number; headSha: string },
): Promise<{ allowed: true } | { allowed: false; owner: number }> {
  if ((await githubRepositoryRelease(db, scope))?.mode !== "release") return { allowed: true };
  return db.transaction(tx => acquireGitHubReleaseHeadClaim(tx, scope));
}

/** Every `pull_request` delivery for a repository with the step on commits a work item at ingress. */
export async function stageGitHubReleaseDelivery(
  tx: Writer & object,
  endpoint: { companyId: string; id: string },
  eventType: string,
  payload: unknown,
  deliveryId: string,
) {
  if (eventType !== "pull_request" || !payload || typeof payload !== "object") return;
  const body = payload as { repository?: { id?: unknown; full_name?: unknown }; pull_request?: { number?: unknown } };
  const repositoryId = Number.isSafeInteger(body.repository?.id) ? String(body.repository!.id) : null;
  const repository = typeof body.repository?.full_name === "string" ? body.repository.full_name : null;
  const pullNumber = Number(body.pull_request?.number);
  if (!repositoryId || !repository || !Number.isSafeInteger(pullNumber) || pullNumber < 1) return;
  if (!(await githubRepositoryRelease(tx, { companyId: endpoint.companyId, endpointId: endpoint.id, repositoryId }))) return;
  await stageGitHubReleaseWork(tx, { companyId: endpoint.companyId, endpointId: endpoint.id, repositoryId,
    repository, pullNumber }, `wh:${repositoryId}:${deliveryId}`);
}

