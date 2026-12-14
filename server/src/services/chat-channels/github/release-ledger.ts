import { and, eq, isNull, ne } from "drizzle-orm";
import {
  chatActions,
  chatGitHubConfigurations,
  chatGitHubReleaseEdges,
  chatGitHubReleaseHeadClaims,
  type Db,
} from "@paperclipai/db";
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

/** The repository's release policy, or null when the step is `off` (or absent). */
export async function githubRepositoryRelease(db: Writer, endpointId: string, repositoryId: string) {
  const [config] = await db.select({ configuration: chatGitHubConfigurations.configuration })
    .from(chatGitHubConfigurations).where(eq(chatGitHubConfigurations.endpointId, endpointId));
  return githubReleasePolicy(config?.configuration, repositoryId);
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

/**
 * PCR's own publications, for a repository whose release step is not `off`.
 * An intent edge is committed before the `/check-runs` request; the outcome
 * edge after it. A request that may have landed without a recorded outcome
 * leaves the intent unresolved, which makes the head's review result unknown.
 */
export function githubReleasePcrEdges(db: Db, scope: ReleaseScope, headSha: string, attemptKey: string) {
  let release: Awaited<ReturnType<typeof githubRepositoryRelease>> | undefined;
  let open = false;
  const enabled = async () => (release ??= await githubRepositoryRelease(db, scope.endpointId, scope.repositoryId)) !== null;
  return {
    async intent(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>) {
      if (!(await enabled())) return;
      await commit(tx => appendGitHubReleaseEdge(tx, scope, { headSha, source: "pcr", kind: "pcr_intent",
        sourceKey: `${attemptKey}:intent` }));
      open = true;
    },
    async outcome(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>, conclusion: string | null) {
      if (!open) return;
      await commit(tx => appendGitHubReleaseEdge(tx, scope, { headSha, source: "pcr",
        kind: conclusion === "success" ? "pcr_pass" : "pcr_non_pass", sourceKey: `${attemptKey}:outcome`,
        detail: { conclusion } }));
      open = false;
    },
    async unknown(commit: <R>(write: (tx: Transaction) => Promise<R>) => Promise<R>) {
      if (!open) return;
      await commit(tx => appendGitHubReleaseEdge(tx, scope, { headSha, source: "pcr", kind: "pcr_unknown",
        sourceKey: `${attemptKey}:outcome` }));
      open = false;
    },
  };
}

/**
 * One guard in front of every PCR check write for a repository whose release
 * step is not `off`: a head claimed by another open PR refuses the write.
 * It reads only the database.
 */
export async function githubReleaseHeadGuard(
  db: Writer,
  scope: { endpointId: string; repositoryId: string; pullNumber: number; headSha: string },
): Promise<{ allowed: true } | { allowed: false; owner: number }> {
  if (!(await githubRepositoryRelease(db, scope.endpointId, scope.repositoryId))) return { allowed: true };
  const [claim] = await db.select({ pullNumber: chatGitHubReleaseHeadClaims.pullNumber })
    .from(chatGitHubReleaseHeadClaims).where(and(
      eq(chatGitHubReleaseHeadClaims.endpointId, scope.endpointId),
      eq(chatGitHubReleaseHeadClaims.repositoryId, scope.repositoryId),
      eq(chatGitHubReleaseHeadClaims.headSha, scope.headSha),
      isNull(chatGitHubReleaseHeadClaims.endedAt),
      ne(chatGitHubReleaseHeadClaims.pullNumber, scope.pullNumber),
    )).limit(1);
  return claim ? { allowed: false, owner: claim.pullNumber } : { allowed: true };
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
  if (!(await githubRepositoryRelease(tx, endpoint.id, repositoryId))) return;
  await stageGitHubReleaseWork(tx, { companyId: endpoint.companyId, endpointId: endpoint.id, repositoryId,
    repository, pullNumber }, `wh:${repositoryId}:${deliveryId}`);
}

