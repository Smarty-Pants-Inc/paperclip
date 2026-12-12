import { eq } from "drizzle-orm";
import { companies, type chatDeliveries, type Db } from "@paperclipai/db";
import type { GitHubAutomaticEventContext } from "@paperclipai/shared";
import { HttpError } from "../../../errors.js";
import { githubBotRepositoryClient } from "../../chat-github-client.js";
import { githubAutomaticAdmission } from "../../chat-github-events.js";
import { githubHeadIsOutsideRepository } from "../../chat-github-review-policy.js";
import { githubResponseCommentService } from "../../chat-github-response-comments.js";
import { chatWakeAuthorityDenied } from "../inbound/wakeup-authorization-error.js";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";

type PullLabelTarget = {
  companyId: string;
  endpointId: string;
  deliveryId: string;
  repositoryId: string;
  repository: string;
  pullNumber: number;
  headSha: string;
};

type CurrentPullLabels = { target: PullLabelTarget; labels: string[] };
export type GitHubWakeLabelCheck = "refresh_if_denied" | CurrentPullLabels;

export class GitHubWakeLabelRefreshRequired extends Error {
  constructor(readonly target: PullLabelTarget) {
    super("GitHub wake needs current pull request labels");
  }
}

export async function readCurrentGitHubWakeLabels(db: Db, fetchImpl: typeof fetch,
  target: PullLabelTarget): Promise<CurrentPullLabels> {
  const [company] = await db.select({ status: companies.status }).from(companies)
    .where(eq(companies.id, target.companyId));
  if (company?.status === "paused") throw new Error("GitHub wake is waiting for the company to resume");
  if (company?.status !== "active") throw chatWakeAuthorityDenied("automatic_policy");

  const github = await githubBotRepositoryClient(db, target.companyId, target.endpointId, target.repositoryId, fetchImpl);
  const repositoryPath = target.repository.split("/").map(encodeURIComponent).join("/");
  let pull: {
    number?: number; state?: string; head?: { sha?: string; repo?: { full_name?: unknown } | null };
    base?: { repo?: { id?: number; full_name?: string } };
    labels?: { name?: unknown }[];
  };
  try {
    pull = await github(`/repos/${repositoryPath}/pulls/${target.pullNumber}`);
  } catch (error) {
    const details = error instanceof HttpError ? error.details as { providerStatus?: number; retryable?: boolean } : undefined;
    if (details?.providerStatus === 404 || (details?.providerStatus === 403 && !details.retryable))
      throw chatWakeAuthorityDenied("automatic_policy");
    throw error;
  }
  const repository = pull?.base?.repo;
  const labels = Array.isArray(pull?.labels) ? pull.labels.map(label => label?.name) : null;
  // The head's repository as GitHub reports it now: a head in a fork never wakes the agent.
  const headRepository = pull?.head?.repo === null ? null
    : typeof pull?.head?.repo?.full_name === "string" ? pull.head.repo.full_name.toLowerCase() : undefined;
  if (githubHeadIsOutsideRepository(target.repository, headRepository))
    throw chatWakeAuthorityDenied("automatic_policy");
  if (pull?.number !== target.pullNumber || pull.state !== "open" || pull.head?.sha !== target.headSha ||
    String(repository?.id) !== target.repositoryId || typeof repository?.full_name !== "string" ||
    repository.full_name.toLowerCase() !== target.repository.toLowerCase() ||
    !labels?.every((name): name is string => typeof name === "string"))
    throw chatWakeAuthorityDenied("automatic_policy");
  return { target, labels };
}

export async function resolveGitHubWakeAuthority(tx: DbOrTransaction, endpoint: EndpointRow,
  delivery: typeof chatDeliveries.$inferSelect, labelCheck?: GitHubWakeLabelCheck
): Promise<{ kind: "not_automatic" } | { kind: "denied" } | { kind: "allowed"; userId: string | null }> {
  const pr = delivery.normalizedEvent.githubAutomatic;
  const automatic = (pr ?? delivery.normalizedEvent.githubIssue) as { context: GitHubAutomaticEventContext } | undefined;
  if (!automatic) return { kind: "not_automatic" };
  let { context } = automatic;
  const target = pr && delivery.state === "processed" && "pullNumber" in context ? {
    companyId: endpoint.companyId, endpointId: endpoint.id, deliveryId: delivery.id,
    repositoryId: context.repositoryId, repository: context.repository, pullNumber: context.pullNumber, headSha: context.headSha,
  } : null;
  if (labelCheck && labelCheck !== "refresh_if_denied") {
    if (!target || !samePullLabelTarget(target, labelCheck.target)) return { kind: "denied" };
    context = { ...context, labels: labelCheck.labels };
  }
  const admission = await githubAutomaticAdmission(tx, endpoint, context);
  if (!admission?.allowed) {
    if (target && labelCheck === "refresh_if_denied" &&
      (admission?.reason === "required_label_missing" || admission?.reason === "label_excluded"))
      throw new GitHubWakeLabelRefreshRequired(target);
    return { kind: "denied" };
  }
  return { kind: "allowed", userId: admission.responsibleUserId ?? null };
}

function samePullLabelTarget(a: PullLabelTarget, b: PullLabelTarget) {
  return a.companyId === b.companyId && a.endpointId === b.endpointId && a.deliveryId === b.deliveryId &&
    a.repositoryId === b.repositoryId && a.repository === b.repository && a.pullNumber === b.pullNumber && a.headSha === b.headSha;
}

export function isGitHubAutomaticDelivery(delivery: Pick<typeof chatDeliveries.$inferSelect, "normalizedEvent">): boolean { return Boolean(delivery.normalizedEvent.githubAutomatic); }
export async function acknowledgeGitHubWakeup(db: Db, fetchImpl: typeof globalThis.fetch, deliveryId: string): Promise<void> { await githubResponseCommentService(db, fetchImpl).tryAcknowledge(deliveryId); }
