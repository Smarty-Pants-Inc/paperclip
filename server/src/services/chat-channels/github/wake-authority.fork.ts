import { eq } from "drizzle-orm";
import { companies, type Db } from "@paperclipai/db";
import { HttpError } from "../../../errors.js";
import { githubBotRepositoryClient } from "../../chat-github-client.js";
import { githubHeadIsOutsideRepository } from "../../chat-github-review-policy.js";
import { chatWakeAuthorityDenied } from "../inbound/wakeup-authorization-error.js";
import type { EndpointRow } from "../runtime-types.js";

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

export class GitHubCompanyPaused extends Error {}

export class GitHubWakeLabelRefreshRequired extends Error {
  constructor(readonly target: PullLabelTarget) {
    super("GitHub wake needs current pull request labels");
  }
}

export async function readCurrentGitHubWakeLabels(db: Db, fetchImpl: typeof fetch,
  target: PullLabelTarget): Promise<CurrentPullLabels> {
  const [company] = await db.select({ status: companies.status }).from(companies)
    .where(eq(companies.id, target.companyId));
  if (company?.status === "paused") throw new GitHubCompanyPaused("GitHub wake is waiting for the company to resume");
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
    throw chatWakeAuthorityDenied("fork_head");
  if (pull?.number !== target.pullNumber || pull.state !== "open" || pull.head?.sha !== target.headSha ||
    String(repository?.id) !== target.repositoryId || typeof repository?.full_name !== "string" ||
    repository.full_name.toLowerCase() !== target.repository.toLowerCase() ||
    !labels?.every((name): name is string => typeof name === "string"))
    throw chatWakeAuthorityDenied("automatic_policy");
  return { target, labels };
}

/** A pull request's conversation: its main thread or an inline review thread. */
const PULL_THREAD = /^github:([^/:]+\/[^/:]+):([1-9][0-9]*)(?::rc:[1-9][0-9]*)?$/;

/**
 * Before a person's message on a pull request starts work, GitHub must confirm
 * that the head is in the base repository: code from a fork never reaches the
 * agent's box. A fork, a deleted fork or an unstated head denies the wake; a
 * failed read throws, so the durable wake retries instead of starting work.
 */
export async function assertGitHubWakePullHead(db: Db, fetchImpl: typeof fetch, current: {
  endpoint: Pick<EndpointRow, "id" | "companyId">;
  conversation: { externalThreadId: string };
  resource: { metadata: unknown } | null;
}): Promise<void> {
  const thread = PULL_THREAD.exec(current.conversation.externalThreadId);
  if (!thread) return;
  const repositoryId = (current.resource?.metadata as { providerRepositoryId?: unknown } | null)?.providerRepositoryId;
  if (typeof repositoryId !== "string" && typeof repositoryId !== "number") throw chatWakeAuthorityDenied("fork_head");
  const github = await githubBotRepositoryClient(db, current.endpoint.companyId, current.endpoint.id, String(repositoryId), fetchImpl);
  let pull: { head?: { repo?: { full_name?: unknown } | null }; base?: { repo?: { full_name?: unknown } } };
  try {
    pull = await github(`/repos/${thread[1].split("/").map(encodeURIComponent).join("/")}/pulls/${thread[2]}`);
  } catch (error) {
    const details = error instanceof HttpError ? error.details as { providerStatus?: number; retryable?: boolean } : undefined;
    if (details?.providerStatus === 404 || (details?.providerStatus === 403 && !details.retryable))
      throw chatWakeAuthorityDenied("fork_head");
    throw error;
  }
  const head = pull?.head?.repo === null ? null : pull?.head?.repo?.full_name;
  const base = pull?.base?.repo?.full_name;
  if (typeof base !== "string" || (head !== null && typeof head !== "string") ||
    githubHeadIsOutsideRepository(base, head))
    throw chatWakeAuthorityDenied("fork_head");
}

export function samePullLabelTarget(a: PullLabelTarget, b: PullLabelTarget) {
  return a.companyId === b.companyId && a.endpointId === b.endpointId && a.deliveryId === b.deliveryId &&
    a.repositoryId === b.repositoryId && a.repository === b.repository && a.pullNumber === b.pullNumber && a.headSha === b.headSha;
}
