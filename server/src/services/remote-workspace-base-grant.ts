import { and, eq } from "drizzle-orm";
import { heartbeatRuns, runIdentityContexts, type Db } from "@paperclipai/db";
import { buildGitAuthInvocation, gitHubRepositoryHint, isSupportedGitHubRemoteUrl, resolveManagedGitHubCredential, resolveManagedGitHubIdentitySelection,
  type GitAuthInvocation } from "./git-credentials.js";
import { isGitHubAppConnection } from "./github-app-credentials.js";
import { secretService } from "./secrets.js";

type CheckedGrant = { repository: string; grantId: string };

/**
 * Ours: whether a run's OWN GitHub grant covers ONE repository, decided from saved records alone (no credential is
 * acquired, no key read, no provider asked), or null:
 * - the run is running and its trust allows GitHub credentials (standard trust; a low-trust, unverified or quarantined
 *   run never does);
 * - the managed identity selected for this run and this repository (the person its captured identity acts for; audience,
 *   install target and membership as the selection applies them) is a GitHub App grant that is active (never a revoked
 *   one, whose secret references stay), on an enabled, active connection whose saved repositories, the ones its tokens
 *   are minted for, name this repository.
 * Any other grant (a person's or agent's identity token, an App with no saved list: whose reach only GitHub knows), an
 * absent identity, a company secret, a server token and any host but github.com over https give null.
 */
async function checkRunOwnGitHubGrant(db: Db, input: { companyId: string; runId: string; repoUrl: string })
  : Promise<CheckedGrant | null> {
  // Any spelling of a github.com repository the clone credential serves (https, www, ssh and scp forms: its invocation
  // rewrites each to https), never one carrying credentials or a query.
  const repository = gitHubRepositoryHint(input.repoUrl);
  if (!isSupportedGitHubRemoteUrl(input.repoUrl) || !repository || /\?|:\/\/[^/@]*:[^/@]*@/.test(input.repoUrl)) return null;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  if (!run || run.status !== "running") return null;
  const { runTrustAllowsGitHubCredentials } = await import("./github-operation-credentials.js");
  if (!await runTrustAllowsGitHubCredentials(db, run)) return null;
  let responsibleUserId = run.responsibleUserId === "local-board" ? null : run.responsibleUserId;
  if (run.activeIdentityContextId) {
    // The person the captured identity acts for.
    const [context] = await db.select({ cause: runIdentityContexts.cause, responsibleUserId: runIdentityContexts.responsibleUserId })
      .from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, input.companyId),
        eq(runIdentityContexts.id, run.activeIdentityContextId)));
    if (!context) return null;
    responsibleUserId = context.cause === "company_default" ? null : context.responsibleUserId ?? null;
  }
  const selection = await resolveManagedGitHubIdentitySelection(db, input.companyId, { agentId: run.agentId, responsibleUserId,
    allowStandingDelegation: false, repository, recordsOnly: true, activeListedOnly: true });
  const connection = selection.connection, grant = selection.grant;
  const saved = (connection?.config?.methodConfig as { repositories?: unknown } | undefined)?.repositories;
  if (!selection.configured || selection.error || !grant || !connection || grant.status !== "active"
    || !connection.enabled || connection.status !== "active" || !isGitHubAppConnection(connection)
    || typeof saved !== "string" || !saved.split(/[,\n]/).some(entry => entry.trim().toLowerCase() === repository)) return null;
  return { repository, grantId: grant.id };
}

/** The credential of a grant already checked for this run and repository, acquired from that grant alone, or null. */
async function acquireCheckedGrant(db: Db, input: { companyId: string; runId: string; checked: CheckedGrant })
  : Promise<GitAuthInvocation | null> {
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  if (!run || run.status !== "running") return null;
  let responsibleUserId = run.responsibleUserId === "local-board" ? null : run.responsibleUserId;
  if (run.activeIdentityContextId) {
    const [context] = await db.select({ cause: runIdentityContexts.cause, responsibleUserId: runIdentityContexts.responsibleUserId })
      .from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, input.companyId),
        eq(runIdentityContexts.id, run.activeIdentityContextId)));
    if (!context) return null;
    responsibleUserId = context.cause === "company_default" ? null : context.responsibleUserId ?? null;
  }
  const issueId = run.nativeIssueId ?? (typeof run.contextSnapshot?.issueId === "string" ? run.contextSnapshot.issueId : null);
  const managed = await resolveManagedGitHubCredential(db, secretService(db), input.companyId, { agentId: run.agentId,
    heartbeatRunId: input.runId, repository: input.checked.repository, allowStandingDelegation: false, issueId, responsibleUserId,
    explicitGrantId: input.checked.grantId,
    // The pinned grant is selected again here, before any provider is asked: one revoked or delisted since the check is
    // not selected, so nothing of it is read.
    activeListedOnly: true });
  const credential = managed.credential;
  if (!managed.configured || !credential || credential.source !== "managed_connection" || credential.grantId !== input.checked.grantId
    || !credential.token) return null;
  return buildGitAuthInvocation(credential, input.checked.repository);
}

/**
 * Whether the run's own grants cover EVERY repository of a set, decided from saved records alone: nothing is acquired.
 * The pending-adoption check (remote-workspaces.ts) needs no more than this.
 */
export async function runOwnGitHubGrantsCover(db: Db, input: { companyId: string; runId: string; repoUrls: string[] }) {
  const checked: Array<{ repoUrl: string; checked: CheckedGrant }> = [];
  for (const repoUrl of input.repoUrls) {
    const grant = await checkRunOwnGitHubGrant(db, { companyId: input.companyId, runId: input.runId, repoUrl }).catch(() => null);
    if (!grant) return null;
    checked.push({ repoUrl, checked: grant });
  }
  return checked;
}

/**
 * The credentials of grants already checked for this run (runOwnGitHubGrantsCover), each acquired from its checked grant
 * alone, or null when any is not. A grant revoked or delisted since its check is refused before anything of it is read.
 */
export async function acquireRunOwnGitHubGrants(db: Db, input: { companyId: string; runId: string;
  checked: NonNullable<Awaited<ReturnType<typeof runOwnGitHubGrantsCover>>> }) {
  const grants: Array<{ repoUrl: string; grant: GitAuthInvocation }> = [];
  for (const entry of input.checked) {
    // Provider and secret failures are no grant.
    const grant = await acquireCheckedGrant(db, { companyId: input.companyId, runId: input.runId, checked: entry.checked }).catch(() => null);
    if (!grant) return null;
    grants.push({ repoUrl: entry.repoUrl, grant });
  }
  return grants;
}

/**
 * The run's own grants for every repository of a source, or null when one is missing. Every repository is checked first
 * (records only); a credential is then acquired only from each checked grant, so no key is read and no provider asked
 * unless all are covered.
 */
export async function resolveRunOwnGitHubGrants(db: Db, input: { companyId: string; runId: string; repoUrls: string[] }) {
  const checked = await runOwnGitHubGrantsCover(db, input);
  return checked ? acquireRunOwnGitHubGrants(db, { companyId: input.companyId, runId: input.runId, checked }) : null;
}
