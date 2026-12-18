import { and, eq } from "drizzle-orm";
import { heartbeatRuns, runIdentityContexts, type Db } from "@paperclipai/db";
import { buildGitAuthInvocation, gitHubRepositoryHint, resolveManagedGitHubCredential, resolveManagedGitHubIdentitySelection,
  type GitAuthInvocation } from "./git-credentials.js";
import { isGitHubAppConnection } from "./github-app-credentials.js";
import { isGitHubDotCom } from "./github-fetch.js";
import { secretService } from "./secrets.js";

/**
 * Ours: the run's OWN GitHub grant for one repository, as a base adoption requires it (remote-workspaces.ts), or null.
 * A grant counts only when its coverage of THIS repository is certain before anything is asked of GitHub:
 * - the managed identity is resolved for this run AND this repository (the repository is carried through selection and
 *   into the Git invocation, whose credential helper serves only it);
 * - with the run's captured identity context, that context's workspace-prepare resolution is available (its trust gate);
 * - the selected grant is a GitHub App's whose connection saves the repositories its tokens are minted for, and this
 *   repository is one of them.
 * Any other grant (a person's or agent's identity token, an App with no saved list: whose reach only GitHub knows), an
 * unavailable or absent identity, a company secret, a server token and any host but github.com over https give null.
 */
export async function resolveRunOwnGitHubGrant(db: Db, input: { companyId: string; runId: string; repoUrl: string })
  : Promise<GitAuthInvocation | null> {
  let parsed: URL;
  try { parsed = new URL(input.repoUrl); } catch { return null; }
  const repository = gitHubRepositoryHint(input.repoUrl);
  if (parsed.protocol !== "https:" || parsed.username || parsed.password || parsed.search || !isGitHubDotCom(parsed.hostname) || !repository) return null;
  const [run] = await db.select({ agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, contextId: heartbeatRuns.activeIdentityContextId,
    responsibleUserId: heartbeatRuns.responsibleUserId, issueId: heartbeatRuns.nativeIssueId, contextSnapshot: heartbeatRuns.contextSnapshot })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  if (!run || run.status !== "running") return null;
  try {
    let responsibleUserId = run.responsibleUserId === "local-board" ? null : run.responsibleUserId;
    if (run.contextId) {
      // The person the captured identity acts for, as its workspace-prepare resolution selects it.
      const [context] = await db.select({ cause: runIdentityContexts.cause, responsibleUserId: runIdentityContexts.responsibleUserId })
        .from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, input.companyId), eq(runIdentityContexts.id, run.contextId)));
      if (!context) return null;
      responsibleUserId = context.cause === "company_default" ? null : context.responsibleUserId ?? null;
    }
    // The grant selected for this run and this repository, and its coverage, before any credential is acquired or any
    // provider is asked anything: an uncertain scope ends here.
    const selection = await resolveManagedGitHubIdentitySelection(db, input.companyId, { agentId: run.agentId, responsibleUserId,
      allowStandingDelegation: false, repository });
    const saved = (selection.connection?.config?.methodConfig as { repositories?: unknown } | undefined)?.repositories;
    const covered = selection.configured && selection.grant && selection.connection && isGitHubAppConnection(selection.connection)
      && typeof saved === "string" && saved.split(/[,\n]/).some(entry => entry.trim().toLowerCase() === repository);
    if (!covered) return null;
    if (run.contextId) {
      // The captured identity's own gate (trust, quarantine, availability), only for a covered repository.
      const { resolveGitHubWorkspacePrepareCredentials } = await import("./github-operation-credentials.js");
      const prepared = await resolveGitHubWorkspacePrepareCredentials(db, { companyId: input.companyId, runId: input.runId,
        agentId: run.agentId, remoteUrl: input.repoUrl }) as { status: string };
      if (prepared.status !== "available") return null;
    }
    const issueId = run.issueId ?? (typeof run.contextSnapshot?.issueId === "string" ? run.contextSnapshot.issueId : null);
    const managed = await resolveManagedGitHubCredential(db, secretService(db), input.companyId, { agentId: run.agentId,
      heartbeatRunId: input.runId, repository, allowStandingDelegation: false, issueId, responsibleUserId,
      explicitGrantId: selection.grant!.id });
    const credential = managed.credential;
    if (!managed.configured || !credential || credential.source !== "managed_connection" || credential.grantId !== selection.grant!.id
      || !credential.token) return null;
    return buildGitAuthInvocation(credential, repository);
  } catch {
    // Provider and secret failures are no grant.
    return null;
  }
}

/**
 * The run's own grants for every repository of a source, each resolved before any is used, or null when one is missing:
 * no repository host is asked anything unless all are granted.
 */
export async function resolveRunOwnGitHubGrants(db: Db, input: { companyId: string; runId: string; repoUrls: string[] }) {
  const grants: Array<{ repoUrl: string; grant: GitAuthInvocation }> = [];
  for (const repoUrl of input.repoUrls) {
    const grant = await resolveRunOwnGitHubGrant(db, { companyId: input.companyId, runId: input.runId, repoUrl });
    if (!grant) return null;
    grants.push({ repoUrl, grant });
  }
  return grants;
}
