import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { buildGitAuthInvocation, gitHubRepositoryHint, resolveManagedGitHubCredential, type GitAuthInvocation } from "./git-credentials.js";
import { isGitHubDotCom } from "./github-fetch.js";
import { secretService } from "./secrets.js";

/**
 * Ours: the run's OWN GitHub grant for one repository, as a base adoption requires it (remote-workspaces.ts), or null.
 * A grant is the run's only when the managed GitHub identity resolved for THIS run and THIS repository is AVAILABLE and names
 * its grant and a token: through the run's captured identity context when it has one, otherwise through the managed
 * identity selected for the run's agent and responsible person. A configured identity that is unavailable (an install with
 * no matching grant, a low-trust run), an absent one, a company secret, a server token and any host but github.com over
 * https give null. Nothing is asked of the repository host here; the clone's own credential resolution is not used.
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
    if (run.contextId) {
      const { resolveGitHubWorkspacePrepareCredentials } = await import("./github-operation-credentials.js");
      const result = await resolveGitHubWorkspacePrepareCredentials(db, { companyId: input.companyId, runId: input.runId,
        agentId: run.agentId, remoteUrl: input.repoUrl }) as { status: string; grantId?: unknown; env: Record<string, string> };
      if (result.status !== "available" || typeof result.grantId !== "string" || !result.grantId || Object.keys(result.env).length === 0) return null;
      const anonymous = buildGitAuthInvocation({ token: "", source: "managed_connection", secretName: null });
      return { ...anonymous, env: { ...anonymous.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_SYSTEM: "/dev/null", ...result.env } };
    }
    const issueId = run.issueId ?? (typeof run.contextSnapshot?.issueId === "string" ? run.contextSnapshot.issueId : null);
    const managed = await resolveManagedGitHubCredential(db, secretService(db), input.companyId, { agentId: run.agentId,
      heartbeatRunId: input.runId, repository, allowStandingDelegation: false, issueId,
      responsibleUserId: run.responsibleUserId === "local-board" ? null : run.responsibleUserId });
    const credential = managed.credential;
    if (!managed.configured || !credential || credential.source !== "managed_connection" || !credential.grantId || !credential.token) return null;
    return buildGitAuthInvocation(credential, repository);
  } catch {
    // Provider and secret failures are no grant.
    return null;
  }
}
