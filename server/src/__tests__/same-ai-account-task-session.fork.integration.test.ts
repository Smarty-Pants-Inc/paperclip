import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { recordPersonScopedRead, sharedAudienceForSave, stampReadTrackedRun } from "../services/managed-ai-session-personal-use.js";

let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
beforeAll(async () => {
  home = await mkdtemp(join(tmpdir(), "same-ai-account-"));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "shared-session");
  temporary = await startEmbeddedPostgresTestDatabase("same-ai-account-");
  db = createDb(temporary.connectionString);
}, 90_000);
afterAll(async () => {
  await temporary?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

// On 8b07c495, before audience tracking, the same opening turn and next comment
// returned no resume id in both clean cases. That build had no claim stamp or
// audience to save. Old, untracked conversations must not migrate on upgrade.
// Stop at the real preparation decision; this fixture makes no provider calls.
describe("the AI account on a task's next comment", () => {
  it.each(["member", "setup", "another account", "untracked", "old row", "personal grant", "private read"])("a second member comments after the first turn: %s", async shape => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID();
    const author = randomUUID(), next = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Editorial", issuePrefix: `ED${companyId}` });
    await db.insert(companyMemberships).values([author, next].map(principalId => ({ companyId, principalId,
      principalType: "user", status: "active", membershipRole: shape === "setup" && principalId === author ? "owner" : "member" })));
    const adapterConfig = { provider: "pi_rpc", model: "openai/gpt-5.6-sol" };
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Editor", adapterType: "paperclip_runner", adapterConfig }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Proofread", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: author, createdByUserId: author });
    const account = async (name: string, personal = false) => ({ mode: personal ? "delegated" as const : "shared" as const,
      provider: "openai" as const, method: "api_key" as const,
      ...await aiConnectionService(db).save(companyId, personal ? next : author, { provider: "openai", method: "api_key",
        ownership: personal ? "personal" : "shared", name, apiKey: "fixture", agentIds: [], allAgents: true,
        routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "https://gateway.example.test/v1", models: [] } }, `fixture-${name}`) });
    const initial = await account("Company");
    type Session = typeof agentTaskSessions.$inferSelect;
    async function prepare(user: string, binding: typeof initial, previous: Session | null, wakeCommentId: string | null) {
      const runtime = await prepareManagedAiRuntime(db, { companyId, agentId, adapterType: "paperclip_runner", config: adapterConfig,
        responsibleUserId: user, binding });
      try {
        const context = { taskId: issueId, issueId, wakeCommentId, wakeReason: wakeCommentId ? "issue_commented" : "issue_assigned",
          paperclipSecretIdentity: { responsibleUserId: user },
          aiConnection: { ...runtime.attribution, accountName: runtime.accountName, sessionIdentity: runtime.sessionIdentity, identity: runtime.identity } };
        const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "assignment",
          contextSnapshot: context, responsibleUserId: user, status: previous ? "running" : "succeeded",
          ...(previous ? {} : { nativeIssueId: issueId, runtimeMode: "native", nativeSessionId: sessionId, finishedAt: new Date() }) }).returning();
        if (shape !== "untracked" || previous) await stampReadTrackedRun(db, { companyId, runId: run!.id });
        if (shape === "private read" && !previous) await recordPersonScopedRead(db, { companyId, runId: run!.id, source: "search_tasks" });
        const prepared = await prepareHeartbeatSession(db, {
          run: run!, agent: agent!, task: { context, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null,
            workspaceProjectContext: null, wakeCommentId, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
          session: { taskSession: previous, taskSessionDecodedParams: previous?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
            explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
          config: { runtimeConfig: runtime.config, responsibleUserId: user, managedAiRuntime: runtime, aiBinding: binding,
            requestedAiBinding: binding, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
            secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
          workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
            projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
            requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null } as never,
          environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null } as never,
          getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
        });
        expect(runtime.attribution.responsibleUserId).toBe(user);
        return { prepared, id: run!.id, identity: runtime.sessionIdentity, tokenIdentity: runtime.identity,
          grantId: runtime.attribution.grantId, connectionId: runtime.attribution.connectionId };
      } finally { await runtime.cleanup(); }
    }
    const first = await prepare(author, initial, null, null);
    const audience = await sharedAudienceForSave(db, { companyId, runId: first.id, carry: { continued: false, previous: null } });
    const params = attachPaperclipSessionMetadataToSessionParams({ sessionId }, first.prepared.configuredModel,
      { ...first.prepared.sessionConfigMetadata, aiCredentialIdentity: first.identity }, shape === "old row" ? null : audience);
    const [saved] = await db.insert(agentTaskSessions).values({ companyId, agentId, taskKey: issueId, adapterType: "paperclip_runner",
      sessionParamsJson: params, lastRunId: first.id }).returning();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: next,
      body: "Please check the heading too." }).returning();
    const current = shape === "another account" ? await account("Second")
      : shape === "personal grant" ? await account("Own", true) : initial;
    const second = await prepare(next, current, saved!, comment!.id);
    const sameAccount = shape !== "another account" && shape !== "personal grant";
    expect(second.grantId === first.grantId).toBe(sameAccount);
    expect(second.connectionId === first.connectionId).toBe(sameAccount);
    expect(second.identity !== first.identity && second.tokenIdentity !== first.tokenIdentity).toBe(true);
    const keep = shape === "member" || shape === "setup";
    expect(second.prepared.taskResumeSessionId).toBe(keep ? sessionId : null);
    if (keep) expect(second.prepared.sessionConfigFreshness.reset).toBe(false);
  }, 60_000);
});
