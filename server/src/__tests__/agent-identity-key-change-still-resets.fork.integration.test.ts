// test-budget:allow-standalone-db: fork-only guard for a real key A -> key B change on a kept Pi conversation.
// Real embedded Postgres and the real prepareHeartbeatSession select the session; no provider is started.
// First identity-key provisioning (none -> key) keeps the conversation; a genuine key A -> key B change
// (as a full development clone dropping the identity row and minting a fresh key) still resets it.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentIdentityKeys, agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { agentIdentityService } from "../services/agent-identity.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  readConfigFingerprintFromSessionParams,
} from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping identity-key change session reset tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("a real agent identity key change and a kept Pi conversation (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("identity-key-change-reset-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Identity key change session fixture",
      issuePrefix: `K${companyId.slice(0, 6).toUpperCase()}`,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Pi worker",
      role: "engineer",
      status: "idle",
      adapterType: "paperclip_runner",
      adapterConfig: piConfig,
      runtimeConfig: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Continue the conversation",
      status: "in_progress",
      assigneeAgentId: agentId,
      issueNumber: 1,
    });
    return { companyId, agentId, issueId, sessionId: randomUUID() };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function prepareAndSaveTurn(f: Fixture, identity: { keyId: string }) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [taskSession] = await db.select().from(agentTaskSessions)
      .where(eq(agentTaskSessions.agentId, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId,
      agentId: f.agentId,
      issueId: f.issueId,
      scopeKind: "issue",
      status: "running",
      contextSnapshot: { issueId: f.issueId, taskKey: f.issueId },
    }).returning();
    const runState = createHeartbeatRunState(db);
    const prepared = await prepareHeartbeatSession(db, {
      run: run!,
      agent: agent!,
      task: {
        context: { issueId: f.issueId, taskKey: f.issueId },
        issueRef: { id: f.issueId },
        issueContext: null,
        taskProjectContext: null,
        workspaceProjectContext: null,
        wakeCommentId: null,
        acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null,
      },
      session: {
        taskSession: taskSession ?? null,
        taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null,
        sessionCodec: getAdapterSessionCodec("paperclip_runner"),
      },
      config: {
        runtimeConfig: agent!.adapterConfig as Record<string, unknown>,
        agentIdentity: identity,
        issueAssigneeOverrides: null,
        originalAiIssueOverrides: null,
        managedAiRuntime: undefined,
        aiBinding: undefined,
        requestedAiBinding: undefined,
        secretManifest: [],
        runtimeSkillEntries: [],
        routineEnvContext: { env: null },
      },
      workspace: {
        requestedExecutionWorkspaceMode: "agent_default",
        effectiveExecutionWorkspaceMode: "agent_default",
        projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null,
        executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null,
        reusableExistingExecutionWorkspace: null,
      },
      environment: {
        environmentResolution: { source: "default" },
        selectedEnvironmentId: null,
        selectedEnvironmentForConfig: null,
      },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as Parameters<typeof prepareHeartbeatSession>[1]);
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams(
      { sessionId: f.sessionId },
      prepared.configuredModel,
      prepared.sessionConfigMetadata,
    );
    await runState.upsertTaskSession({
      companyId: f.companyId,
      agentId: f.agentId,
      adapterType: "paperclip_runner",
      taskKey: f.issueId,
      sessionParamsJson,
      sessionDisplayId: f.sessionId,
      lastRunId: run!.id,
      lastError: null,
    });
    return { run: run!, prepared, sessionParamsJson };
  }

  it("keeps a real key A -> key B change on a kept Pi conversation resetting", async () => {
    const f = await seed();
    const identityA = await agentIdentityService(db).ensureAgentIdentity(f.companyId, f.agentId);
    const first = await prepareAndSaveTurn(f, { keyId: identityA.keyId });
    expect(first.prepared.resetTaskSession).toBe(false);
    expect(readConfigFingerprintFromSessionParams(first.sessionParamsJson)?.fingerprint)
      .toBe(first.prepared.sessionConfigMetadata.fingerprint);

    // A full development clone can drop the identity row while keeping the task session;
    // the next supported run mints a different key B for the same agent.
    await db.delete(agentIdentityKeys).where(eq(agentIdentityKeys.agentId, f.agentId));
    const identityB = await agentIdentityService(db).ensureAgentIdentity(f.companyId, f.agentId);
    expect(identityB.keyId).not.toBe(identityA.keyId);

    const second = await prepareAndSaveTurn(f, { keyId: identityB.keyId });
    expect(second.prepared.sessionConfigFreshness.changedCategories).toEqual(["adapter"]);
    expect(second.prepared.sessionResetReason).toBe("effective run configuration changed: adapter");
    expect(second.prepared.resetTaskSession).toBe(true);
    expect(second.prepared.taskSessionForRun).toBeNull();
    expect(second.prepared.taskResumeSessionId).toBeNull();
  });
});
