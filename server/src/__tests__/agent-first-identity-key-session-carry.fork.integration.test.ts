// test-budget:allow-standalone-db: fork-only RED for an agent's first identity key entering the adapter fingerprint category of a kept Pi conversation.
// Real embedded Postgres and the real prepareHeartbeatSession select the session; no provider is started.
// A legacy/unprovisioned Pi agent has no identity row (migration 0308 does not backfill one and public reads never provision).
// Its kept conversation was saved under the no-key fingerprint. Its first supported managed run mints the key; the
// adapter category changes from { adapterType } to { adapterType, agentIdentityKeyId }. Minting the agent's first key
// provisions the same agent rather than changing to a different identity, so the kept Pi conversation should stay
// resumable. At base the adapter category is not a carried category and the session resets.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentIdentityKeys, agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { agentIdentityService, supportsManagedAgentIdentity } from "../services/agent-identity.js";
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
  console.warn(`Skipping first-identity-key session carry tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("an agent's first identity key and a kept Pi conversation (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("first-identity-key-session-");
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
      name: "First identity key session fixture",
      issuePrefix: `I${companyId.slice(0, 6).toUpperCase()}`,
    });
    // An existing agent from before identity provisioning (migration 0308 leaves existing rows
    // unprovisioned; public reads never mint). Its adapter/provider supports managed identity.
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

  /** One real heartbeat turn: prepareHeartbeatSession, then save its task-session row as the run writer does. */
  async function prepareAndSaveTurn(f: Fixture, identity: { keyId: string } | undefined) {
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

  it("RED: a kept Pi conversation is kept when the agent's first identity key is minted on its next turn", async () => {
    const f = await seed();
    expect(supportsManagedAgentIdentity("paperclip_runner", piConfig)).toBe(true);
    expect(await agentIdentityService(db).getPublicIdentity(f.companyId, f.agentId)).toBeNull();
    expect(await db.select().from(agentIdentityKeys).where(eq(agentIdentityKeys.agentId, f.agentId))).toHaveLength(0);

    // A kept session saved while the agent had no identity.
    const first = await prepareAndSaveTurn(f, undefined);
    expect(first.prepared.resetTaskSession).toBe(false);
    expect(first.prepared.sessionConfigMetadata.categories).toContain("adapter");
    const savedConfig = readConfigFingerprintFromSessionParams(first.sessionParamsJson);
    expect(savedConfig?.fingerprint).toBe(first.prepared.sessionConfigMetadata.fingerprint);

    // The next supported managed turn mints the agent's first key (execution-configuration's real
    // supportsManagedAgentIdentity + ensureAgentIdentity path) and passes its keyId into preparation.
    const identity = await agentIdentityService(db).ensureAgentIdentity(f.companyId, f.agentId);
    expect(await agentIdentityService(db).getPublicIdentity(f.companyId, f.agentId)).toMatchObject({ keyId: identity.keyId });
    const second = await prepareAndSaveTurn(f, { keyId: identity.keyId });

    expect(second.prepared.sessionConfigMetadata.categories).toEqual(first.prepared.sessionConfigMetadata.categories);
    expect(second.prepared.sessionConfigFreshness.changedCategories).toEqual(["adapter"]);
    expect(second.prepared.sessionConfigMetadata.categoryFingerprints.adapter)
      .not.toBe(first.prepared.sessionConfigMetadata.categoryFingerprints.adapter);
    for (const category of second.prepared.sessionConfigMetadata.categories.filter(category => category !== "adapter")) {
      expect(second.prepared.sessionConfigMetadata.categoryFingerprints[category], category)
        .toBe(first.prepared.sessionConfigMetadata.categoryFingerprints[category]);
    }

    // SHOW what base does: the reset reason names the adapter category.
    expect(second.prepared.sessionResetReason, "reset reason at base").toBeNull();
    expect(second.prepared.resetTaskSession).toBe(false);
    expect(second.prepared.taskSessionForRun?.sessionDisplayId).toBe(f.sessionId);
    expect(second.prepared.taskResumeSessionId).toBe(f.sessionId);
  });

  it("CONTROL: a kept Pi conversation stays kept when the same identity key is present on both turns", async () => {
    const f = await seed();
    const identity = await agentIdentityService(db).ensureAgentIdentity(f.companyId, f.agentId);
    const first = await prepareAndSaveTurn(f, { keyId: identity.keyId });
    expect(first.prepared.resetTaskSession).toBe(false);
    const second = await prepareAndSaveTurn(f, { keyId: identity.keyId });
    expect(second.prepared.sessionResetReason).toBeNull();
    expect(second.prepared.resetTaskSession).toBe(false);
    expect(second.prepared.sessionConfigFreshness.changedCategories).toEqual([]);
    expect(second.prepared.taskResumeSessionId).toBe(f.sessionId);
  });
});
