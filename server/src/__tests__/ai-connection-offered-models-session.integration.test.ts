import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { agents, agentTaskSessions, companies, companyMemberships, createDb, heartbeatRuns, toolConnections } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";

// Real Postgres, the real AI connection service and managed runtime, and the real prepareHeartbeatSession.
// PARTIAL: it stops at the session decision; no adapter or provider runs.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-offered-models-session-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "offered-models-session");
  database = await startEmbeddedPostgresTestDatabase("paperclip-offered-models-session-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); if (home) await rm(home, { recursive: true, force: true }); });

describe("a kept conversation when an AI connection's offered model list grows", () => {
  it("keeps both bound agents' sessions when one offered model is appended", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Offered models", issuePrefix: `OM${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId, principalId: "alice", principalType: "user", status: "active", membershipRole: "admin" });
    const agentIds = [randomUUID(), randomUUID()];
    for (const [index, agentId] of agentIds.entries()) {
      await db.insert(agents).values({ id: agentId, companyId, name: `Agent ${index + 1}`, adapterType: "codex_local", adapterConfig: { model: "model-a" } });
    }
    const routing = {
      kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "https://gateway.example.test/v1",
      models: [{ id: "model-a", label: "Model A" }],
    } as const;
    const saved = await aiConnectionService(db).save(companyId, "alice", {
      provider: "openai", method: "api_key", ownership: "shared", name: "Company gateway", apiKey: "fixture-credential",
      agentIds, allAgents: false, routing: { ...routing, models: [...routing.models] } as never,
    }, "fixture-credential");
    const binding = { provider: "openai", method: "api_key", mode: "shared", ...saved } as const;
    const runtimes: Runtime[] = [];
    const newRun = async (agentId: string) => {
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "succeeded",
        responsibleUserId: "alice", contextSnapshot: {} }).returning();
      return run!;
    };
    const prepareInput = async (input: {
      agent: typeof agents.$inferSelect; runtime: Runtime; run: { id: string };
      taskSession: typeof agentTaskSessions.$inferSelect | null; taskKey: string;
    }) => {
      const { agent, runtime, run, taskSession, taskKey } = input;
      return await prepareHeartbeatSession(db, {
        run: { id: run.id, createdAt: new Date() }, agent,
        task: { context: { issueId: taskKey }, issueRef: null, issueContext: null, taskProjectContext: null, workspaceProjectContext: null,
          wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession, taskSessionDecodedParams: (taskSession?.sessionParamsJson ?? null) as Record<string, unknown> | null,
          explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(agent.adapterType) },
        config: { runtimeConfig: runtime.config, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
          managedAiRuntime: runtime, responsibleUserId: "alice", aiBinding: binding as never, requestedAiBinding: undefined, secretManifest: [],
          runtimeSkillEntries: [], routineEnvContext: { env: null } },
        workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
        environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
        getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
      } as never);
    };

    try {
      const taskKey = randomUUID();
      const kept: Array<{ agentId: string; agent: typeof agents.$inferSelect; sessionId: string }> = [];
      for (const agentId of agentIds) {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        const runtime = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId: "alice", adapterType: "codex_local",
          binding: binding as never, config: agent!.adapterConfig });
        runtimes.push(runtime);
        const run = await newRun(agentId);
        const sessionId = randomUUID();
        const first = await prepareInput({ agent: agent!, runtime, run, taskSession: null, taskKey });
        const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId }, first.configuredModel,
          { ...first.sessionConfigMetadata, aiCredentialIdentity: runtime.sessionIdentity });
        await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "codex_local", taskKey,
          sessionParamsJson, sessionDisplayId: sessionId, lastRunId: run.id, lastError: null });
        kept.push({ agentId, agent: agent!, sessionId });
      }

      // Append one offered model to the connection's stored routing only. Credential, grant and epoch rows are unchanged.
      const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, saved.connectionId));
      const config = row!.config as Record<string, unknown>;
      const ai = config.ai as { routing: { models: Array<{ id: string; label?: string }> } } & Record<string, unknown>;
      await db.update(toolConnections).set({
        config: { ...config, ai: { ...ai, routing: { ...ai.routing, models: [...ai.routing.models, { id: "model-b", label: "Model B" }] } } },
        updatedAt: new Date(),
      }).where(eq(toolConnections.id, saved.connectionId));

      for (const item of kept) {
        const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, item.agentId));
        const runtime = await prepareManagedAiRuntime(db, { companyId, agentId: item.agentId, responsibleUserId: "alice", adapterType: "codex_local",
          binding: binding as never, config: item.agent.adapterConfig });
        runtimes.push(runtime);
        const run = await newRun(item.agentId);
        const next = await prepareInput({ agent: item.agent, runtime, run, taskSession: taskSession ?? null, taskKey });
        expect({ reset: next.resetTaskSession, changedCategories: next.sessionConfigFreshness.changedCategories })
          .toEqual({ reset: false, changedCategories: [] });
        expect(next.taskResumeSessionId).toBe(item.sessionId);
      }

      // A real routing change must not be mistaken for an offer-only edit.
      await db.update(toolConnections).set({
        config: { ...config, ai: { ...ai, routing: { ...ai.routing, baseUrl: "https://other-gateway.example.test/v1" } } },
        updatedAt: new Date(),
      }).where(eq(toolConnections.id, saved.connectionId));
      const item = kept[0]!;
      const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, item.agentId));
      const runtime = await prepareManagedAiRuntime(db, { companyId, agentId: item.agentId, responsibleUserId: "alice", adapterType: "codex_local",
        binding: binding as never, config: item.agent.adapterConfig });
      runtimes.push(runtime);
      const moved = await prepareInput({ agent: item.agent, runtime, run: await newRun(item.agentId), taskSession: taskSession!, taskKey });
      expect(moved.resetTaskSession).toBe(true);
      expect(moved.taskResumeSessionId).toBeNull();
    } finally {
      for (const runtime of runtimes.splice(0)) await runtime.cleanup();
    }
  }, 120_000);
});
