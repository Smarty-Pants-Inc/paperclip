import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { agentConfigRevisions, agents, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { runFailureMessage } from "@paperclipai/shared";
import { describe, expect, it } from "vitest";
import { buildConfigSnapshot } from "../lib/agent-records.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

const support = await getRecoveryPostgresSupport({});

function nativeBackend(db: ReturnType<typeof createDb>, turnSubmissions: string[]): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    let identity: NativeRunIdentity;
    let sourceInstanceId: string;
    let activeTurnId: string | null = null;
    const turn = Promise.withResolvers<string>();
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async input => { identity = input.identity; },
      steer: async () => {},
      interrupt: async () => {},
      startTurn: async () => {
        turnSubmissions.push(identity.runId);
        const turnId = randomUUID();
        activeTurnId = turnId;
        turn.resolve(turnId);
        return { turnId };
      },
      async *events() {
        const turnId = await turn.promise;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
          schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId,
          sourceEventId: `${sourceInstanceId}:${identity.runId}:${sourceSeq}`, sourceSeq,
          runId: identity.runId, normalizedSessionId: identity.sessionId, turnId,
          schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload,
        });
        yield event(1, "turn.started", {});
        yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: "Done." });
        activeTurnId = null;
        yield event(3, "turn.completed", { status: "completed" });
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: "predispatch-session", identity,
        providerSessionId: "predispatch-provider-session", cursor: null, activeTurnId, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => {},
    };
    return {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, execution.binding.runId));
        if (!run?.runnerInstanceId) throw new Error("Normal native admission did not persist a runner identity");
        sourceInstanceId = run.runnerInstanceId;
        return { kind: "mock", name: "native-predispatch-retry", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    };
  };
}

describe.skipIf(!support.supported)("retired Pi continuity", () => {
  const fixture = nativeRestartFixture({});

  async function startTask(db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>) {
    const { companyId, agentId } = fixture.current;
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const [issue] = await db.insert(issues).values({ companyId, title: "Retired Pi setting", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" }).returning();
    const [message] = await db.insert(issueComments).values({ companyId, issueId: issue!.id,
      authorType: "user", authorUserId: userId, body: "Start." }).returning();
    const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
      payload: { issueId: issue!.id, commentId: message!.id },
      contextSnapshot: { issueId: issue!.id, taskKey: issue!.id, wakeCommentId: message!.id } });
    expect(run).not.toBeNull();
    await waitForCondition("the first run to settle", () => heartbeat.getTaskDrainStatus().quiescent);
    return { issueId: issue!.id, runId: run!.id, userId };
  }

  it.each(["old row", "rollback", "Codex PATCH", "saved Pi run"] as const)("settles after removing continuous Pi mode: %s", async scenario => {
    const { companyId, agentId } = fixture.current;
    const db = createDb(fixture.current.temporary.connectionString);
    const turnSubmissions: string[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend(db, turnSubmissions) });
    const provider = scenario === "Codex PATCH" ? "codex" : "pi_rpc";
    const defaultConfig = { provider, model: provider === "pi_rpc" ? "openai/gpt-5" : "gpt-5" };
    const legacyConfig = { ...defaultConfig, sessionContinuity: "continuous" };
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board", companyIds: [companyId] }; next(); });
    app.use("/api", agentRoutes(db)); app.use(errorHandler);
    const [before] = await db.update(agents).set({ adapterConfig: scenario === "old row" ? legacyConfig : defaultConfig })
      .where(eq(agents.id, agentId)).returning();
    if (scenario === "rollback") {
      const [revision] = await db.insert(agentConfigRevisions).values({ companyId, agentId,
        beforeConfig: buildConfigSnapshot(before), afterConfig: buildConfigSnapshot({ ...before, adapterConfig: legacyConfig }) }).returning();
      const response = await request(app).post(`/api/agents/${agentId}/config-revisions/${revision.id}/rollback`);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    } else if (scenario === "Codex PATCH") {
      const response = await request(app).patch(`/api/agents/${agentId}`).send({ adapterConfig: { sessionContinuity: "continuous" } });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    }
    if (scenario !== "saved Pi run") {
      const [row] = await db.select().from(agents).where(eq(agents.id, agentId));
      expect(row.adapterConfig).toMatchObject(legacyConfig);
    }
    const { issueId, runId } = await startTask(db, heartbeat);
    const run = await heartbeat.getRun(runId);
    expect(run).toMatchObject({ status: "succeeded", error: null });
    expect(turnSubmissions).toContain(runId);
    const input = run!.runnerProfileJson!.nativeExecutionInput as { binding: { runId: string }; provider: Record<string, unknown> };
    expect(input.provider).toMatchObject({ kind: provider });
    expect(input.provider.sessionContinuity).toBe(provider === "pi_rpc" ? "paperclip" : undefined);
    if (scenario !== "saved Pi run") return;

    const rejectedRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: rejectedRunId, companyId, agentId, status: "queued", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "manual", contextSnapshot: { issueId, taskKey: issueId },
      runnerProfileJson: { nativeExecutionInput: { ...input, binding: { ...input.binding, runId: rejectedRunId },
        provider: { ...input.provider, sessionContinuity: "continuous" } } } });
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await waitForCondition("the saved-input run to settle", () => heartbeat.getTaskDrainStatus().quiescent);
    const response = await request(app).get(`/api/heartbeat-runs/${rejectedRunId}`).expect(200);
    expect(response.body).toMatchObject({ status: "failed", finishedAt: expect.any(String) });
    expect(runFailureMessage(response.body)).toContain("input.provider.sessionContinuity must be paperclip");
    expect(turnSubmissions).not.toContain(rejectedRunId);
  });
});
