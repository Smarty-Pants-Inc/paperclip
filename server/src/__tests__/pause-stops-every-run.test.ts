// test-budget:allow-standalone-db: fork-only case for the agent stop loop; one run whose Stop fails must not leave the others running.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";
import { heartbeatService } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Production routes, services and PostgreSQL; nothing is mocked. The first run's
// Stop fails through its own stored state:
// - held-native-run: its native runner ownership could not be verified, so the
//   native Stop refuses at once (NativeRunnerOwnershipUnverifiedError);
// - pending-remote-stop: another controller owns its live native session and does
//   not acknowledge, so the Stop is recorded and answered 409 native_stop_pending
//   after the 20 s acknowledgement wait.
// The second run is an ordinary live run the same Stop can end.
suite("a Stop that fails on one run still reaches the agent's other runs", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-pause-stops-every-run-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });
  afterEach(() => vi.unstubAllEnvs());

  type Mode = "held-native-run" | "pending-remote-stop";

  async function agentWithTwoLiveRuns(companyId: string, mode: Mode) {
    const agentId = randomUUID(), issueId = randomUUID(), stuckRunId = randomUUID(), liveRunId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Coder ${agentId.slice(0, 4)}`, role: "engineer", status: "running",
      lifecycleState: "ready", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-opus-5-5", piRpcThinkingLevel: "high" },
      permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", priority: "medium", assigneeAgentId: agentId });
    // Inserted first, so the stop loop reaches it first.
    await db.insert(heartbeatRuns).values({ id: stuckRunId, companyId, agentId, nativeIssueId: issueId, issueId, status: "running",
      invocationSource: "on_demand", runtimeMode: "native", runtimeModeResolvedAt: new Date(), scopeKind: "issue", startedAt: new Date(),
      contextSnapshot: { issueId },
      ...(mode === "held-native-run" ? { nativePhase: "terminal_failure", errorCode: "native_execution_ownership_unverified" } : {}) });
    await db.update(issues).set({ executionRunId: stuckRunId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId: stuckRunId, companyId, issueId, phase: "observed",
      controllerBootId: "other-controller", controllerGeneration: 1, leaseOwner: "other-owner", leaseExpiresAt: new Date(Date.now() + 120_000) });
    await db.insert(heartbeatRuns).values({ id: liveRunId, companyId, agentId, status: "running", invocationSource: "on_demand",
      startedAt: new Date(), contextSnapshot: {} });
    return { agentId, stuckRunId, liveRunId };
  }

  async function newCompany() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    return companyId;
  }

  const runStatus = (id: string) => db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(r => r[0]?.status);

  it.each(["held-native-run", "pending-remote-stop"] as const)("a person's Pause stops the second run and records the pause naming the run it could not stop (%s)", async (mode) => {
    if (mode === "pending-remote-stop") vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, stuckRunId, liveRunId } = await agentWithTwoLiveRuns(companyId, mode);
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    app.use("/api", agentRoutes(db)); app.use(errorHandler);

    const pause = await request(app).post(`/api/agents/${agentId}/pause`);

    const [agent] = await db.select({ lifecycleState: agents.lifecycleState }).from(agents).where(eq(agents.id, agentId));
    const paused = await db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, agentId), eq(activityLog.action, "agent.paused")));
    // The pause committed before any run was stopped.
    expect(agent.lifecycleState).toBe("pausing");
    // The run whose Stop failed did not block the next run's Stop.
    expect(await runStatus(liveRunId)).toBe("cancelled");
    // The committed pause has its record, and the record names the run that did not stop.
    expect(paused).toHaveLength(1);
    expect(paused[0]!.details).toMatchObject({ stop: { state: mode === "pending-remote-stop" ? "stop_pending" : "not_completed", runIds: [stuckRunId] } });
    // The answer says the same.
    if (mode === "pending-remote-stop") {
      expect(pause.status).toBe(202);
      expect(pause.body).toMatchObject({ id: agentId, stop: { state: "pending", runIds: [stuckRunId] } });
    } else {
      expect(pause.status).toBe(500);
      expect(pause.body.error).toContain(stuckRunId);
    }
  }, 90_000);

  it("a stop of several agents reaches every agent and its queued wakes when one agent's run cannot stop", async () => {
    const companyId = await newCompany();
    const first = await agentWithTwoLiveRuns(companyId, "held-native-run");
    const second = await agentWithTwoLiveRuns(companyId, "held-native-run");
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, second.stuckRunId));
    const wakeId = randomUUID();
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId: second.agentId, source: "on_demand", status: "queued" });

    const stop = await heartbeatService(db).cancelInvocationsForAgents([first.agentId, second.agentId], "Agent lifecycle stop requested")
      .then(() => null, (error: unknown) => error as Error);

    expect(await runStatus(first.liveRunId)).toBe("cancelled");
    expect(await runStatus(second.liveRunId)).toBe("cancelled");
    expect(await runStatus(first.stuckRunId)).toBe("running");
    const [wake] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake?.status).toBe("cancelled");
    expect(stop?.message).toContain(first.stuckRunId);
  }, 90_000);
});
