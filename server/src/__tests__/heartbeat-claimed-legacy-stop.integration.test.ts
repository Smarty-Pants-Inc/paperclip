// Fork-only: a legacy run stopped after the queue's claim and before its executor's first read
// gets its never-dispatched proof from that executor, so a later Pause settles.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import {
  agents,
  authUsers,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { describe, expect, it } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { agentExecutionStopBlocker } from "../services/agent-execution-stop.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

// A timing gate only: the real executor runs unchanged once released. Through the
// heartbeat service's executor-entry hook it holds the claimed run's executor after
// the queue committed the claim (startedAt, controller boot and lease) and before
// the executor first reads the run. On a deployment with separate API and
// controller processes, the Stop lands in this window from the API process.
const executorGate = {
  held: undefined as Promise<void> | undefined,
  entered: [] as string[],
  async beforeRunAttempt(runId: string) {
    if (!executorGate.held) return;
    executorGate.entered.push(runId);
    await executorGate.held;
  },
};

const support = await getRecoveryPostgresSupport({});

describe.skipIf(!support.supported)("a legacy run stopped after its claim, before its executor starts", () => {
  const fixture = nativeRestartFixture({});

  it.each(["agent pause", "person stop, then agent pause"] as const)(
    "lets the %s settle to paused, and Resume brings the agent back to ready",
    async (stopKind) => {
      const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
      const { companyId, agentId } = fixture.current;
      const heartbeat = heartbeatService(db, { beforeRunAttempt: executorGate.beforeRunAttempt });
      const work = configureAgentLifecycle(db, {
        requiredPluginIds: async () => [], runPlugin: async () => "complete",
        runHost: createLifecycleDriver(db, {} as never).runHost,
      });
      const lifecycle = createAgentLifecycle(db);
      let release!: () => void;
      executorGate.held = new Promise<void>((resolve) => { release = resolve; });
      executorGate.entered.length = 0;
      try {
        const userId = randomUUID();
        await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
          createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
        await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
        await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
        const [issue] = await db.insert(issues).values({ companyId, title: "Stopped at start", status: "in_progress",
          assigneeAgentId: agentId, responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId,
          conversationState: "active" }).returning();
        const [message] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "user",
          authorUserId: userId, body: "Start, then stop." }).returning();

        const run = await heartbeat.wakeup(agentId, {
          source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
          payload: { issueId: issue!.id, commentId: message!.id },
          contextSnapshot: { issueId: issue!.id, taskKey: issue!.id, wakeCommentId: message!.id },
        });
        expect(run).not.toBeNull();
        await waitForCondition("the claimed run's executor to reach its entry", () => executorGate.entered.includes(run!.id));
        const [claimed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        expect(claimed).toMatchObject({ status: "running", runtimeMode: "legacy", executionStage: "preparing",
          processPid: null, processGroupId: null });
        expect(claimed!.startedAt).not.toBeNull();

        if (stopKind === "agent pause") {
          await lifecycle.pauseAgent(agentId);
          await work.process(agentId);
        } else {
          await heartbeat.cancelRun(run!.id, "Cancelled while starting", {
            resultJson: { cancelledByActorType: "user", cancelledByUserId: userId },
          });
        }
        expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]?.status).toBe("cancelled");

        release();
        await heartbeat.drainActiveRunExecutions();
        // The executor itself records the proof: nothing waits for the claim's lease,
        // so the lifecycle self-heal cannot stand in for it here.
        const [afterExecutor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        expect({ executionStage: afterExecutor?.executionStage, controllerLeaseExpiresAt: afterExecutor?.controllerLeaseExpiresAt,
          executionCancellation: (afterExecutor?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state,
        }).toEqual({ executionStage: "settled", controllerLeaseExpiresAt: null,
          executionCancellation: stopKind === "agent pause" ? undefined : "acknowledged" });

        if (stopKind !== "agent pause") await lifecycle.pauseAgent(agentId);
        await waitForCondition("the pause to settle", async () => {
          await work.process(agentId);
          const [current] = await db.select().from(agents).where(eq(agents.id, agentId));
          return current?.lifecycleState === "paused";
        }, 20_000).catch(() => undefined);

        const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        const [paused] = await db.select().from(agents).where(eq(agents.id, agentId));
        const blocker = await agentExecutionStopBlocker(db, [agentId]);
        expect({ lifecycleState: paused?.lifecycleState, blocker,
          executionStage: stopped?.executionStage, processPid: stopped?.processPid,
          executionCancellation: (stopped?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state,
        }).toEqual({ lifecycleState: "paused", blocker: null, executionStage: "settled", processPid: null,
          executionCancellation: stopKind === "agent pause" ? undefined : "acknowledged" });

        await lifecycle.resumeAgent(agentId);
        await waitForCondition("Resume to bring the agent back", async () => {
          await work.process(agentId);
          const [current] = await db.select().from(agents).where(eq(agents.id, agentId));
          return current?.lifecycleState === "ready";
        }, 20_000);
      } finally {
        executorGate.held = undefined;
        release?.();
        await work.stop();
        await heartbeat.drainActiveRunExecutions();
        await closeIdleWarmNativeSessionsForRestart();
        await db.$client.end();
      }
    },
    150_000,
  );

  // Never-OK guards: evidence that a process may exist, or a claim this boot does
  // not own, must keep the stop unproven. Each patch stands in for that evidence.
  it.each([
    { name: "a recorded process", patch: () => ({ processPid: process.pid, processStartedAt: new Date() }) },
    { name: "a recorded process group", patch: () => ({ processGroupId: process.pid }) },
    { name: "another boot's claim", patch: () => ({ controllerBootId: randomUUID() }) },
  ])("keeps the stop unproven with $name", async ({ patch }) => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const { companyId, agentId } = fixture.current;
    const heartbeat = heartbeatService(db, { beforeRunAttempt: executorGate.beforeRunAttempt });
    let release!: () => void;
    executorGate.held = new Promise<void>((resolve) => { release = resolve; });
    executorGate.entered.length = 0;
    try {
      const userId = randomUUID();
      await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
      await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
      await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
      const [issue] = await db.insert(issues).values({ companyId, title: "Guarded stop", status: "in_progress",
        assigneeAgentId: agentId, responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId,
        conversationState: "active" }).returning();
      const [message] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "user",
        authorUserId: userId, body: "Start, then stop." }).returning();
      const run = await heartbeat.wakeup(agentId, {
        source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
        payload: { issueId: issue!.id, commentId: message!.id },
        contextSnapshot: { issueId: issue!.id, taskKey: issue!.id, wakeCommentId: message!.id },
      });
      await waitForCondition("the claimed run's executor to reach its entry", () => executorGate.entered.includes(run!.id));
      await db.update(heartbeatRuns).set(patch()).where(eq(heartbeatRuns.id, run!.id));
      await heartbeat.cancelRun(run!.id, "Cancelled while starting", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: userId },
      });
      release();
      await heartbeat.drainActiveRunExecutions();
      const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      expect(stopped).toMatchObject({ status: "cancelled", executionStage: "preparing" });
      expect(stopped?.resultJson).not.toHaveProperty("startupPreparationSettledAt");
      expect(stopped?.resultJson).not.toHaveProperty("executionRecovery");
      expect((stopped?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state).not.toBe("acknowledged");
      expect(await agentExecutionStopBlocker(db, [agentId])).not.toBeNull();
    } finally {
      executorGate.held = undefined;
      release?.();
      await db.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null,
        controllerLeaseExpiresAt: null }).where(eq(heartbeatRuns.agentId, fixture.current.agentId));
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 60_000);
});
