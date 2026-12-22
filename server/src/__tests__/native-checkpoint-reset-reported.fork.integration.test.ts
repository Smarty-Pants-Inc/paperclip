import { createHash, randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { expect, it } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { canonicalNativeRuntimeContextDigest, parseNativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "./helpers/native-restart.js";

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

describeEmbeddedPostgres("a native checkpoint refusal is recorded as a fresh session (fork)", () => {
  const fixture = nativeRestartFixture();

  async function task() {
    const { companyId, agentId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString, { maxConnections: 4 });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: completingBackend(db, { finishesTask: true }) });
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex", lifecycleMode: "per_turn" } })
      .where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const [issue] = await db.insert(issues).values({ companyId, title: "Check the saved conversation", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const runs = () => db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    async function wake(extraContext: Record<string, unknown> = {}) {
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issue!.id));
      const [message] = await db.insert(issueComments).values({ companyId, issueId: issue!.id,
        authorType: "user", authorUserId: userId, body: "Continue." }).returning();
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
        payload: { issueId: issue!.id, commentId: message!.id },
        contextSnapshot: { issueId: issue!.id, taskKey: issue!.id, wakeCommentId: message!.id, ...extraContext } });
      await waitForCondition("the run to settle", async () => {
        await heartbeat.drainActiveRunExecutions();
        const latest = (await runs()).at(-1);
        return latest != null && !["queued", "running", "scheduled_retry"].includes(latest.status)
          && heartbeat.getTaskDrainStatus().quiescent;
      }, 60_000);
      return (await runs()).at(-1)!;
    }
    /** The kept checkpoint's saved runtime context no longer matches this run's. */
    async function makeSavedCheckpointStale(runId: string) {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const profile = record(run!.runnerProfileJson);
      const execution = record(profile.nativeExecutionInput);
      const parsedExecution = parseNativeExecutionInput(execution);
      if (!("runtimeContext" in parsedExecution)) throw new Error("the kept native execution has no saved runtime context");
      const runtimeContext = parsedExecution.runtimeContext;
      const prompt = runtimeContext.prompt;
      const text = `${prompt.text} `;
      const changed = { ...runtimeContext, prompt: { ...prompt, text, digest: createHash("sha256").update(text).digest("hex") } };
      const { aggregateDigest: _oldDigest, ...withoutDigest } = changed;
      execution.runtimeContext = { ...changed, aggregateDigest: canonicalNativeRuntimeContextDigest(withoutDigest) };
      profile.nativeExecutionInput = execution;
      await db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, runId));
    }
    async function close() {
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
    return { db, heartbeat, companyId, agentId, issueId: issue!.id, wake, makeSavedCheckpointStale, close };
  }

  it("records a refusal as a reset with the check name and usage that says the session was not reused", async () => {
    const t = await task();
    try {
      const first = await t.wake();
      expect(first.status).toBe("succeeded");
      await t.makeSavedCheckpointStale(first.id);
      const second = await t.wake();
      expect(second.status).toBe("succeeded");
      expect(second.nativeSessionId).not.toBe(first.nativeSessionId);

      const session = record(record(record(second.resultJson).configFreshness).session);
      expect(session).toMatchObject({ reset: true, taskSessionReused: false });
      expect(session.resetReasons).toEqual(expect.arrayContaining(["checkpoint_rejected", "runtime_context_digest"]));

      const usage = record(second.usageJson);
      expect(usage.sessionReused).toBe(false);
      expect(usage.taskSessionReused).toBe(false);
      expect(usage.freshSession).toBe(true);

      await waitForCondition("session continuity to name the refusal", async () => {
        const [row] = await t.db.select({ runnerProfileJson: heartbeatRuns.runnerProfileJson })
          .from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
        return record(record(row?.runnerProfileJson).sessionContinuity).reason === "checkpoint_rejected";
      });
      const [row] = await t.db.select({ runnerProfileJson: heartbeatRuns.runnerProfileJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
      const continuity = record(record(row?.runnerProfileJson).sessionContinuity);
      expect(continuity).toMatchObject({ freshWithPriorConversation: true, reason: "checkpoint_rejected",
        checkpointRejectedCheck: "runtime_context_digest" });
    } finally {
      await t.close();
    }
  }, 120_000);

  it("leaves an accepted checkpoint recorded as reused", async () => {
    const t = await task();
    try {
      const first = await t.wake();
      expect(first.status).toBe("succeeded");
      const second = await t.wake();
      expect(second.status).toBe("succeeded");
      expect(second.nativeSessionId).toBe(first.nativeSessionId);

      const session = record(record(record(second.resultJson).configFreshness).session);
      expect(session).toMatchObject({ reset: false, taskSessionReused: true });
      expect(session.checkpointRejectedCheck ?? null).toBeNull();
      const usage = record(second.usageJson);
      expect(usage.sessionReused).toBe(true);
      expect(usage.taskSessionReused).toBe(true);
      expect(usage.freshSession).toBe(false);
    } finally {
      await t.close();
    }
  }, 120_000);

  it("keeps a configuration reset's own reason", async () => {
    const t = await task();
    try {
      const first = await t.wake();
      expect(first.status).toBe("succeeded");
      const second = await t.wake({ forceFreshSession: true });
      expect(second.status).toBe("succeeded");

      const session = record(record(record(second.resultJson).configFreshness).session);
      expect(session).toMatchObject({ reset: true, taskSessionReused: false });
      expect(session.resetReasons).toContain("forceFreshSession was requested");
      expect(session.resetReasons).not.toContain("checkpoint_rejected");
      expect(session.checkpointRejectedCheck ?? null).toBeNull();
      const usage = record(second.usageJson);
      expect(usage.sessionReused).toBe(false);
      expect(usage.taskSessionReused).toBe(false);
      expect(usage.freshSession).toBe(true);
    } finally {
      await t.close();
    }
  }, 120_000);
});
