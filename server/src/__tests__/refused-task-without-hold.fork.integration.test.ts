// test-budget:allow-standalone-db: the native Pi fixture owns the Runner, controller and session database.
import { createHash, randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect } from "vitest";
import { agentApiKeys, agents, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { advanceStoredTime } from "./helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { piCrashFixture } from "./helpers/pi-crash-continuation.fork.js";

// Fork: PAPERCLIP_HOLD_REFUSED_TASKS isn't set here. Then a refused task behaves as it did before the hold.
describeEmbeddedPostgres("a task that the AI provider refused, without the hold", () => {
  const before = process.env.PAPERCLIP_HOLD_REFUSED_TASKS;
  beforeAll(() => { delete process.env.PAPERCLIP_HOLD_REFUSED_TASKS; });
  afterAll(() => { if (before !== undefined) process.env.PAPERCLIP_HOLD_REFUSED_TASKS = before; });
  const task = piCrashFixture();

  realProcessIt.each(["another agent", "its own agent"])("is handed to a colleague by %s, and starts there", async who => {
    const { db, companyId, issueId, agentId, owner } = await task("policy");
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    const colleague = randomUUID(), sender = who === "its own agent" ? agentId : randomUUID(), actorRun = randomUUID(), otherIssue = randomUUID(), key = randomUUID();
    await db.insert(agents).values([{ id: colleague, companyId, name: "Colleague", role: "engineer", adapterType: "process", status: "idle" },
      ...(sender === agentId ? [] : [{ id: sender, companyId, name: "Chief", role: "engineer", adapterType: "process", status: "idle" }])]);
    await db.insert(agentApiKeys).values({ agentId: sender, companyId, responsibleUserId: owner, keyHash: createHash("sha256").update(key).digest("hex"), name: "Sender" });
    await db.insert(issues).values({ id: otherIssue, companyId, title: "Report", status: "in_progress", assigneeAgentId: sender, responsibleUserId: owner });
    await db.insert(heartbeatRuns).values({ id: actorRun, companyId, agentId: sender, issueId: otherIssue, invocationSource: "assignment",
      status: "running", startedAt: new Date(), responsibleUserId: owner, contextSnapshot: { issueId: otherIssue } });
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    closeProcessRunAdmission();
    try {
      await request(app).patch(`/api/issues/${issueId}`).set("Authorization", `Bearer ${key}`).set("X-Paperclip-Run-Id", actorRun)
        .send({ status: "todo", assigneeAgentId: colleague }).expect(200);
      expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ assigneeAgentId: colleague });
      await waitForCondition("the colleague's start", async () => (await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.agentId, colleague), eq(agentWakeupRequests.companyId, companyId)))).some(wake => wake.payload?.issueId === issueId && wake.runId));
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  realProcessIt.each(["issue_children_completed", "issue_blockers_resolved"])("keeps no start back: %s", async reason => {
    const t = await task("policy");
    await t.heartbeat.wakeup(t.agentId, { reason, source: "automation", triggerDetail: "system", idempotencyKey: `late:${t.issueId}`,
      requestedByActorType: "system", requestedByActorId: "a sweep", payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: reason } });
    const runs = await t.drain();
    const wakes = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `late:${t.issueId}`));
    console.log("SEEN without hold", reason, JSON.stringify({ runs: runs.map(run => run.status), wakes: wakes.map(wake => wake.status), task: await t.status() }));
    expect(wakes.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  }, 60_000);

  realProcessIt("goes on by itself once when the provider refuses after some work", async () => {
    const t = await task("policy after work");
    await t.db.update(issues).set({ status: "done" }).where(ne(issues.id, t.issueId));
    for (const minutes of [0, 21]) {
      if (minutes) await advanceStoredTime(t.db, minutes * 60_000);
      for (const server of [t.heartbeat, heartbeatService(t.db)]) { await server.reconcileStrandedAssignedIssues(); await t.drain(); }
    }
    const runs = await t.runs();
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "failed"]);
    expect(runs[2]!.contextSnapshot).toMatchObject({ nativeStatusRetry: { cause: "native_run_failed", sourceRunId: t.crashed.id } });
  }, 120_000);
});
