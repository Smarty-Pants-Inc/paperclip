import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { recoveryService } from "../recovery/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

// The provider ended at thread/resume, before any work. The system holds the task and resumes the same conversation by
// itself. A write that decides nothing about the task leaves that plan alone; a decision about the task still ends it.
// The task's timer is part of its policy, and only says when to look again: a change of the timer alone decides nothing.
describeEmbeddedPostgres("a write to a task whose crashed resume the system repeats", () => {
  const task = piCrashFixture();

  /** `workspace`: the crash also left the record of the saved files, as on a server with a task folder. */
  async function heldTask(during?: "workspace") {
    const t = await task("timeout", during);
    expect((await t.holds()).filter(hold => hold.status === "active")).toMatchObject([{ cause: "native_provider_process_crashed", ownerType: "system", status: "active" }]);
    const recovery = recoveryService(t.db, { enqueueWakeup: t.heartbeat.wakeup });
    // The agent writes from a run of its own that has no task. It fills the agent's only place, so that a run which the
    // write asks for starts afterwards, on the server that knows the provider.
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const [writer] = await t.db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: t.companyId, agentId: t.agentId, status: "running",
      startedAt: new Date(), responsibleUserId: t.owner }).returning();
    const api = (as: "agent" | "person") => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = as === "agent" ? { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: t.agentId, runId: writer!.id }
          : { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
            memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), t.companyId)))));
      app.use(errorHandler);
      return request(app);
    };
    const written = async (response: request.Response, wakes: boolean) => {
      expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
      // The route asks for the agent after its answer. Its server finds no free place; the next pass here waits for that.
      if (wakes) {
        await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
          .filter(wake => wake.reason !== "manual").length, { timeout: 60_000 }).toBeGreaterThan(0);
        await t.heartbeat.resumeQueuedRuns();
      }
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, writer!.id));
      // The update gave the task to the writing run. The server's own sweep takes it back from an ended run.
      await recovery.sweepStaleIssueLocks({ companyId: t.companyId, issueId: t.issueId });
    };
    /** The runs of the task itself, after the system's recovery passes. */
    const recovered = async () => (await t.recover("ok")).filter(run => run.id !== writer!.id);
    const cancelledHolds = async () => (await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId),
      eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.recovery_action_resolved")))).filter(row => row.details?.source === "source_revalidation").length;
    return { ...t, recovery, api, written, recovered, cancelledHolds };
  }
  type Held = Awaited<ReturnType<typeof heldTask>>;
  const words = "Check the violet ledger";
  const minutes = (n: number) => new Date(Date.now() + n * 60_000);
  const timer = (at: Date) => ({ monitor: { nextCheckAt: at.toISOString(), notes: "Look at the March file again", scheduledBy: "assignee" as const } });
  const stored = async (t: Held) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  /** The agent sets the timer. The task keeps the new time, in its policy and for the server's timer pass. */
  const setTimer = async (t: Held, at: Date, beside = {}) => {
    const response = await t.api("agent").patch(`/api/issues/${t.issueId}`).send({ executionPolicy: { ...timer(at), ...beside } });
    expect(await stored(t)).toMatchObject({ executionPolicy: { ...beside, monitor: { nextCheckAt: at.toISOString() } }, monitorNextCheckAt: at });
    return response;
  };
  /** The task had this policy before its provider ended. */
  const had = (t: Held, policy: { monitor: { nextCheckAt: string } } & Record<string, unknown>) => t.db.update(issues).set({
    executionPolicy: { mode: "normal", commentRequired: true, stages: [], ...policy }, monitorNextCheckAt: new Date(policy.monitor.nextCheckAt),
  }).where(eq(issues.id, t.issueId));

  realProcessIt.each([
    { write: "an agent's comment that resumes the task", wakes: true, act: (t: Held) => t.api("agent").post(`/api/issues/${t.issueId}/comments`)
      .send({ body: words, resume: true }) },
    { write: "an agent's update that resumes the task", wakes: true, act: (t: Held) => t.api("agent").patch(`/api/issues/${t.issueId}`)
      .send({ comment: words, resume: true }) },
    ...[{ repeats: "an empty blocker list", same: { blockedByIssueIds: [] } }, { repeats: "no policy", same: { executionPolicy: null } }].map(({ repeats, same }) => (
      { write: `an agent's update that resumes the task and repeats ${repeats}`, wakes: true, act: (t: Held) => t.api("agent").patch(`/api/issues/${t.issueId}`)
        .send({ comment: words, resume: true, ...same }) })),
    { write: "a person's comment", wakes: true, act: (t: Held) => t.api("person").post(`/api/issues/${t.issueId}/comments`)
      .send({ body: words }) },
    { write: "a person's document", wakes: false, act: (t: Held) => t.api("person").put(`/api/issues/${t.issueId}/documents/notes`)
      .send({ title: "Notes", format: "markdown", body: "The March file is there now." }) },
    { write: "an agent's new timer", wakes: false, act: (t: Held) => setTimer(t, minutes(30)) },
    { write: "an agent's later timer beside an unchanged review limit", wakes: false, act: async (t: Held) => {
      await had(t, { ...timer(minutes(30)), maxReviewRounds: 3 });
      return setTimer(t, minutes(60), { maxReviewRounds: 3 });
    } },
    { write: "a person takes the timer away", wakes: false, act: async (t: Held) => {
      await had(t, timer(minutes(30)));
      const response = await t.api("person").patch(`/api/issues/${t.issueId}`).send({ executionPolicy: null });
      expect(await stored(t)).toMatchObject({ executionPolicy: null, monitorNextCheckAt: null });
      return response;
    } },
  ])("resumes the same conversation once after $write", async ({ act, wakes }) => {
    const t = await heldTask();
    await t.written(await act(t), wakes);
    expect.soft(await t.cancelledHolds()).toBe(0);
    await t.recovered();
    // A second pass starts nothing more, and the ordinary sweep closes what a finished task left open.
    const runs = await t.recovered();
    expect.soft(runs.slice(2).map(run => run.status)).toEqual(["succeeded"]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    // The provider got the message once. A document is not sent, the agent reads it.
    const delivered = (await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").map(Number);
    expect(delivered).toEqual([0, wakes ? 1 : 0]);
    await t.recovery.reconcileActiveRecoveryActions({ companyId: t.companyId });
    expect((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.cause)).toEqual([]);
  }, 180_000);

  realProcessIt("starts one run when the new timer is due while the hold still stands", async () => {
    const t = await heldTask("workspace");
    await t.written(await t.api("agent").patch(`/api/issues/${t.issueId}`).send({ executionPolicy: timer(minutes(30)) }), false);
    expect((await stored(t)).monitorNextCheckAt).not.toBeNull();
    // The server's own timer pass, at a time when the timer is due. The system has not resumed the conversation yet.
    await t.heartbeat.tickIssueMonitors(minutes(31));
    // The timer waits for the hold; it is not used up.
    expect.soft(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.monitor_deferred")))).toHaveLength(1);
    expect.soft(await stored(t)).toMatchObject({ monitorLastTriggeredAt: null, monitorNextCheckAt: expect.any(Date) });
    expect.soft(await t.cancelledHolds()).toBe(0);
    await t.recovered();
    // Later passes, also of the timer, start nothing more.
    await t.heartbeat.tickIssueMonitors(minutes(120));
    expect.soft((await t.recovered()).slice(2).filter(run => run.startedAt).map(run => run.status)).toEqual(["succeeded"]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 180_000);

  realProcessIt.each([
    { decision: "lets the task wait for another one", act: async (t: Held) => {
      const other = await t.api("person").post(`/api/companies/${t.companyId}/issues`).send({ title: "Get the March file", status: "backlog" });
      return t.api("person").patch(`/api/issues/${t.issueId}`).send({ blockedByIssueIds: [other.body.id] });
    } },
    { decision: "sets a timer and changes the review limit in the same update", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`)
      .send({ executionPolicy: { ...timer(minutes(30)), maxReviewRounds: 3 } }) },
    { decision: "gives the task to nobody", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`).send({ assigneeAgentId: null, status: "todo" }) },
    { decision: "closes the task", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`).send({ status: "cancelled" }) },
    { decision: "parks the task", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`).send({ status: "backlog" }) },
  ])("starts nothing when a person $decision", async ({ act }) => {
    const t = await heldTask();
    await t.written(await act(t), false);
    expect(await t.recovered()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 180_000);
});
