import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { recoveryService } from "../recovery/service.js";

// The provider ended at thread/resume, before any work, and the server owes the task its next start in the same conversation.
// To do and In progress say "go on", whoever sets them and however often: they must not take that start away. Every case is played
// to its end: how often the task started, and in which conversation.
describeEmbeddedPostgres("a task that somebody sets to To do while the server owes it a start", () => {
  const task = piCrashFixture();
  type Who = "another agent" | "the task's own agent" | "a person";

  async function owedTask() {
    const t = await task("timeout");
    expect(await t.holds()).toMatchObject([{ cause: "native_provider_process_crashed", ownerType: "system", status: "active" }]);
    const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Lead", role: "ceo", status: "idle", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    // The route runs on a server that doesn't know the provider. A run without a task fills the agent's only place, so that a start
    // which a write asks for happens afterwards, on the server that does.
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const writes = async (agentId: string) => (await t.db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: t.companyId, agentId, status: "running",
      startedAt: new Date(), responsibleUserId: t.owner }).returning())[0]!;
    const own = await writes(t.agentId), others = await writes(other!.id);
    const api = (who: Who) => {
      const app = express(), run = who === "another agent" ? others : own;
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = who === "a person" ? { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
          memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }
          : { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: run.agentId, runId: run.id };
        next();
      });
      app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), t.companyId)))));
      app.use(errorHandler);
      return request(app);
    };
    const patch = async (who: Who, body: Record<string, unknown>, id: string = t.issueId) => {
      const response = await api(who).patch(`/api/issues/${id}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
      return response.body as { status: string };
    };
    /** The writers' own runs have ended, and the server's sweep takes back what they held of the task. */
    const written = async () => {
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
      await recoveryService(t.db, { enqueueWakeup: t.heartbeat.wakeup }).sweepStaleIssueLocks({ companyId: t.companyId, issueId: t.issueId });
    };
    /** The server's own passes, twice: a second one starts nothing more. */
    const passes = async () => { await t.recover("ok"); return (await t.recover("ok")).filter(run => run.id !== own.id); };
    const status = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
    return { ...t, api, patch, written, passes, status };
  }
  type Owed = Awaited<ReturnType<typeof owedTask>>;
  async function startsOnce(t: Owed) {
    const runs = await t.passes();
    expect.soft(runs.slice(2).map(run => [run.status, run.nativeSessionId === t.first.nativeSessionId])).toEqual([["succeeded", true]]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }

  realProcessIt.each([
    { who: "another agent", sets: ["todo"] }, { who: "another agent", sets: ["todo", "todo"] }, { who: "another agent", sets: ["todo", "in_progress"] },
    { who: "the task's own agent", sets: ["todo"] }, { who: "a person", sets: ["todo"] }, { who: "a person", sets: ["todo", "todo"] },
  ] as { who: Who; sets: string[] }[])("starts once, in its conversation, after $who sets $sets", async ({ who, sets }) => {
    const t = await owedTask();
    for (const status of sets) await t.patch(who, { status });
    await t.written();
    await startsOnce(t);
  }, 180_000);

  realProcessIt("does so where several servers share the work", async () => {
    const t = await owedTask();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    await t.patch("another agent", { status: "todo" });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    await t.written();
    await startsOnce(t);
  }, 180_000);

  // The start has its own steps, and the word can come between any two of them. While the run already prepares, the route may refuse
  // the change: then the task stays as it is.
  realProcessIt.each([
    { step: "decided", who: "another agent" }, { step: "asked for", who: "another agent" }, { step: "asked for", who: "a person" },
    { step: "claimed", who: "another agent" }, { step: "claimed", who: "a person" },
    { step: "checked out", who: "another agent" }, { step: "about to open", who: "a person" },
  ] as { step: string; who: Who }[])("does so when the start is already $step and $who sets To do", async ({ step, who }) => {
    const t = await owedTask();
    let said = 0;
    const say = async () => {
      if (said++) return;
      const { status, body } = await t.api(who).patch(`/api/issues/${t.issueId}`).send({ status: "todo" });
      expect([200, 409], JSON.stringify(body)).toContain(status);
    };
    if (step === "claimed") t.edits.beforeCheckout = say;
    if (step === "checked out") t.edits.beforeDispatch = say;
    if (step === "about to open") t.edits.duringSetup = say;
    if (step === "decided" || step === "asked for") {
      await t.settle();
      if (step === "decided") await say();
      // The agent's only place is still taken: the run is there and waits.
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      if (step === "asked for") {
        expect((await t.runs()).filter(run => run.status === "queued")).toHaveLength(1);
        await say();
      }
    }
    await t.written();
    await startsOnce(t);
    expect(said).toBeGreaterThan(0);
  }, 180_000);

  realProcessIt("waits for an open task that it is blocked by, and starts once in its conversation when that one is done", async () => {
    const t = await owedTask();
    const [blocker] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Get the March file", status: "in_progress", priority: "medium",
      assigneeUserId: t.owner, responsibleUserId: t.owner, createdByUserId: t.owner }).returning();
    await t.patch("another agent", { status: "blocked", blockedByIssueIds: [blocker!.id] });
    await t.written();
    expect(await t.passes()).toHaveLength(2);
    // As above: the route's own server finds no free place.
    const [busy] = await t.db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: t.companyId, agentId: t.agentId, status: "running",
      startedAt: new Date(), responsibleUserId: t.owner }).returning();
    await t.patch("a person", { status: "done" }, blocker!.id);
    await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.reason, "issue_blockers_resolved")))).length, { timeout: 60_000 }).toBeGreaterThan(0);
    await t.db.delete(activityLog).where(eq(activityLog.runId, busy!.id));
    await t.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, busy!.id));
    await startsOnce(t);
  }, 180_000);

  realProcessIt.each([
    { what: "closes the task", act: (t: Owed) => t.patch("a person", { status: "done" }) },
    { what: "gives the task to somebody else", act: (t: Owed) => t.patch("a person", { assigneeAgentId: null, assigneeUserId: t.owner, status: "todo" }) },
    { what: "parks the task", act: (t: Owed) => t.patch("a person", { status: "backlog" }) },
  ])("starts nothing when a person $what", async ({ act }) => {
    const t = await owedTask();
    await act(t);
    await t.written();
    expect(await t.passes()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    await settleUnrecoverableExecutions(t.db, new Date());
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 180_000);
});
