import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { and, eq, inArray } from "drizzle-orm";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { attentionService } from "../attention.js";
import * as heartbeatModule from "../heartbeat.js";
import { CAP_START_REFUSED } from "./native-tool-call-limit.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

// A turn ended at a limit, and the server continues it by itself. These are the rules of what may come between.
describeEmbeddedPostgres("between a turn that a limit ended and its continuation", () => {
  const open = piConversationFixture();
  type Task = Awaited<ReturnType<typeof open>>;
  const LIMITS = ["cap", "cut", "cut-unsaved"];
  const NOTE = { cap: "Continue from where the previous run stopped", cut: "the conversation could not be saved in time", "cut-unsaved": "the conversation could not be saved in time" } as Record<string, string>;
  const waiting = async (t: Task) => (await t.runs()).find(run => run.status === "scheduled_retry");
  const turns = async (t: Task) => (await readFile(t.turns, "utf8")).trim().split("\n").length;
  const due = async (t: Task) => { await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 25 * 60_000)); return t.drain(); };
  const person = (t: Task) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    return app;
  };
  /** The page's own Stop button on that run. */
  async function stop(t: Task, runId: string) {
    const app = person(t);
    app.use("/api", agentRoutes(t.db)); app.use(errorHandler);
    const response = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId), eq(activityLog.action, "heartbeat.cancelled"))),
      "the task's activity tells of it").not.toEqual([]);
  }
  const recorded = async (t: Task, runId: string) => ({
    events: (await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "lifecycle")))).map(event => event.message).filter(message => message === "run cancelled"),
    activity: (await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, runId), eq(activityLog.action, "heartbeat.cancelled"), eq(activityLog.actorType, "user")))).length });
  async function endsAtLimit(t: Task, mode: string) {
    await writeFile(t.mode, mode); await t.wake(); await writeFile(t.mode, "ok");
    const next = await waiting(t);
    expect(next?.retryOfRunId).toBeTruthy();
    return next!;
  }

  realProcessIt.each(LIMITS)("a person's Stop after the decision to continue, before the run has ended, holds: %s", async mode => {
    const t = await open(undefined, true);
    await writeFile(t.mode, mode);
    const transact = t.db.transaction.bind(t.db);
    let pressed: { on: string; status: string } | undefined;
    t.db.transaction = (async (...args: unknown[]) => {
      const value = await (transact as (...a: unknown[]) => Promise<{ issue?: { id: string }; decision?: { runId: string } } | undefined>)(...args);
      if (!pressed && value?.issue?.id === t.issueId && value.decision?.runId && value.decision.runId !== t.first.id) {
        const source = (await t.runs()).find(run => run.id === value.decision!.runId)!;
        pressed = { on: source.id, status: source.status };
        const app = person(t);
        app.use("/api", agentRoutes(t.db)); app.use(errorHandler);
        expect((await request(app).post(`/api/heartbeat-runs/${source.id}/cancel`).send({})).status).toBe(200);
      }
      return value;
    }) as typeof t.db.transaction;
    try { await t.wake(); } finally { t.db.transaction = transact; }
    expect(pressed).toMatchObject({ status: "running" });
    expect.soft(await waiting(t), "nothing is announced any more").toBeUndefined();
    const withdrawn = (await t.runs()).find(run => run.retryOfRunId === pressed!.on)!;
    expect.soft(await recorded(t, withdrawn.id), "the withdrawn attempt and the task's activity tell of it").toEqual({ events: ["run cancelled"], activity: 1 });
    const before = await turns(t);
    await writeFile(t.mode, "ok");
    await due(t); await due(t);
    expect(await turns(t)).toBe(before);
  }, 90_000);

  realProcessIt.each(LIMITS)("a person's Stop on the finished run takes its continuation: %s", async mode => {
    const t = await open(undefined, true);
    const next = await endsAtLimit(t, mode), before = await turns(t);
    const finished = (await t.runs()).find(run => run.id === next.retryOfRunId)!;
    await stop(t, finished.id);
    expect.soft(await waiting(t)).toBeUndefined();
    expect.soft((await t.runs()).find(run => run.id === finished.id)?.resultJson, "a finished run's result stays as it was").toEqual(finished.resultJson);
    expect.soft(await recorded(t, next.id)).toEqual({ events: ["run cancelled"], activity: 1 });
    await due(t); await due(t);
    expect(await turns(t)).toBe(before);
  }, 90_000);

  realProcessIt.each(LIMITS)("a person who stops the planned continuation gets no card for it, before or after: %s", async mode => {
    const t = await open(undefined, true);
    const cards = async () => (await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "all" })).items
      .filter(item => [item.subject.id, item.relatedIssue?.id, item.subject.metadata?.sourceIssueId].includes(t.issueId)).map(item => item.whyNow);
    const next = await endsAtLimit(t, mode), before = await turns(t);
    expect(await cards(), "the task goes on by itself").toEqual([]);
    await stop(t, next.retryOfRunId!);
    expect(await waiting(t)).toBeUndefined();
    expect.soft(await cards(), "the person stopped it and knows").toEqual([]);
    for (let pass = 0; pass < 2; pass++) {
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await due(t);
    }
    expect.soft(await cards()).toEqual([]);
    expect(await turns(t)).toBe(before);
  }, 90_000);

  realProcessIt.each(LIMITS)("a Stop on the finished run also holds once the continuation opens: %s", async mode => {
    const t = await open(undefined, true);
    const next = await endsAtLimit(t, mode), before = await turns(t);
    t.edits.duringSetup = async () => { t.edits.duringSetup = undefined; await stop(t, next.retryOfRunId!); };
    await due(t);
    expect(t.edits.duringSetup, "it was opening").toBeUndefined();
    await due(t);
    expect(await turns(t)).toBe(before);
    expect((await t.runs()).find(run => run.id === next.id)?.resultJson).toMatchObject({ cancelledByActorType: "user" });
  }, 90_000);

  realProcessIt.each(LIMITS)("a Stop pressed again while the continuation waits in line changes nothing: %s", async mode => {
    const t = await open(undefined, true);
    const next = await endsAtLimit(t, mode), before = await turns(t);
    // The agent works on one thing at a time and is busy elsewhere, so the continuation that is due stays in line.
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const [busy] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", startedAt: new Date(),
      invocationSource: "on_demand", runtimeMode: "legacy", contextSnapshot: {} }).returning();
    await due(t);
    const continuation = async () => (await t.runs()).find(run => run.id === next.id)!;
    const presses = () => t.db.select().from(activityLog).where(and(inArray(activityLog.entityId, [next.retryOfRunId!, next.id]), eq(activityLog.action, "heartbeat.cancelled")));
    expect((await continuation()).status).toBe("queued");
    await stop(t, next.retryOfRunId!);
    const first = (await continuation()).resultJson;
    expect(first).toMatchObject({ sourceRunStop: { userId: t.owner } });
    expect(await presses()).toHaveLength(1);
    await Promise.all([stop(t, next.retryOfRunId!), stop(t, next.retryOfRunId!)]);
    expect.soft((await continuation()).resultJson, "the first Stop stands").toEqual(first);
    expect.soft(await presses(), "one withdrawal is told once").toHaveLength(1);
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await due(t); await due(t);
    expect.soft(await turns(t)).toBe(before);
    expect.soft(await continuation()).toMatchObject({ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    // Recovery does not take the stopped task for a stranded one.
    for (let pass = 0; pass < 2; pass++) {
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await due(t);
    }
    expect(await turns(t)).toBe(before);
  }, 90_000);

  realProcessIt.each(LIMITS)("a comment on the task's page starts one turn, which hears where the last one stood: %s", async mode => {
    const t = await open(undefined, true);
    await endsAtLimit(t, mode);
    const before = await turns(t), app = person(t);
    const service = vi.spyOn(heartbeatModule, "heartbeatService").mockReturnValue(t.heartbeat);
    try {
      app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(t.root, "storage"))))); app.use(errorHandler);
      const response = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body: "Check the violet ledger", clientRequestId: randomUUID() });
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      await t.drain(); await due(t); await due(t);
    } finally { service.mockRestore(); }
    expect(await turns(t)).toBe(before + 1);
    const said = JSON.stringify((await t.runs()).at(-1)!.runnerProfileJson);
    expect(said).toContain(NOTE[mode]);
    expect(said, "it cannot know what holds the task by now").not.toContain("nothing is blocked");
  }, 90_000);

  realProcessIt.each(LIMITS.flatMap(mode => ["is not due yet", "waits in line already"].map(when => ({ mode, when }))))(
    "a comment sent while the agent has no free place, and the continuation $when, starts one turn that hears it: $mode", async ({ mode, when }) => {
    const t = await open(undefined, true);
    const next = await endsAtLimit(t, mode), before = await turns(t), app = person(t);
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const [busy] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", startedAt: new Date(),
      invocationSource: "on_demand", runtimeMode: "legacy", contextSnapshot: {} }).returning();
    if (when === "waits in line already") {
      await due(t);
      expect((await t.runs()).find(run => run.id === next.id)?.status).toBe("queued");
    }
    const service = vi.spyOn(heartbeatModule, "heartbeatService").mockReturnValue(t.heartbeat);
    try {
      app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(t.root, "storage"))))); app.use(errorHandler);
      const response = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body: "Check the violet ledger", clientRequestId: randomUUID() });
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      await due(t);
      expect(await turns(t), "nothing starts while no place is free").toBe(before);
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await due(t); await due(t);
    } finally { service.mockRestore(); }
    expect.soft(await turns(t)).toBe(before + 1);
    const after = (await t.runs()).filter(run => run.id !== busy!.id);
    expect.soft(after.filter(run => ["queued", "running", "scheduled_retry"].includes(run.status)), "nothing is left waiting").toEqual([]);
    expect.soft(JSON.stringify(after.filter(run => run.status === "succeeded").at(-1)!.runnerProfileJson)).toContain("Check the violet ledger");
    expect.soft((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status, "no needless card").not.toBe("blocked");
  }, 90_000);

  realProcessIt.each(LIMITS)("a new conversation does not hear of the turn that it does not know: %s", async mode => {
    const t = await open(undefined, true);
    await endsAtLimit(t, mode);
    expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    expect(await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId))).toEqual([]);
    await t.heartbeat.cancelRun((await waiting(t))!.id, "Superseded", { expectedStatus: "scheduled_retry", errorCode: CAP_START_REFUSED });
    const last = (await t.wake()).at(-1)!;
    expect(last.status, last.error ?? "went on").toBe("succeeded");
    expect(JSON.stringify(last.runnerProfileJson)).not.toContain(NOTE[mode]);
  }, 90_000);

  realProcessIt.each(LIMITS)("a run that is asked for as a new conversation does not hear of the turn before: %s", async mode => {
    const t = await open(undefined, true);
    await endsAtLimit(t, mode);
    // Withdrawn for the person's request itself, so nothing else starts the task.
    const next = (await waiting(t))!;
    await t.db.update(heartbeatRuns).set({ status: "cancelled", errorCode: CAP_START_REFUSED, finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.id));
    await t.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, next.wakeupRequestId!));
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, forceFreshSession: true } });
    const last = (await t.drain()).at(-1)!;
    expect(last.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(last.status, last.error ?? "went on").toBe("succeeded");
    expect(JSON.stringify(last.runnerProfileJson)).not.toContain(NOTE[mode]);
  }, 90_000);

  realProcessIt.each(LIMITS)("input that starts nothing by itself does not take the continuation's place: %s", async mode => {
    const t = await open(undefined, true);
    const next = await endsAtLimit(t, mode), before = await turns(t);
    await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId, preDispatchInputOnly: true } });
    await due(t);
    expect((await t.runs()).find(run => run.id === next.id)?.status).toBe("succeeded");
    expect(await turns(t)).toBe(before + 1);
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status).not.toBe("blocked");
  }, 90_000);
});
