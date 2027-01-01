// Fork: an agent that works on one task changes the priority of another task of its own and saves a document there, while that task's
// finished session is idle. Neither must take the task's lock: the idle session then can't be saved when it closes, its Runner runs out of
// its permit, and every later start in that sandbox is refused. The task route, queue, PostgreSQL, executor, idle timer
// and Runner are the product's own; only the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";

const IDLE_MS = 5_000;

describeEmbeddedPostgres("a priority and a document changed by a run of another task", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(() => t?.close());

  /** The task's turn is over and its session idle, with a check booked for later: the task stays in progress. */
  async function idleTask() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig as object, idleTimeoutMs: IDLE_MS } }).where(eq(agents.id, t.agentId));
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    return first!;
  }
  /** A run of the same agent, at work on the given task. */
  async function runOn(issueId: string) {
    const id = randomUUID();
    await t.db.insert(heartbeatRuns).values({ id, companyId: t.companyId, agentId: t.agentId, issueId, status: "running", runtimeMode: "native", invocationSource: "on_demand",
      startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: { issueId, taskId: issueId } });
    return id;
  }
  async function anotherTask() {
    const id = randomUUID();
    await t.db.insert(issues).values({ id, companyId: t.companyId, title: "Another task", status: "in_progress", priority: "medium",
      assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    return id;
  }
  function save(runId: string, priority: string, document = false) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", source: "agent_jwt", agentId: t.agentId, companyId: t.companyId, runId, responsibleUserId: t.owner } as Express.Request["actor"];
      next();
    });
    app.use("/api", issueRoutes(t.db, {} as never));
    app.use(errorHandler);
    return document ? request(app).put(`/api/issues/${t.issueId}/documents/rounds`).send({ title: "Rounds", format: "markdown", body: priority })
      : request(app).patch(`/api/issues/${t.issueId}`).send({ priority });
  }
  const lock = async () => {
    const [row] = await t.db.select({ checkout: issues.checkoutRunId, execution: issues.executionRunId }).from(issues).where(eq(issues.id, t.issueId));
    return row;
  };

  boxIt("is saved, and the task's idle session still closes and goes on in its conversation", async () => {
    const first = await idleTask();
    const writer = await runOn(await anotherTask());
    expect((await save(writer, "high")).status).toBe(200);
    expect((await save(writer, "One row.", true)).status).toBe(201);

    // The session's own idle timer closes it: either its conversation is saved again, or the close is on record as failed.
    const closed = async () => {
      const failed = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, first.id),
        eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")));
      if (failed.length) return (failed[0]!.payload as { failureCode: string }).failureCode;
      const saves = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first.id));
      return saves.length > 1 && [...t.boxes.values()].every(box => box.runners() === 0) ? "saved" : "open";
    };
    await expect.poll(closed, { timeout: 60_000, interval: 250 }).not.toBe("open");
    expect(await closed()).toBe("saved");

    await t.say("Check April too.");
    const next = (await t.drain()).filter(run => run.issueId === t.issueId).at(-1)!;
    expect(next.status, next.error ?? "next turn").toBe("succeeded");
    expect(next.nativeSessionId).toBe(first.nativeSessionId);
    expect((await t.model()).filter(entry => entry.event === "turn").at(-1)).toMatchObject({ before: 1 });
  }, 240_000);

  boxIt("leaves the task free for its own run, which still takes and holds it", async () => {
    await idleTask();
    const writer = await runOn(await anotherTask());
    expect((await save(writer, "high")).status).toBe(200);
    expect((await save(writer, "One row.", true)).status).toBe(201);
    expect(await lock()).toEqual({ checkout: null, execution: null });

    const own = await runOn(t.issueId);
    expect((await save(own, "low")).status).toBe(200);
    expect(await lock()).toEqual({ checkout: own, execution: own });
    expect((await save(writer, "medium")).status).toBe(409);
  }, 240_000);
});
