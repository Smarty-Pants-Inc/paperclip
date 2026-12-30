import { randomUUID } from "node:crypto";
import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork (task-text-turn.fork.ts): an agent at work gets one more turn when the title or text of its task
// changes. Each turn is a real program of the process adapter. It asks the gate below and ends only when
// the gate answers, so a change is saved while the turn runs, without any waiting on the clock.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a task's title or text changes while its agent works", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let gate: Server;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let worker: ReturnType<typeof createDeliveryWorkCoordinator>;
  const arrived: ServerResponse[] = [];
  const held = new Set<ServerResponse>();
  let waiter: ((turn: ServerResponse) => void) | undefined;
  let open = false;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("task-text-turn-");
    db = createDb(database.connectionString);
    gate = createServer((_req, res) => {
      if (open) return void res.end();
      held.add(res);
      if (waiter) { waiter(res); waiter = undefined; } else arrived.push(res);
    });
    await new Promise<void>(resolve => gate.listen(0, "127.0.0.1", resolve));
  }, 90_000);

  afterEach(async () => {
    openGate();
    await worker?.stop();
    await heartbeat?.drainActiveRunExecutions();
    open = false;
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });

  afterAll(async () => {
    gate?.close();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** The next turn that starts, held open until the returned function is called. */
  async function nextTurn() {
    const res = arrived.shift() ?? await new Promise<ServerResponse>(resolve => { waiter = resolve; });
    return () => { res.end(); };
  }

  /** Lets every turn end at once from here on, so that an unexpected one shows in the list of turns. */
  function openGate() {
    open = true;
    arrived.length = 0;
    for (const res of held) res.end();
    held.clear();
  }

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = "local-board";
    await db.insert(authUsers).values({ id: userId, name: "Person", email: "person@example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "Text turn", issuePrefix: "TXT", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      membershipRole: "owner", status: "active" });
    const address = gate.address() as AddressInfo;
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "idle",
      adapterType: "process",
      adapterConfig: { command: process.execPath, cwd: process.cwd(), env: { GATE_URL: `http://127.0.0.1:${address.port}/` },
        args: ["-e", "fetch(process.env.GATE_URL).then(r => r.text())"] },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, identifier: "TXT-1", title: "First title",
      description: "First text", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId });

    heartbeat = heartbeatService(db);
    worker = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    await heartbeat.registerDeferredReceiptWork(worker, () => true).ready;

    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "local_trusted" }));
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use(errorHandler);

    /** A person's save, through the task update. */
    const save = (body: Record<string, unknown>, status = 200) =>
      request(app).patch(`/api/issues/${issueId}`).send(body).then(res => {
        expect(res.status, JSON.stringify(res.body)).toBe(status);
      });
    const comment = (body: string) => request(app).post(`/api/issues/${issueId}/comments`).send({ body }).expect(201);
    /** The agent's own change, as the task update makes it for an agent. */
    const agentSaves = (body: Record<string, unknown>) => issueService(db).update(issueId, { ...body, actorAgentId: agentId });
    const task = async () => (await db.select().from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))))[0]!;
    const turns = () => db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    /** Ends every held turn and waits until no turn is queued or running. */
    const settle = async () => {
      openGate();
      await expect.poll(async () => {
        await heartbeat.drainActiveRunExecutions();
        return (await turns()).filter(run => run.status === "queued" || run.status === "running").length;
      }, { timeout: 30_000 }).toBe(0);
    };
    const reasons = async () => (await turns()).map(run => run.contextSnapshot?.wakeReason);

    // Not awaited before the turn has started: the call may return only when that turn ends.
    const woken = heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    const endFirst = await nextTurn();
    void woken;
    return { issueId, save, comment, agentSaves, task, turns, settle, reasons, endFirst };
  }

  const given = (run: { contextSnapshot: Record<string, unknown> | null }) =>
    run.contextSnapshot?.paperclipIssue as { title: string; description: string };

  it("gives one more turn with the last text after several changes", async () => {
    const { save, agentSaves, turns, settle, reasons, endFirst } = await fixture();
    await save({ title: "Second title" });
    await save({ description: "Second text" });
    await save({ title: "Third title" });
    await agentSaves({ status: "done" });
    endFirst();
    const endSecond = await nextTurn();
    expect(given((await turns())[1]!)).toMatchObject({ title: "Third title", description: "Second text" });
    await agentSaves({ status: "done" });
    endSecond();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned", "issue_text_changed"]);
  }, 60_000);

  it("opens the task again when the agent finished without the change", async () => {
    const { save, agentSaves, task, turns, settle, endFirst } = await fixture();
    await save({ description: "Changed text" });
    await agentSaves({ status: "done" });
    endFirst();
    const endSecond = await nextTurn();
    expect((await task()).status).not.toBe("done");
    expect(given((await turns())[1]!).description).toBe("Changed text");
    await agentSaves({ status: "done" });
    endSecond();
    await settle();
  }, 60_000);

  it("gives one turn for a changed text and a comment that both wait", async () => {
    const { save, comment, agentSaves, turns, settle, endFirst } = await fixture();
    await save({ title: "Changed title" });
    await comment("And one more thing.");
    await agentSaves({ status: "done" });
    endFirst();
    const endSecond = await nextTurn();
    expect(given((await turns())[1]!).title).toBe("Changed title");
    await agentSaves({ status: "done" });
    endSecond();
    await settle();
    expect(await turns()).toHaveLength(2);
  }, 60_000);

  it("owes the turn for a text typed during a turn and saved after it, and nothing for one typed later", async () => {
    const { save, agentSaves, task, turns, settle, reasons, endFirst } = await fixture();
    const typedDuringTheTurn = new Date().toISOString();
    await agentSaves({ status: "done" });
    endFirst();
    await settle();
    // Typed and saved while the agent is idle.
    await save({ title: "Typed later" });
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
    await save({ title: "From the future", textEditStartedAt: new Date(Date.now() + 60_000).toISOString() }, 400);
    open = false;
    await save({ description: "Typed during the turn", textEditStartedAt: typedDuringTheTurn });
    const endSecond = await nextTurn();
    expect((await task()).status).not.toBe("done");
    expect(given((await turns())[1]!).description).toBe("Typed during the turn");
    await agentSaves({ status: "done" });
    endSecond();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned", "issue_text_changed"]);
  }, 60_000);

  it.each([
    ["the agent changes its own title", [], [{ title: "The agent's own title" }]],
    ["a save changes nothing", [{ title: "First title", description: "First text" }], []],
    ["a text goes back to what the turn started with", [{ description: "Briefly different" }, { description: "First text" }], []],
  ] as const)("gives no turn when %s", async (_what, saves, ownSaves) => {
    const { save, agentSaves, settle, reasons, endFirst } = await fixture();
    for (const body of saves) await save(body);
    for (const body of ownSaves) await agentSaves(body);
    await agentSaves({ status: "done" });
    endFirst();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
  }, 60_000);

  it.each(["done", "cancelled"])("gives no turn once a person sets the task to %s", async status => {
    const { save, task, settle, reasons, endFirst } = await fixture();
    await save({ description: "Changed text" });
    await save({ status });
    endFirst();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
    expect((await task()).status).toBe(status);
  }, 60_000);
});
