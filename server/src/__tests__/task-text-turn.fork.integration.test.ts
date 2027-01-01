import { randomUUID } from "node:crypto";
import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inspect } from "node:util";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { logger } from "../middleware/logger.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { returnQueuedStopInput } from "../services/person-stop-before-turn.js";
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
    const prefix = `T${companyId.slice(0, 6).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Text turn", issuePrefix: prefix, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      membershipRole: "owner", status: "active" });
    const address = gate.address() as AddressInfo;
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "idle",
      adapterType: "process",
      adapterConfig: { command: process.execPath, cwd: process.cwd(), env: { GATE_URL: `http://127.0.0.1:${address.port}/` },
        args: ["-e", "fetch(process.env.GATE_URL).then(r => r.text())"] },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${prefix}-1`, title: "First title",
      description: "First text", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId });

    heartbeat = heartbeatService(db);
    const workErrors: unknown[] = [];
    worker = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { workErrors.push(error); } });
    await heartbeat.registerDeferredReceiptWork(worker, () => true).ready;

    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "local_trusted" }));
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);

    /** A person's save, through the task update. */
    const save = (body: Record<string, unknown>, status = 200) =>
      request(app).patch(`/api/issues/${issueId}`).send(body).then(res => {
        expect(res.status, JSON.stringify(res.body)).toBe(status);
      });
    const comment = (body: string) => request(app).post(`/api/issues/${issueId}/comments`).send({ body }).expect(201);
    /** The agent's own change, as the task update makes it for an agent. */
    const agentSaves = (body: Record<string, unknown>) => issueService(db).update(issueId, { ...body, actorAgentId: agentId });
    /** A second person's save, as the task update writes it for them. */
    const otherSaves = (body: Record<string, unknown>) => issueService(db).update(issueId, { ...body, actorUserId: "other-person" });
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
    /** The agent no longer starts when it is asked to, only by its timer. */
    const switchOffWaking = () => db.update(agents)
      .set({ runtimeConfig: { heartbeat: { wakeOnDemand: false, intervalSec: 0, maxConcurrentRuns: 1 } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    /** The person presses Stop on the first turn. */
    const stop = async () => {
      const [first] = await turns();
      await request(app).post(`/api/heartbeat-runs/${first!.id}/cancel`).send({}).expect(200);
    };
    const block = async () => {
      const blockerId = randomUUID();
      await db.insert(issues).values({ id: blockerId, companyId, identifier: `${prefix}-2`, title: "Comes first", status: "todo",
        responsibleUserId: userId });
      await issueService(db).update(issueId, { blockedByIssueIds: [blockerId] });
    };
    /** A wake that only claims to be an owed text turn, sent through the public wake route. */
    const claimTextWake = () => request(app).post(`/api/agents/${agentId}/wakeup`).send({
      source: "automation", triggerDetail: "system", reason: "issue_text_changed",
      payload: { issueId, mutation: "task_text_change" },
    });
    /** What is saved to start later, with why it waits. */
    const waiting = async () => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .map(wake => [wake.reason, (wake.payload?.executionWait as { reason?: string } | undefined)?.reason] as const)
      .sort(([left], [right]) => String(left).localeCompare(String(right)));
    /** Who the saved turn is for. */
    const waitsFor = async () => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .map(wake => wake.requestedByActorId);
    /** What the Stop does with the input that waits, for a press at the given time. `lockedWakeIds`: all that this Stop has locked. */
    const handBack = async (pressedAt: string, presser = userId, lockedWakeIds?: string[]) => {
      const [first] = await turns();
      await db.transaction(tx => returnQueuedStopInput(tx, { id: first!.id, companyId, agentId, issueId },
        { userId: presser, pressedAt }, { lockedWakeIds }));
    };
    /**
     * A try that gave up before it began, as when another run still has the agent's files, and the retry that the
     * server makes of it. `owed`: the wake behind the try is a saved text turn, and does not only give its reason.
     */
    const retryOfTry = async (owed: boolean) => {
      const wakeId = randomUUID(), tryId = randomUUID(), now = new Date();
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_text_changed", status: "cancelled", finishedAt: now,
        payload: { issueId, ...(owed ? { mutation: "task_text_change" } : {}) } });
      await db.insert(heartbeatRuns).values({ id: tryId, companyId, agentId, issueId, scopeKind: "issue", invocationSource: "automation",
        triggerDetail: "system", status: "cancelled", finishedAt: now, wakeupRequestId: wakeId, responsibleUserId: userId,
        errorCode: "agent_directory_busy", resultJson: { executionRecovery: { kind: "agent_directory_wait", providerWorkStarted: false },
          cancellation: { source: "control_plane", expected: true, initiator: { type: "system" }, recordedAt: now.toISOString(),
            reason: "Waiting for another run of this agent to finish with its files" } },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_text_changed", dependencyBlockedInteraction: true } });
      await db.update(issues).set({ status: "in_progress", executionRunId: tryId, executionLockedAt: now })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const retry = await heartbeat.scheduleBoundedRetry(tryId, { now, retryReason: "agent_directory_busy", delayMs: 0, maxAttempts: 1,
        preserveWakeContext: true });
      expect(retry).toMatchObject({ outcome: "scheduled" });
      await heartbeat.promoteDueScheduledRetries(now);
      await heartbeat.resumeQueuedRuns();
      await settle();
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, tryId)));
      return [run!.status, run!.errorCode];
    };
    /** The database refuses to write why the saved text turn waits. */
    const refuseToWait = () => db.execute(sql.raw(`
      create function refuse_wait() returns trigger language plpgsql as $$ begin raise exception 'no wait for now'; end $$;
      create trigger refuse_wait before update on agent_wakeup_requests for each row
        when (new.company_id = '${companyId}' and new.payload ? 'executionWait' and new.payload->>'mutation' = 'task_text_change')
        execute function refuse_wait();`));
    /** A press that reaches the turn while it already ends: it is on record there and gives nothing back. */
    const recordPress = async () => {
      const [first] = await turns();
      await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString(), userId } } })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, first!.id)));
    };
    return { issueId, waiting, waitsFor, recordPress, handBack, retryOfTry, refuseToWait, workErrors, save, comment, agentSaves, otherSaves, task, turns, settle, reasons, endFirst, switchOffWaking, stop, block, claimTextWake };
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
    // As the page's text editor saves: with a save id and the words it started from.
    await save({ description: "Typed during the turn", expectedDescription: "First text", textSaveId: randomUUID(),
      textEditStartedAt: typedDuringTheTurn });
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

  it("starts nothing while waking on demand is off, as for a comment", async () => {
    const { save, comment, agentSaves, task, settle, reasons, endFirst, switchOffWaking } = await fixture();
    await switchOffWaking();
    await save({ description: "Changed text" });
    await comment("And one more thing.");
    await agentSaves({ status: "done" });
    endFirst();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
    expect((await task()).status).toBe("done");
  }, 60_000);

  it("gives no turn for a change saved before the person presses Stop", async () => {
    const { save, settle, reasons, stop } = await fixture();
    await save({ description: "Changed text" });
    await stop();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
  }, 60_000);

  it("holds a change saved after the Stop as it holds a message sent then", async () => {
    const { save, comment, waiting, turns, settle, stop } = await fixture();
    const typedDuringTheTurn = new Date().toISOString();
    await stop();
    await settle();
    await comment("Sent after the Stop.");
    await save({ description: "Saved after the Stop", textEditStartedAt: typedDuringTheTurn });
    // A stopped process leaves its run to be checked first. Both are kept for that, neither is thrown away.
    await expect.poll(waiting, { timeout: 30_000 }).toEqual([
      ["issue_commented", "execution_recovery"], ["issue_text_changed", "execution_recovery"],
    ]);
    expect(await turns()).toHaveLength(1);
  }, 60_000);

  it("keeps a change saved after the press when the Stop hands back what waited before it", async () => {
    const { save, waiting, handBack, settle } = await fixture();
    const before = new Date().toISOString();
    await save({ description: "Changed text" });
    await handBack(before);
    expect(await waiting()).toEqual([["issue_text_changed", undefined]]);
    await handBack(new Date().toISOString());
    expect(await waiting()).toEqual([]);
    await settle();
  }, 60_000);

  it("keeps the turn through my Stop when someone else changed the text too", async () => {
    const { save, otherSaves, waiting, waitsFor, handBack, settle } = await fixture();
    await otherSaves({ title: "Their title" });
    await save({ description: "My text" });
    await handBack(new Date().toISOString());
    expect(await waiting()).toEqual([["issue_text_changed", undefined]]);
    expect(await waitsFor()).toEqual(["other-person"]);
    await settle();
  }, 60_000);

  it.each([
    ["their change is the first", true], ["their change is saved after my press", false],
  ])("gives no turn once both who changed the text have pressed Stop, and %s", async (_order, theirsFirst) => {
    const { save, agentSaves, otherSaves, waiting, handBack, settle, reasons } = await fixture();
    if (theirsFirst) await otherSaves({ title: "Their title" });
    await save({ description: "My text" });
    const myPress = new Date().toISOString();
    // Each press takes back what its own person had saved by then, whatever the other one saved since.
    if (!theirsFirst) await expect.poll(() => new Date().toISOString() > myPress).toBe(true);
    if (!theirsFirst) await otherSaves({ title: "Their title" });
    await handBack(myPress);
    expect(await waiting()).toEqual([["issue_text_changed", undefined]]);
    await handBack(new Date().toISOString(), "other-person");
    expect(await waiting()).toEqual([]);
    await agentSaves({ status: "done" });
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
  }, 60_000);

  it("gives no turn for a change before a Stop that is only on record", async () => {
    const { save, agentSaves, recordPress, settle, reasons, endFirst } = await fixture();
    await save({ description: "Changed text" });
    await recordPress();
    await agentSaves({ status: "done" });
    endFirst();
    await settle();
    expect(await reasons()).toEqual(["issue_assigned"]);
  }, 60_000);

  it("leaves a saved turn alone that a Stop has not locked", async () => {
    const { save, waiting, handBack, settle } = await fixture();
    await save({ description: "Changed text" });
    await handBack(new Date().toISOString(), undefined, []);
    expect(await waiting()).toEqual([["issue_text_changed", undefined]]);
    await settle();
  }, 60_000);

  it("names only the request in the log when a text saved after a Stop can't start its turn", async () => {
    const { save, settle, stop, refuseToWait, workErrors } = await fixture();
    const typedDuringTheTurn = new Date().toISOString();
    await stop();
    await settle();
    await refuseToWait();
    const warn = vi.spyOn(logger, "warn");
    await save({ description: "Saved after the Stop", textEditStartedAt: typedDuringTheTurn });
    await expect.poll(() => workErrors.length, { timeout: 30_000 }).toBeGreaterThan(0);
    const told = warn.mock.calls.filter(call => call.some(part => String(part).includes("saved after a Stop")));
    warn.mockRestore();
    expect(told).toHaveLength(1);
    expect(told[0]![0]).toEqual({ requestId: expect.any(String) });
    // The database's error carries the whole query with its values.
    expect(inspect([told, workErrors], { depth: 20 })).not.toMatch(/no wait for now|update "agent_wakeup_requests"/);
  }, 60_000);

  it("runs the owed turn on a blocked task, and no wake that only claims to be one", async () => {
    const { save, turns, settle, endFirst, block, claimTextWake } = await fixture();
    await block();
    await save({ description: "Changed text" });
    endFirst();
    await settle();
    const ran = async () => (await turns()).filter(run => run.status === "succeeded").map(run => run.contextSnapshot?.wakeReason);
    // Behind a follow-up turn that the blocker cancels, the saved turn is looked at again after 30 s.
    await expect.poll(ran, { timeout: 75_000 }).toEqual(["issue_assigned", "issue_text_changed"]);
    // As for a comment: the agent may answer, and the blocked work still waits.
    expect((await turns()).find(run => run.contextSnapshot?.wakeReason === "issue_text_changed")!.contextSnapshot)
      .toMatchObject({ dependencyBlockedInteraction: true, unresolvedBlockerCount: 1 });
    await settle();
    await claimTextWake();
    await settle();
    expect(await ran()).toEqual(["issue_assigned", "issue_text_changed"]);
  }, 150_000);

  it("runs the server's retry of a text turn on a blocked task", async () => {
    const { settle, endFirst, block, retryOfTry } = await fixture();
    await block();
    endFirst();
    await settle();
    expect(await retryOfTry(true)).toEqual(["succeeded", null]);
  }, 60_000);

  it("runs no retry of another turn on a blocked task, though a text turn of that task ran before", async () => {
    const { save, agentSaves, settle, reasons, endFirst, block, retryOfTry } = await fixture();
    await save({ description: "Changed text" });
    await agentSaves({ status: "done" });
    endFirst();
    const endSecond = await nextTurn();
    await block();
    endSecond();
    await settle();
    expect(await reasons()).toContain("issue_text_changed");
    expect(await retryOfTry(false)).toEqual(["cancelled", "issue_dependencies_blocked"]);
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
