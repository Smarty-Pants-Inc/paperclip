// Fork: a turn has ended on a person's order, and its computer is lost before the files are saved. The run then ends as failed, not as succeeded.
// Real routes, queue, worker, PostgreSQL, Runner and the server's own passes; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, issues, issueThreadInteractions } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

describeEmbeddedPostgres("a turn that a person ended, and its computer is lost before the files are saved", () => {
  const fixture = nativeRestartFixture(), boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  objectStorage(fixture);
  // Each case in a company of its own: a start that fails on the task of the case before would hold back this one's automatic starts.
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopWork = async () => {};
  afterEach(async () => { await t?.endlessTurns(false); await stopWork(); stopWork = async () => {}; await t?.close(); });
  const startWork = async () => { stopWork = await startServerWorkers({ ...t, settleNativeHolds: true }); };
  const turnsBegun = (turns: number) => expect.poll(async () => (await t.turns()).length, { timeout: 5 * 60_000 }).toBe(turns);
  const MIN = 60_000;

  /** The board's own routes, as the signed-in person. */
  async function asks(path: string, body = {}) {
    const actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
    const options = { pluginWorkerManager: t.pluginWorkerManager };
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    const app = express().use(express.json(), (req, _res, next) => { Object.assign(req, { actor }); next(); })
      .use("/api", agentRoutes(t.db, options), issueTreeControlRoutes(t.db, options), issueRoutes(t.db, storage, options)).use(errorHandler);
    const answer = await request(app).post(`/api/${path}`).send(body);
    expect(answer.status, answer.text).toBeLessThan(300);
    return answer.body;
  }

  /** The agent's second turn is at work, and the person has said yes on a card meanwhile. */
  async function turnWithYes(untilStopped = true) {
    t = await refusingSandboxTask(fixture, { ownCompany: true });
    t.provider.reopenRecordedFolder = true;
    await t.say("Check March.");
    await t.drain();
    await startWork();
    await (untilStopped ? t.endlessTurns(true) : t.waitForInput());
    await t.say("Check April.");
    await turnsBegun(2);
    const [first, second] = await t.runs();
    // The server knows of the turn now. Before that a press would cancel the run instead of ending the turn.
    await expect.poll(async () => (await eventsOf(second!.id)).includes("turn.started"), { timeout: MIN }).toBe(true);
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation",
      createdByAgentId: t.agentId, sourceRunId: first!.id, continuationPolicy: "wake_assignee", title: "File the ledger?",
      payload: { version: 1, prompt: "File the ledger?" } }).returning();
    await asks(`issues/${t.issueId}/interactions/${card!.id}/accept`);
    const [start] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      sql`${agentWakeupRequests.payload}->>'interactionId' = ${card!.id}`));
    expect(start?.status, "the yes waits behind the turn").toBe("deferred_issue_execution");
    await t.endlessTurns(false);
    return { runId: second!.id };
  }

  const eventsOf = async (runId: string) => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq))).map(event => event.type);
  const turnEnds = async (runId: string) => (await eventsOf(runId)).filter(type => /^turn\.(completed|interrupted|cancelled|failed)$/.test(type));
  /** The person presses, and the press is answered. Once that run's turn has ended, the provider has lost the computer: the first thing that the
   * save asks of it waits for the answer, so that the press itself is not what fails, and then finds nothing there. */
  async function losesComputerAfter<T>(runId: string, press: () => Promise<T>): Promise<T> {
    let answered!: () => void;
    const answer = new Promise<void>(resolve => { answered = resolve; });
    t.provider.before = async (_method, id) => {
      const box = id === undefined ? undefined : t.boxes.get(id);
      if (!box || !(await turnEnds(runId)).length) return;
      await answer;
      if (t.boxes.delete(id!)) await box.stop();
    };
    try { return await press(); } finally { answered(); }
  }
  async function endsAsFailed(runId: string, endsWith = "turn.interrupted") {
    const ended = await vi.waitUntil(async () => {
      const run = (await t.runs()).find(one => one.id === runId)!;
      return run.status === "running" ? undefined : run;
    }, { timeout: 5 * MIN, interval: 200 });
    t.provider.before = undefined;
    expect([ended!.status, ended!.errorCode]).toEqual(["failed", "native_workspace_sync_out_retry_exhausted"]);
    expect((await turnEnds(runId))[0], "the turn had ended before the computer was lost").toBe(endsWith);
    return ended!;
  }
  /** The server starts again after this time, and its passes look at the task as it stands then. */
  async function later(minutes: number) {
    await stopWork();
    await advanceStoredTimeBesideWork(t.db, minutes * MIN);
    // The press stands inside the run's result, where the helper doesn't look.
    for (const at of ["requestedAt", "lastPressedAt"]) await t.db.execute(sql`update heartbeat_runs set result_json = jsonb_set(result_json, array['personStop', ${at}::text],
      to_jsonb(to_char((result_json#>>array['personStop', ${at}::text])::timestamptz at time zone 'UTC' - make_interval(mins => ${minutes}), 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')))
      where result_json#>>array['personStop', ${at}::text] is not null`);
    await startWork();
  }
  /** The runs after the one that lost its computer. */
  const since = async () => (await t.runs()).slice(2);
  async function nothingStarts(what: string) {
    await vi.waitUntil(async () => (await since()).length > 0, { timeout: 20_000, interval: 200 }).catch(() => undefined);
    expect((await since()).map(run => [run.status, run.contextSnapshot?.source]), what).toEqual([]);
  }
  /** One start of the interrupted work, and no second one. The yes that waited behind it then has its own turn. The server starts it as soon as it has
   * given the lost files up: it tries them for some minutes, and on a busy computer for longer. */
  async function goesOnOnce() {
    const again = async () => (await since()).filter(run => run.contextSnapshot?.source !== "issue.interaction.accept");
    for (let round = 0; round < 5 && !await vi.waitUntil(async () => (await again()).length > 0, { timeout: 30_000, interval: 200 }).catch(() => false); round++) await later(6);
    // A start can fall before its turn, and the server then tries it once more.
    const worked = async () => (await again()).filter(run => run.status === "succeeded").length;
    await expect.poll(worked, { timeout: 2 * MIN, interval: 200 }).toBe(1);
    await vi.waitUntil(async () => !(await t.runs()).some(run => ["queued", "running"].includes(run.status)), { timeout: 2 * MIN, interval: 200 });
    const all = (await t.runs()).length;
    await later(10);
    await vi.waitUntil(async () => (await t.runs()).length > all, { timeout: 20_000, interval: 200 }).catch(() => undefined);
    expect(await worked()).toBe(1);
  }
  /** The person writes. `heard`: which turns were given this message to answer. A later turn's history repeats it, and that doesn't count. */
  async function writes(body: string) {
    const { id } = await asks(`issues/${t.issueId}/comments`, { body, clientRequestId: randomUUID() });
    return { heard: async () => {
      const given = await t.db.select({ runId: agentWakeupRequests.runId }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
        sql`${agentWakeupRequests.payload}::text like ${`%${id}%`} and ${agentWakeupRequests.runId} is not null`));
      const runs = new Set(given.map(one => one.runId));
      expect(await t.heard(body), "the words reached the model").toBeGreaterThan(0);
      return (await t.runs()).filter(run => runs.has(run.id)).map(run => run.status);
    } };
  }

  boxIt("starts nothing by itself after their Stop, not even the work of their yes, and hears their next message once", async () => {
    const { runId } = await turnWithYes();
    await losesComputerAfter(runId, () => asks(`heartbeat-runs/${runId}/cancel`));
    expect((await endsAsFailed(runId)).resultJson?.personStop).toMatchObject({ userId: t.owner });
    // The server gives the lost files up after five minutes. From then on nothing but the Stop keeps its passes from starting the task again.
    for (const minutes of [6, 10, 20]) {
      await later(minutes);
      await nothingStarts(`${minutes} minutes later`);
    }
    const message = await writes("Now check May.");
    await expect.poll(async () => (await since()).map(run => run.status)[0], { timeout: 2 * MIN }).toBe("succeeded");
    expect(await message.heard()).toEqual(["succeeded"]);
  }, 15 * MIN);

  boxIt.each([true, false])("goes on once after a Pause of the task, as soon as the person resumes it (and wakes the agent: %s)", async wakeAgents => {
    const { runId } = await turnWithYes();
    const { hold } = await losesComputerAfter(runId, () => asks(`issues/${t.issueId}/tree-holds`, { mode: "pause" }));
    expect((await endsAsFailed(runId)).resultJson).toMatchObject({ personStop: { userId: t.owner }, treeHoldTurnStop: { holdId: hold.id } });
    await later(6);
    await nothingStarts("while the task is paused");
    await asks(`issues/${t.issueId}/tree-holds/${hold.id}/release`, { metadata: { wakeAgents } });
    await goesOnOnce();
  }, 15 * MIN);

  boxIt("goes on by itself once when nobody had ended the turn", async () => {
    const { runId } = await turnWithYes(false);
    await losesComputerAfter(runId, () => t.releaseAnswer());
    expect((await endsAsFailed(runId, "turn.completed")).resultJson?.personStop).toBeUndefined();
    await later(6);
    await later(10);
    await goesOnOnce();
  }, 15 * MIN);

  boxIt.each(["a task", "a chat"])("starts nothing by itself after their Stop of the very first turn of %s either, until they write", async where => {
    t = await refusingSandboxTask(fixture, { ownCompany: true });
    t.provider.reopenRecordedFolder = true;
    if (where === "a chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    await startWork();
    await t.endlessTurns(true);
    await t.say("Check March.");
    await turnsBegun(1);
    const runId = (await t.runs())[0]!.id, later1 = async () => (await t.runs()).slice(1).map(run => [run.status, run.contextSnapshot?.wakeReason, run.contextSnapshot?.source]);
    await expect.poll(async () => (await eventsOf(runId)).includes("turn.started"), { timeout: MIN }).toBe(true);
    await t.endlessTurns(false);
    await losesComputerAfter(runId, () => asks(`heartbeat-runs/${runId}/cancel`));
    await endsAsFailed(runId);
    for (const minutes of [0, 6, 10, 20]) {
      if (minutes) await later(minutes);
      await vi.waitUntil(async () => (await later1()).length > 0, { timeout: 20_000, interval: 200 }).catch(() => undefined);
      expect(await later1(), `${minutes} minutes later`).toEqual([]);
    }
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(task?.unblockDescriptor, "no word of the old Stop stays on the task").toBeNull();
    // The first start after the Stop is the one of their message. Whether it can open the conversation is another matter: no save of it exists yet.
    await asks(`issues/${t.issueId}/comments`, { body: "Now check May.", clientRequestId: randomUUID() });
    await expect.poll(async () => (await later1())[0]?.slice(1), { timeout: MIN })
      .toEqual(where === "a chat" ? ["issue_commented", "issue.comment"] : ["issue_reopened_via_comment", "issue.comment.reopen"]);
  }, 15 * MIN);

  boxIt("hears a message that the person writes right after their Stop, once", async () => {
    let message!: Awaited<ReturnType<typeof writes>>;
    const stopsAndWrites = async (runId: string) => { await asks(`heartbeat-runs/${runId}/cancel`); message = await writes("Now check May."); };
    const { runId } = await turnWithYes();
    await losesComputerAfter(runId, () => stopsAndWrites(runId));
    await endsAsFailed(runId);
    await goesOnOnce();
    expect(await message.heard()).toEqual(["succeeded"]);
  }, 15 * MIN);

  boxIt("carries out a yes that the person gives right after their Stop, once", async () => {
    const { runId } = await turnWithYes();
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation", createdByAgentId: t.agentId,
      sourceRunId: runId, continuationPolicy: "wake_assignee", title: "Close the month?", payload: { version: 1, prompt: "Close the month?" } }).returning();
    await losesComputerAfter(runId, async () => { await asks(`heartbeat-runs/${runId}/cancel`); await asks(`issues/${t.issueId}/interactions/${card!.id}/accept`); });
    await endsAsFailed(runId);
    const turns = async () => (await since()).filter(run => run.contextSnapshot?.interactionId === card!.id).map(run => run.status);
    for (let round = 0; round < 5 && !await vi.waitUntil(async () => (await turns()).length > 0, { timeout: 30_000, interval: 200 }).catch(() => false); round++) await later(6);
    await expect.poll(turns, { timeout: 2 * MIN, interval: 200 }).toEqual(["succeeded"]);
  }, 15 * MIN);
});
