// Fork: the company's Emergency STOP cuts an agent off in the middle of an answer. After Resume he answers by himself, in a chat as in a
// task, once. He waits for no message, and a message that the person writes first is answered together with the question that was cut off.
// Real PostgreSQL, board routes, queue, workers, executor and Runner. The sandbox provider and the model are the stand-ins of
// refusing-sandbox-provider.fork.ts.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, authUsers, companies, heartbeatRunEvents, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { emergencyButton, joinSplitServers, startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { getCompanyStopStatus } from "../company-emergency-stop.js";
import { FRESH_CONTINUATION_MAX_CONSECUTIVE, FRESH_CONTINUATION_SCHEMA } from "../fresh-continuation-fallback.js";
import { registerDbPluginWorkerManager } from "../plugin-worker-registry.js";

describeEmbeddedPostgres("an answer that the company's Emergency STOP cut off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const question = "Check the April ledger.", soon = { timeout: 90_000, interval: 250 }, later = { timeout: 240_000, interval: 500 };

  /** `play` begins when the agent is in the middle of his answer to `question`, his second turn here. */
  async function midAnswer(place: "task" | "chat", play: (s: Awaited<ReturnType<typeof scene>>) => Promise<void>,
    options: { writesFile?: boolean; startContinuations?: () => boolean } = {}) {
    const s = await scene(place, options.startContinuations);
    try {
      await s.board.write("Check the March ledger.");
      await expect.poll(async () => (await s.t.runs()).map(run => run.status), soon).toEqual(["succeeded"]);
      await expect.poll(async () => (await s.task()).status, soon).toBe(place === "chat" ? "in_review" : "done");
      await s.t.endlessTurns(true);
      if (options.writesFile) await s.t.writeMonthOnNextTurn();
      await s.board.write(question);
      await expect.poll(() => s.t.heard(question), soon).toBe(1);
      const runId = (await s.t.runs()).at(-1)!.id;
      await expect.poll(async () => (await s.t.db.select({ event: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, runId))).map(row => row.event), soon).toContain("turn.started");
      await play(s);
    } finally { await s.close(); }
  }
  async function scene(place: "task" | "chat", startContinuations?: () => boolean) {
    const t = await refusingSandboxTask(fixture, { ownCompany: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    t.provider.reopenRecordedFolder = true;
    if (place === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting",
      status: "in_review" }).where(eq(issues.id, t.issueId));
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const stopWorkers = await startServerWorkers({ ...t, settleNativeHolds: true, startContinuations });
    const press = emergencyButton(t.db, t.companyId, t.owner), board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    const agent = async () => (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!;
    return { t, board, task,
      stop: async () => {
        await press("emergency-stop");
        await expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).verifiedStopped, later).toBe(true);
        await t.endlessTurns(false);
      },
      resume: () => press("emergency-resume"),
      ready: () => expect.poll(async () => (await agent()).lifecycleState, soon).toBe("ready"),
      /** The server's own checks of the chat, also those that come later. How often the question has reached the agent by then. */
      heardInTheEnd: async () => {
        for (let pass = 0; pass < 2; pass++) {
          await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
          await t.drain();
        }
        return t.heard(question);
      },
      /** The product's own lines in the chat, without the one that names a new conversation. */
      notes: async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
        .map(line => line.body).filter(body => !body.startsWith("New session")),
      /** The person's own Stop, on the page's route. */
      personStops: async () => {
        const app = express().use(express.json(), (req, _res, next) => {
          Object.assign(req, { actor: { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true } });
          next();
        }).use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
        await request(app).post(`/api/heartbeat-runs/${(await t.runs()).at(-1)!.id}/cancel`).send({}).expect(200);
      },
      close: async () => {
        Object.assign(t.provider, { refuse: () => false, resume: undefined, refuseAcquire: false });
        await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
        await t.endlessTurns(false);
        for (const run of await t.runs()) if (run.status === "running") await t.heartbeat.cancelRun(run.id).catch(() => undefined);
        await stopWorkers();
        await t.db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null })
          .where(eq(companies.id, t.companyId));
        await leave();
        await t.close();
        vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
      } };
  }

  boxIt.each(["task", "chat"] as const)("goes on by itself after Resume, once, and not before (%s)", place => midAnswer(place, async s => {
    await s.stop();
    expect(await s.heardInTheEnd(), "before Resume").toBe(1);
    await s.resume();
    await expect.poll(() => s.t.heard(question), later).toBe(2);
    await expect.poll(async () => (await s.task()).status, soon).toBe(place === "chat" ? "in_review" : "done");
    expect(await s.heardInTheEnd()).toBe(2);
    expect((await s.board.page()).interruption?.state ?? "resolved").toBe("resolved");
  }), 600_000);

  boxIt("goes on after a second STOP as well, and hears what it had done before the first", () => midAnswer("chat", async s => {
    await s.t.answersStop();
    await s.t.calls("create_task", { title: "Ask the bank", description: "Ask for the April statement.", idempotencyKey: "ask-the-bank" });
    await expect.poll(() => s.t.toolAnswers(), soon).toHaveLength(1);
    await s.stop();
    await s.t.endlessTurns(true);
    await s.resume();
    await expect.poll(() => s.t.heard(question), later).toBe(2);
    const again = (await s.t.turns()).filter(turn => turn.text!.includes(question))[1]!;
    expect(again.text).toMatch(/That run already did these, and they exist now: created subtasks \S+ [^;]*Ask the bank/);
    await s.stop();
    await s.resume();
    await expect.poll(() => s.t.heard(question), later).toBe(3);
    await expect.poll(async () => (await s.task()).status, soon).toBe("in_review");
    expect(await s.heardInTheEnd()).toBe(3);
  }), 600_000);

  const booked = async (s: Awaited<ReturnType<typeof scene>>) => (await s.t.holds()).map(hold => hold.evidence.continuationDelivery);
  boxIt.each(["while the STOP is on", "right after Resume", "once the server's own start is booked"])("one turn answers the question and what the person writes %s", async when => {
    let start = !when.includes("booked");
    await midAnswer("chat", async s => {
      const more = "Check the May ledger.";
      await s.t.answersStop();
      await s.stop();
      if (when === "while the STOP is on") await s.board.write(more);
      await s.resume();
      if (!start) await expect.poll(() => booked(s), later).toEqual(["pending"]);
      if (when !== "while the STOP is on") await s.board.write(more);
      await expect.poll(() => s.t.heard(more), later).toBe(1);
      start = true;
      const turns = await s.t.turns();
      expect(turns).toHaveLength(3);
      for (const words of [question, more]) expect(turns[2]!.text).toContain(`Address this request in the current authorized conversation response: ${words}`);
      await expect.poll(async () => (await s.task()).status, soon).toBe("in_review");
      expect(await s.heardInTheEnd()).toBe(2);
      expect(await s.t.turns()).toHaveLength(3);
    }, { startContinuations: () => start });
  }, 600_000);

  boxIt.each(["alone", "and the company's STOP after it"])("a person's own Stop stays a Stop, %s", how => midAnswer("chat", async s => {
    const alone = how === "alone";
    if (alone) await s.t.answersStop();
    await s.personStops();
    if (alone) await expect.poll(async () => (await s.t.runs()).at(-1)!.status, soon).not.toBe("running");
    else {
      await s.stop();
      await s.resume();
      await s.ready();
    }
    expect(await s.heardInTheEnd()).toBe(1);
  }), 600_000);

  boxIt.each(["began anew", "went to another person"])("nothing starts in a chat that %s meanwhile", how => midAnswer("chat", async s => {
    await s.t.answersStop();
    await s.stop();
    if (how === "began anew") await s.board.write("/new");
    else await handOver(s);
    await s.resume();
    await s.ready();
    if (how === "began anew") await expect.poll(async () => (await s.task()).conversationSessionGeneration, soon).toBe(1);
    expect(await s.heardInTheEnd()).toBe(1);
  }), 600_000);
  async function handOver(s: Awaited<ReturnType<typeof scene>>) {
    const other = `other-${s.t.owner}`;
    await s.t.db.insert(authUsers).values({ id: other, name: "Ben", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await s.t.db.update(issues).set({ conversationUserId: other }).where(eq(issues.id, s.t.issueId));
  }

  boxIt.each(["began anew", "went to another person"])("nothing starts in a chat that %s while the server's own start was booked", async how => {
    let start = false;
    await midAnswer("chat", async s => {
      await s.t.answersStop();
      await s.stop();
      await s.resume();
      await expect.poll(() => booked(s), later).toEqual(["pending"]);
      if (how === "began anew") {
        await s.board.write("/new");
        await expect.poll(async () => (await s.task()).conversationSessionGeneration, soon).toBe(1);
      } else await handOver(s);
      start = true;
      await expect.poll(() => booked(s), later).not.toEqual(["pending"]);
      expect(await s.heardInTheEnd()).toBe(1);
    }, { startContinuations: () => start });
  }, 600_000);

  boxIt("waits until the files of the cut turn are saved, and has them", () => midAnswer("chat", async s => {
    let refused = true;
    s.t.provider.refuse = ({ direction }) => direction === "out" && refused;
    await s.t.answersStop();
    await s.stop();
    await s.resume();
    await s.ready();
    expect(await s.heardInTheEnd()).toBe(1);
    expect((await s.board.page()).executionBlocker.nextAction).toContain("Recovering saved work");
    refused = false;
    await expect.poll(() => s.t.heard(question), later).toBe(2);
    await expect.poll(async () => (await s.task()).status, soon).toBe("in_review");
    const folder = (await s.t.runs()).at(-1)!.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    expect(readFileSync(join(s.t.boxes.get(folder.providerLeaseId)!.outside(folder.remoteCwd), "month.txt"), "utf8")).toBe("March");
    expect(await s.heardInTheEnd()).toBe(2);
  }, { writesFile: true }), 600_000);

  boxIt("says in the chat why it can't start yet, once, and goes on when that ends", () => midAnswer("chat", async s => {
    const limit = (maxDailyRuns: number | null) => s.t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxDailyRuns } } }).where(eq(agents.id, s.t.agentId));
    await s.t.answersStop();
    await s.stop();
    await limit(2);
    await s.resume();
    await s.ready();
    expect(await s.heardInTheEnd()).toBe(1);
    const { interruption } = await s.board.page();
    expect(interruption).toMatchObject({ state: "retry_scheduled", nextRetryAt: expect.stringMatching(/T00:00:00\.000Z$/) });
    expect(await s.notes()).toEqual(["Worker reached its daily run limit. Your message is saved and sends automatically when the limit resets at 00:00 UTC."]);
    await limit(null);
    await s.heardInTheEnd();
    await expect.poll(() => s.t.heard(question), later).toBe(2);
    expect(await s.heardInTheEnd()).toBe(2);
  }), 600_000);

  boxIt("says in the chat that it needs a message once the server has given up, and the message brings both answers", () => midAnswer("chat", async s => {
    const more = "Check the May ledger.", recordedAt = new Date().toISOString();
    await s.t.answersStop();
    await s.stop();
    // Made up: eight starts in a row that came to nothing.
    await s.t.db.insert(issueRecoveryActions).values(Array.from({ length: FRESH_CONTINUATION_MAX_CONSECUTIVE }, (_, n) => ({ companyId: s.t.companyId,
      sourceIssueId: s.t.issueId, kind: "active_run_watchdog", cause: "fresh_continuation", fingerprint: `earlier:${n}`, status: "resolved", outcome: "restored",
      ownerType: "system", resolvedAt: new Date(), attemptCount: 1, nextAction: "Went on.", evidence: { runId: randomUUID(), continuationDelivery: "delivered",
        freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(), recordedAt, delivery: "recorded" } } })));
    await s.resume();
    await s.ready();
    expect(await s.heardInTheEnd()).toBe(1);
    const page = await s.board.page();
    expect([page.interruption.state, page.executionBlocker.nextAction]).toEqual(["failed", "Saved work recovered. Send a message to continue."]);
    await s.board.write(more);
    await expect.poll(() => s.t.heard(more), later).toBe(1);
    expect((await s.t.turns())[2]!.text).toContain(question);
    await expect.poll(async () => (await s.task()).status, soon).toBe("in_review");
  }), 600_000);
});
