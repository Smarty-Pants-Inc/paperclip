// Fork: the line to a sandbox breaks in the middle of a turn. No command to it gets a clear answer any more, so after about two minutes the
// server gives the turn up. Its files are saved and its sandbox is stopped, but the next start gets another sandbox. The turn never ended and
// is in no save; the turn before it is. What followed used to begin a new conversation. With the operator's switch on it goes on from there,
// once the provider sees the old sandbox stopped. Real queue, worker, PostgreSQL, object store, executor
// and Runner, and in one case a second server process; only the provider and the model are stand-ins.
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, nativeHarnessBackups } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/cut-line-refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/cut-line-server-background-work.fork.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { agentRoutes } from "../../routes/agents.js";
import { cutTurnRecord } from "./cut-turn-record.fork.js";
import { nobodyAsksForNew } from "./last-saved-turn-pin.fork.js";
import { holdAgentStarts } from "../../__tests__/helpers/hold-agent-starts.fork.js";

const FIRST = "Check March.", CUT = "Check April too.", NEXT = "Check June as well.";
const TOLD = "The connection to your last turn broke in the middle of it, and you don't remember that turn.";
const ELSEWHERE = "Its last commands may have run, and it may already have acted elsewhere: comments, pull requests, messages.";
const PERSON = "The connection to the agent’s computer broke in the middle of the last answer. Your agent continues on another computer, but doesn’t remember what it did there. Some of its last files may be missing.";

const RECORD = /The server has its record.*?`GET (\/api\/heartbeat-runs\/([0-9a-f-]{36})\/events\?afterSeq=\d+&limit=200)`/;

describeEmbeddedPostgres("a turn that the line to its sandbox cut off, and a start in another sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
  });
  afterEach(async () => { vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", ""); await t?.close(); }, 120_000);

  /** One finished turn, saved; then a turn at work when the line breaks. The provider's own calls still work: it stops the sandbox and says so. */
  async function lineBreaks(inVeryFirstTurn = false) {
    if (!inVeryFirstTurn) await t.say(FIRST);
    const saved = inVeryFirstTurn ? [] : await t.drain(), first = saved.at(-1)!;
    if (!inVeryFirstTurn) expect(first.status, first.error ?? "first turn").toBe("succeeded");
    if (!inVeryFirstTurn) await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first.id))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    let old = [...t.boxes.keys()][0]!;
    let gone = false, lost = false, back = false;
    let broken = false;
    const still = new Set<string>();
    // As a real provider answers a look. `awake`: somebody woke the old sandbox, and its stop is owed.
    let awake: (() => boolean) | undefined;
    t.provider.inspect = id => !t.boxes.has(id) ? "destroyed" : still.has(id) && !(id === old && awake?.()) ? "stopped" : "active";
    t.provider.before = async (method, id) => {
      if (id && ["environmentStopLease", "environmentReleaseLease"].includes(method)) still.add(id);
      if (id && method === "environmentResumeLease" && !(id === old && gone)) still.delete(id);
      if (broken && ["environmentExecute", "environmentSyncIn", "environmentSyncOut"].includes(method))
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
    };
    await t.neverEnd(true);
    void t.say(CUT).catch(() => undefined);
    const cut = async () => (await t.runs())[saved.length];
    await expect.poll(async () => { const run = await cut(); return run ? (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id))).some(event => event.type === "turn.started") : false; },
      { timeout: 60_000 }).toBe(true);
    old ??= [...t.boxes.keys()][0]!;
    const box = t.boxes.get(old)!;
    broken = true;
    t.provider.answers = () => false;
    box.cut();
    await expect.poll(async () => (await cut())!.status, { timeout: 300_000, interval: 500 }).toBe("failed");
    expect((await cut())!.error).toContain("runner_process_termination_unconfirmed");
    await t.neverEnd(false);
    broken = false;
    t.provider.answers = () => true;
    // The old sandbox is woken once more for its files. From the server's decision on, no start gets it.
    const decided = async () => (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId)))
      .some(hold => (hold.evidence as { freshContinuation?: { delivery?: string } }).freshContinuation?.delivery === "recorded");
    const watch = setInterval(() => { void decided().then(yes => {
      gone ||= yes;
      if (gone && lost && t.boxes.delete(old)) return box.stop();
    }).catch(() => undefined); }, 100);
    t.provider.resume = id => id === old && gone && !lost && !back ? "refused" : undefined;
    return { first, cut: (await cut())!, old, end: () => clearInterval(watch), isAwake: (yes: () => boolean) => { awake = yes; }, loses: () => { lost = true; },
      /** While true a start gets the old sandbox after all. */ comesBack: (yes: boolean) => { back = yes; } };
  }

  /** The agent's one place is taken, so the server's own start waits in the line. The message joins it there. */
  async function joinsWaitingStart(cutId: string, says: () => Promise<unknown>) {
    const holder = randomUUID();
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    await t.db.insert(heartbeatRuns).values({ id: holder, companyId: t.companyId, agentId: t.agentId, status: "running", startedAt: new Date(), responsibleUserId: t.owner });
    const start = await holdAgentStarts(t.db, t.agentId);
    const waiting = async () => (await t.runs()).find(run => run.retryOfRunId === cutId && run.status === "queued");
    await serverWorksUntil({ ...t, drain: async () => [] } as never, async () => await waiting() !== undefined, 120_000);
    expect(await waiting(), "the server's own start waits").toBeDefined();
    const free = async () => {
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, holder));
      await start();
    };
    await says();
    return free;
  }
  const outcome = async () => {
    const opens = await t.opens(), turns = await t.turns(), last = (await t.runs()).filter(run => run.nativeSessionId).at(-1)!;
    const told = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(row => row.authorType === "system").map(row => row.body);
    return { opens, said: turns.at(-1)!, turns, last, told, seen: JSON.stringify({ opens, before: turns.map(turn => turn.before), told,
      runs: (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId} fresh=${run.contextSnapshot?.forceFreshSession} back=${(run.runnerProfileJson?.lastSavedTurn as { missingRunIds?: string[] } | undefined)?.missingRunIds?.length ?? "no"} ${run.error ?? ""}`) }, null, 1) };
  };
  /** The agent follows the address with its own run's token, as it would with its tool. */
  const readsRecord = async (runId: string, path: string) => {
    const actor = { type: "agent", source: "agent_jwt", agentId: t.agentId, companyId: t.companyId, runId };
    const app = express().use((req, _res, next) => { Object.assign(req, { actor }); next(); }).use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    return request(app).get(path);
  };
  const anotherTurn = async () => (await t.turns()).length > 2;

  boxIt.each(["nobody writes", "a message joins the server's own start", "the server had asked for a new conversation, only because the turn did not end", "the old sandbox is still awake at first", "nobody writes and the old sandbox is destroyed", "another server takes the message and the start"])("goes on from the last saved turn when %s", async who => {
    const { first, cut, old, end, isAwake, loses } = await lineBreaks();
    const destroyed = who.endsWith("is destroyed");
    if (destroyed) loses();
    let looks = 0;
    if (who.startsWith("the old sandbox")) isAwake(() => ++looks <= 2);
    try {
      if (who.startsWith("nobody writes") || who.startsWith("the old sandbox")) await serverWorksUntil(t, anotherTurn, 240_000);
      else if (who.startsWith("a message") || who.startsWith("the server had asked")) {
        const free = await joinsWaitingStart(cut.id, async () => {
          await t.say(NEXT);
          if (who.startsWith("a message")) return;
          // It decides so when the stop is confirmed only later. Nobody else asked for it.
          const waiting = (await t.runs()).find(run => run.retryOfRunId === cut.id)!;
          await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...waiting.contextSnapshot, forceFreshSession: true, ...nobodyAsksForNew(waiting.contextSnapshot ?? {}) } }).where(eq(heartbeatRuns.id, waiting.id));
        });
        await free();
        await serverWorksUntil(t, anotherTurn, 240_000);
      } else {
        // The first server stays up, and still knows the session of the turn that was cut off.
        const other = await t.otherServer(), free = await joinsWaitingStart(cut.id, async () => undefined);
        await free();
        await t.say(NEXT, {}, other.wakeup);
      }
    } finally { end(); }
    const { opens, said, last, told, seen } = await outcome();
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "resume"]);
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(said.before, "it knows the saved turn").toBe(1);
    expect.soft(said.text).toContain(TOLD);
    expect.soft(said.text, "so that nothing is done twice").toContain(ELSEWHERE);
    const [, path, run] = said.text!.match(RECORD) ?? [];
    expect.soft(run, "where the record of the turn is that it doesn't remember").toBe(cut.id);
    expect.soft(said.text, "and since when it remembers nothing").toContain(`You remember nothing that happened since ${cut.startedAt!.toISOString().slice(0, 16).replace("T", " at ")} UTC.`);
    if (path) expect.soft((await readsRecord(last.id, path)).body.map((step: { eventType: string }) => step.eventType)).toContain("turn.started");
    expect.soft(said.text!.split(CUT), "the words of the turn that was cut off, once").toHaveLength(2);
    if (who.startsWith("the old sandbox")) expect.soft(looks, "it was asked again").toBeGreaterThan(2);
    else if (!who.startsWith("nobody writes")) expect.soft(said.text!.split(NEXT), "the new message, once").toHaveLength(2);
    expect.soft(told.filter(body => body === PERSON), seen).toHaveLength(1);
    expect.soft([...t.boxes.keys()].some(id => id !== old), "in another sandbox").toBe(true);
    expect.soft(t.boxes.has(old), "the old one keeps the turn that was cut off, when it is there").toBe(!destroyed);
  }, 600_000);

  boxIt("opens both saved turns after file recovery reaped the cut turn on the same boot", async () => {
    t.provider.files = () => "whole";
    t.provider.upSince = () => new Date(0);
    await t.say("Check February.");
    expect((await t.drain())[0]?.status).toBe("succeeded");
    const { first: saved, cut, old, comesBack, end } = await lineBreaks();
    comesBack(true);
    const receipts = async () => (await t.db.select().from(activityLog).where(eq(activityLog.entityId, cut.id)))
      .filter(row => row.action === "native.runner_lineage_reaped");
    const stops: string[] = [];
    try {
      const free = await joinsWaitingStart(cut.id, async () => {
        expect(await receipts()).toMatchObject([{ details: { runnerInstanceId: cut.runnerInstanceId } }]);
        await t.worksInFolder(); // Each execution from here appends one line, even if the answer is lost.
        t.provider.beforeOrder = async ({ args }) => {
          if (args && (args[2] === "paperclip-runner-lineage-reap" || args.includes("TERM") || args.includes("KILL"))) stops.push(args[2]!);
        };
        await t.say(NEXT);
        const waiting = (await t.runs()).find(run => run.retryOfRunId === cut.id)!;
        await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...waiting.contextSnapshot, forceFreshSession: true,
          freshOnlyAfterUnfinishedRun: true } }).where(eq(heartbeatRuns.id, waiting.id));
      });
      await free();
      await serverWorksUntil(t, async () => (await t.turns()).length > 3, 240_000);
    } finally { end(); }
    const { turns, last, said, told, seen } = await outcome();
    expect([...t.boxes.keys()], seen).toEqual([old]);
    expect(last, seen).toMatchObject({ status: "succeeded", nativeSessionId: saved.nativeSessionId,
      runnerProfileJson: { lastSavedTurn: { sandbox: "reaped", savedRunId: saved.id, lostRunId: cut.id } } });
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2, 2]);
    expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
    expect(said.text!.split(CUT)).toHaveLength(2);
    expect(await t.heard(NEXT)).toBe(1);
    const { remoteCwd } = last.runnerProfileJson!.remoteWorkspace as { remoteCwd: string };
    expect(readFileSync(join(t.boxes.get(old)!.outside(remoteCwd), "ledger.txt"), "utf8")).toBe("turn 3\n");
    expect(await t.answerCount()).toBe(3);
    expect(said.text).toContain("Check both before you do any of it again");
    expect(said.text).not.toContain("when the sandbox stopped");
    expect(told.filter(body => body.includes("The last answer was cut off."))).toHaveLength(1);
    expect(stops).toEqual([]);
    expect(await receipts()).toHaveLength(1);
  }, 600_000);

  boxIt("goes on when an upload of the cut turn's save broke off and left its row behind", async () => {
    const { first, cut, end } = await lineBreaks();
    // Nobody can finish it any more: the turn has neither an owner nor a result.
    const [saved] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first.id));
    await t.db.insert(nativeHarnessBackups).values({ ...saved!, id: randomUUID(), runId: cut.id, status: "pending" });
    try { await serverWorksUntil(t, anotherTurn, 240_000); } finally { end(); }
    const { last, opens, seen } = await outcome();
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "resume"]);
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
  }, 600_000);

  boxIt("goes on when a history store goes back with it", async () => {
    await t.stampsHistory();
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"00000000-0000-4000-8000-000000000001"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    const { first, old, end } = await lineBreaks();
    try { await serverWorksUntil(t, anotherTurn, 240_000); } finally { end(); }
    const { last, opens, seen } = await outcome();
    expect(last.status, seen).toBe("succeeded");
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect(last.runnerProfileJson?.historyContinueAfter).toEqual({ sessionId: opens[0]!.thread, runId: first.id, receiptVersionId: `v-${first.id}`, box: "kept", boxId: old });
  }, 600_000);

  boxIt("goes on at the second try when the save did not reach the new sandbox at the first", async () => {
    const { first, old, end } = await lineBreaks();
    let refused = 0;
    t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId !== old && direction === "in" && to.includes("/sessions/") && refused++ < 1;
    try { await serverWorksUntil(t, anotherTurn, 300_000); } finally { end(); }
    const { opens, said, last, told, seen } = await outcome();
    expect(refused, "the save was refused on its way").toBeGreaterThan(0);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "resume"]);
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(said.before).toBe(1);
    expect.soft(said.text).toContain(TOLD);
    expect.soft(told.filter(body => body === PERSON), seen).toHaveLength(1);
  }, 600_000);

  boxIt("goes back twice at most, also when a person writes after each start that fell", async () => {
    const { old, end } = await lineBreaks();
    const wentBack = async () => (await t.runs()).filter(run => (run.runnerProfileJson?.lastSavedTurn as { cutOff?: true } | undefined)?.cutOff);
    // Only a start that goes back is refused its save.
    t.provider.refuse = async ({ providerLeaseId, direction, to }) => providerLeaseId !== old && direction === "in" && to.includes("/sessions/")
      && (await wentBack()).some(run => run.status === "running");
    try {
      await serverWorksUntil(t, async () => (await wentBack()).some(run => run.status === "failed"), 240_000);
      for (let n = 1; n <= 4 && !await anotherTurn(); n++) {
        const ended = async () => (await t.runs()).filter(run => run.startedAt && run.finishedAt).length, before = await ended();
        await t.say(`${NEXT} (${n})`);
        await serverWorksUntil(t, async () => await ended() > before, 120_000);
      }
    } finally { end(); }
    const { opens, last, told, seen } = await outcome();
    expect((await wentBack()).length, seen).toBeLessThanOrEqual(2);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "start"]);
    expect.soft(told.filter(body => body.includes("in a new conversation")), seen).toHaveLength(1);
  }, 600_000);

  /** A history store that goes back with the conversation, once it has refused as many starts. */
  async function storeRefuses(times: number) {
    await t.stampsHistory();
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"00000000-0000-4000-8000-000000000001"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    const broke = await lineBreaks();
    await t.storeRefuses(times);
    try { await serverWorksUntil(t, anotherTurn, 300_000); } finally { broke.end(); }
    const starts = (await t.runs()).slice(2).filter(run => run.startedAt).map(run => (run.runnerProfileJson?.historyContinueAfter as { runId?: string } | undefined)?.runId ?? null);
    return { ...broke, starts, ...await outcome() };
  }

  boxIt("goes on when the history store refuses the first start that goes back", async () => {
    const { first, starts, opens, said, last, told, seen } = await storeRefuses(1);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "resume", "resume"]);
    expect(starts, "both name the same place").toEqual([first.id, first.id]);
    const [, cut] = await t.runs();
    expect.soft(said.text, "the refused start is no turn that it remembers").toContain(`You remember nothing that happened since ${cut!.startedAt!.toISOString().slice(0, 16).replace("T", " at ")} UTC.`);
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(said.before).toBe(1);
    expect.soft(said.text).toContain(TOLD);
    expect.soft(told.filter(body => body === PERSON), seen).toHaveLength(1);
  }, 600_000);

  boxIt("begins a new conversation when the history store refuses two starts that go back, and says so", async () => {
    const { first, starts, opens, said, last, told, seen } = await storeRefuses(2);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "resume", "resume", "start"]);
    expect(starts, seen).toEqual([first.id, first.id, null]);
    expect(said.before).toBe(0);
    expect(said.text).not.toContain(TOLD);
    expect(told.filter(body => body.includes("continues on another computer in a new conversation.")), seen).toHaveLength(1);
    expect(told.filter(body => body.includes("doesn’t remember")), seen).toEqual([]);
  }, 600_000);

  boxIt("goes on when the server's own start is refused in the old sandbox, before it opened a conversation, and its next one gets another", async () => {
    const { first, cut, end, comesBack } = await lineBreaks();
    const itsOwn = async () => (await t.runs()).find(run => run.retryOfRunId === cut.id)!;
    const free = await joinsWaitingStart(cut.id, async () => {
      // As the server marks it when the stop is confirmed only later. Nobody asked for a new conversation.
      const waiting = await itsOwn();
      await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...waiting.contextSnapshot, forceFreshSession: true, ...nobodyAsksForNew(waiting.contextSnapshot ?? {}) } }).where(eq(heartbeatRuns.id, waiting.id));
    });
    // It gets the old sandbox once more. Nobody can show there that the old Runner has ended, so the server refuses the start.
    comesBack(true);
    t.provider.answersCommand = args => args[2] === "paperclip-runner-port-holders" ? { exitCode: 1 } : undefined;
    try {
      await free();
      await serverWorksUntil(t, async () => (await itsOwn()).status === "failed", 120_000);
      expect((await itsOwn()).status, "the server's own start fell").toBe("failed");
      comesBack(false);
      t.provider.answersCommand = undefined;
      await serverWorksUntil(t, anotherTurn, 240_000);
    } finally { t.provider.answersCommand = undefined; end(); }
    const { opens, said, last, told, seen } = await outcome();
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "resume"]);
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(said.before, "it knows the saved turn").toBe(1);
    expect.soft(said.text).toContain(TOLD);
    expect.soft(told.filter(body => body === PERSON), seen).toHaveLength(1);
  }, 600_000);

  boxIt("begins a new conversation when the save can't be opened, and doesn't go round in circles", async () => {
    const { end } = await lineBreaks();
    // Every copy of the save is damaged, in the store and on this server, once the new sandbox is asked for.
    const before = t.provider.before!;
    let damaged = false;
    t.provider.before = async (method, id) => {
      if (method === "environmentAcquireLease" && !damaged) {
        damaged = true;
        await t.db.update(nativeHarnessBackups).set({ manifestSha256: `sha256:${"0".repeat(64)}` }).where(eq(nativeHarnessBackups.issueId, t.issueId));
        for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
          if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
        }
      }
      return before(method, id);
    };
    try { await serverWorksUntil(t, anotherTurn, 300_000); } finally { end(); }
    const { opens, said, last, seen } = await outcome();
    expect(damaged, "a new sandbox was asked for").toBe(true);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "start"]);
    expect(said.text).not.toContain(TOLD);
  }, 600_000);

  boxIt("ends at once when a person stops it while it waits for the old sandbox", async () => {
    const { cut, end, isAwake } = await lineBreaks();
    let asks: number[] = [], over = false;
    isAwake(() => { asks.push(Date.now()); return true; });
    const work = serverWorksUntil(t, async () => over, 240_000);
    try {
      const waiting = async () => (await t.runs()).find(run => run.id !== cut.id && run.status === "running");
      // Three looks in a row, each a few seconds after the one before: that is the wait.
      await expect.poll(async () => await waiting() !== undefined && asks.length > 2 && asks.slice(-2).every((at, i, last) => i === 0 || at - last[i - 1]! > 3_000),
        { timeout: 200_000, interval: 250 }).toBe(true);
      const start = (await waiting())!;
      asks = [];
      await t.heartbeat.cancelRun(start.id, "Stopped by a person");
      await new Promise(resolve => setTimeout(resolve, 12_000));
      expect(asks.length, "it asks no more").toBeLessThan(2);
      expect((await t.runs()).find(run => run.id === start.id)!.status).toBe("cancelled");
      expect((await t.opens()).map(open => open.event), "nothing was opened for it").toEqual(["start"]);
    } finally { over = true; await work.catch(() => undefined); end(); }
  }, 600_000);

  boxIt("says where the record is also when the very first turn on a task was cut off", async () => {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "");
    const { cut, comesBack, end } = await lineBreaks(true);
    comesBack(true);
    try { await serverWorksUntil(t, async () => (await t.turns()).length > 1, 300_000); } finally { end(); }
    const { said, last, seen } = await outcome();
    expect(last.nativeSessionId, seen).not.toBe(cut.nativeSessionId);
    expect(said.text!.match(RECORD)?.[2], seen).toBe(cut.id);
  }, 600_000);

  boxIt.each(["the message is another person's", "the operator's switch is off", "the old sandbox stays awake", "the turn worked in another folder", "nobody knows which folder the turn worked in"])("begins a new conversation when %s", async why => {
    if (why.startsWith("the operator")) vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "");
    if (why.startsWith("the operator")) await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"00000000-0000-4000-8000-000000000001"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    const { cut, end, isAwake } = await lineBreaks();
    if (why.startsWith("the old sandbox")) isAwake(() => true);
    if (why.startsWith("nobody knows")) await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} #- '{sessionCheckpoint,workingDirectory}'` }).where(eq(heartbeatRuns.id, cut.id));
    if (why.startsWith("the turn worked")) await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,workingDirectory}', '"/box/another-folder"')` }).where(eq(heartbeatRuns.id, cut.id));
    try {
      if (why.startsWith("the message")) {
        const id = randomUUID();
        await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
        const free = await joinsWaitingStart(cut.id, async () => {
          const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: id, body: NEXT }).returning();
          await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: id,
            payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
            contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
        });
        await free();
      }
      await serverWorksUntil(t, anotherTurn, 300_000);
    } finally { end(); }
    const { opens, turns, told, seen } = await outcome();
    // The turns after the cut one. Another person's message can get a turn of its own, behind the server's own start.
    const after = turns.slice(2);
    expect(opens.map(open => open.event), seen).toEqual(["start", "start"]);
    expect(after[0]!.before, seen).toBe(0);
    expect(after.some(turn => turn.thread === turns[0]!.thread), "nobody goes on in the old conversation").toBe(false);
    expect(after.map(turn => turn.text).join()).not.toContain(TOLD);
    const [, path, run] = after[0]!.text!.match(RECORD) ?? [];
    if (why.startsWith("the message")) expect(after.filter(turn => turn.text!.includes(NEXT)).map(turn => RECORD.test(turn.text!)), "nobody is sent to another person's turn").not.toContain(true);
    else {
      expect(run, "where the record of the turn is that it doesn't remember").toBe(cut.id);
      expect(after[0]!.text).toContain("Your last turn on this task was cut off, and you don't remember it. The server has its record");
      const reader = (await t.runs()).find(started => started.nativeSessionId && started.nativeSessionId !== cut.nativeSessionId)!, answer = await readsRecord(reader.id, path!);
      expect(answer.status, JSON.stringify(answer.body).slice(0, 300)).toBe(200);
      expect(answer.body.map((step: { eventType: string }) => step.eventType)).toContain("turn.started");
      // The route refuses an agent with low trust, so no record is named to it.
      const named = () => cutTurnRecord(t.db, reader.id, async () => ({ companyId: t.companyId, runId: reader.id, cut: cut.id }));
      expect(await named()).toContain(path);
      await t.db.update(agents).set({ permissions: { trustPreset: "low_trust_review", authorizationPolicy: {
        trustBoundary: { mode: "low_trust_review", companyId: t.companyId, issueIds: [t.issueId], allowedAgentIds: [t.agentId] } } } }).where(eq(agents.id, t.agentId));
      expect((await readsRecord(reader.id, path!)).status).toBe(403);
      expect(await named()).toBeNull();
    }
    if (why.startsWith("the message")) expect(after.some(turn => turn.text!.includes(NEXT)), "the message is heard").toBe(true);
    expect(told.filter(body => body === PERSON), seen).toEqual([]);
  }, 600_000);
});
