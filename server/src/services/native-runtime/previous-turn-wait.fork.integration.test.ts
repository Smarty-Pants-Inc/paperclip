// Fork: the server of a turn is gone, and that turn may still be at work on its computer. A Retry or a message starts nothing beside it: the
// start waits and goes on by itself, in a task and in a chat, and nobody ever takes that computer again.
import { randomUUID } from "node:crypto";
import { readdirSync, readlinkSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { asc, eq, isNotNull, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { PREVIOUS_TURN_WORDS } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { logger } from "../../middleware/logger.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const FIRST = "Check April too.", MORE = "And May?", LATER = "And June?", MINUTE = 60_000;
type Box = { outside(path: string): string; pid: number };

describeEmbeddedPostgres("a start beside a turn that may still be at work", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });
  /** From here on this server shares its work with others, as in production. */
  async function sharesWork() {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
  }

  /** Every run of the task, whichever agent's. */
  const taskRuns = () => t.db.select().from(heartbeatRuns).where(sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${t.issueId}`)
    .orderBy(asc(heartbeatRuns.createdAt));
  const last = async () => (await taskRuns()).at(-1)!;
  const settled = async () => {
    await expect.poll(async () => { await t.drain(); return (await taskRuns()).some(run => ["queued", "running"].includes(run.status)); }, { timeout: MINUTE }).toBe(false);
    return last();
  };
  const app = () => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { Object.assign(req, { actor: { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] } }); next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return app;
  };
  async function write(body: string) {
    expect((await request(app()).post(`/api/issues/${t.issueId}/comments`).send({ body, clientRequestId: randomUUID() })).status).toBeLessThan(300);
    await new Promise(resolve => setTimeout(resolve, 500));
    return settled();
  }
  async function press() {
    const failed = (await t.runs()).findLast(run => run.status === "failed")!;
    const answer = await request(app()).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
    await new Promise(resolve => setTimeout(resolve, 500));
    return settled();
  }
  const page = async () => (await request(app()).get(`/api/issues/${t.issueId}`)).body;
  /** The lines of this file in the task's folder of that box. */
  async function lines(box: Box, name: string) {
    let found = 0;
    for (const path of await readdir(box.outside("/box"), { recursive: true }).catch(() => [] as string[]))
      if (path === name || path.endsWith(`/${name}`)) found = Math.max(found, (await readFile(join(box.outside("/box"), path), "utf8").catch(() => "")).split("\n").filter(Boolean).length);
    return found;
  }

  /** The task's second turn runs on another server and writes a line a second into the folder. Then that server is gone, and nobody hears
   * from the turn again. */
  async function turnWithoutItsServer(input: { chat?: boolean; saved?: boolean; connectionLost?: boolean }) {
    if (input.chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    await t.worksInFolder();
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const other = await t.otherServer();
    await t.endlessTurns(true);
    void t.say(FIRST, {}, other.wakeup).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: MINUTE }).toBe(2);
    const second = await last(), [id, box] = [...t.boxes.entries()].at(-1)! as unknown as [string, Box];
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id));
    await (t.pluginWorkerManager as unknown as { call(...args: unknown[]): Promise<unknown> }).call("p", "environmentExecute", { lease: { providerLeaseId: id }, command: "sh", args: ["-c",
      `(setsid sh -c 'while :; do echo old >> $(dirname $(find ${(lease!.metadata?.remoteCwd as string | undefined) ?? "/box"} -name unchecked.txt | head -1))/old-turn.txt; sleep 1; done' >/dev/null 2>&1 &)`] });
    await expect.poll(() => lines(box, "old-turn.txt"), { timeout: 20_000 }).toBeGreaterThan(1);
    other.child.kill("SIGKILL");
    await t.endlessTurns(false);
    await t.db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_session_interrupted", error: "The server stopped", finishedAt: new Date(),
      controllerLeaseExpiresAt: new Date(Date.now() - MINUTE) }).where(eq(heartbeatRuns.id, second.id));
    // The save of its files ended with the server's last breath, and the run says so. Or HQ took the folder from it.
    if (input.saved) await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{remoteWorkspace,state}', '"saved"')` }).where(eq(heartbeatRuns.id, second.id));
    if (input.saved || input.connectionLost) {
      const [folder] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, lease!.executionWorkspaceId!)), remote = folder!.metadata!.remoteWorkspace as { epoch: number };
      await t.db.update(executionWorkspaces).set({ metadata: { ...folder!.metadata, remoteWorkspace: { ...remote, epoch: remote.epoch + 1, writerRunId: null, dirty: false, location: null } } }).where(eq(executionWorkspaces.id, folder!.id));
    }
    await t.db.update(issues).set({ status: "blocked", executionRunId: null, checkoutRunId: null, executionLockedAt: null }).where(eq(issues.id, t.issueId));
    await t.db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null, phase: "observed", nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, second.id));
    if (input.connectionLost) {
      // HQ had given the turn up itself, because the connection to its Runner broke: it writes the turn's end in the Runner's name.
      const [seq] = await t.db.select({ last: sql<number>`coalesce(max(${heartbeatRunEvents.seq}), 0)::int` }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, second.id));
      await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: second.id, agentId: t.agentId, seq: seq!.last + 1, eventType: "turn.failed",
        payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
      await t.db.update(heartbeatRuns).set({ errorCode: "native_provider_terminal_failed", error: "Notification transport failed closed" }).where(eq(heartbeatRuns.id, second.id));
      await t.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_provider_terminal_failed",
        failureDetail: { originalFailureCode: "notification_transport_failed", providerSessionEstablished: true, providerEventsExist: true } }).where(eq(nativeRunFinalizations.runId, second.id));
    }
    await t.db.update(environmentLeases).set({ status: "retained", cleanupStatus: "success" }).where(eq(environmentLeases.id, lease!.id));
    await sharesWork();
    return { first: first!, second, lease: lease!, id, box };
  }

  /** As a real provider: a stop keeps every program where it is, a wake lets it go on. `confirms`: whether an order to stop is ever answered. */
  function realStops(old: { id: string; box: Box }, confirms: boolean) {
    const stopped = new Set<string>();
    let woken = false, atStop: { lines: number; turns: number } | undefined;
    const signal = (id: string, name: "SIGSTOP" | "SIGCONT") => {
      const net = (pid: string | number) => { try { return readlinkSync(`/proc/${pid}/ns/net`); } catch { return null; } };
      const box = t.boxes.get(id) as unknown as Box, own = net(box.pid);
      if (own && own !== net(process.pid)) for (const pid of readdirSync("/proc"))
        if (/^\d+$/.test(pid) && Number(pid) !== box.pid && net(pid) === own) try { process.kill(Number(pid), name); } catch { /* It has just ended. */ }
    };
    const manager = t.pluginWorkerManager as unknown as { call(plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]): Promise<unknown> };
    const call = manager.call.bind(manager);
    manager.call = async (plugin, method, params, ...rest) => {
      const id: string = params.providerLeaseId ?? params.lease?.providerLeaseId;
      if (method === "environmentResumeLease" && id === old.id) woken = true;
      if (/Destroy|Stop/.test(method) && id === old.id && !confirms) throw new JsonRpcCallError({ code: -32000, message: "The provider did not answer in time" });
      if (method === "environmentStopLease" && t.boxes.has(id)) {
        signal(id, "SIGSTOP"); stopped.add(id);
        if (id === old.id) atStop ??= { lines: await lines(old.box, "old-turn.txt"), turns: (await t.turns()).length };
        return { state: "stopped", providerLeaseId: id };
      }
      if (method === "environmentResumeLease" && stopped.delete(id)) signal(id, "SIGCONT");
      return call(plugin, method, params, ...rest);
    };
    return { woken: () => woken, atStop: () => atStop };
  }

  /** Nobody acts: the server starts what it has planned, when it is due. The time in between is skipped. How many minutes that took. */
  async function goesOn(upTo = Infinity) {
    let minutes = 0;
    for (let n = 0; n < 90 && minutes < upTo && (await last()).status === "scheduled_retry"; n++) {
      const due = (await last()).scheduledRetryAt!, skipped = Math.max(0, due.getTime() - Date.now());
      minutes += skipped / MINUTE;
      await t.db.update(heartbeatRuns).set({ finishedAt: sql`${heartbeatRuns.finishedAt} - make_interval(secs => ${skipped / 1000})` }).where(isNotNull(heartbeatRuns.finishedAt));
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }).catch(() => undefined);
      await t.heartbeat.promoteDueScheduledRetries(new Date(due.getTime() + 1_000));
      await settled();
    }
    return minutes;
  }
  /** From the first refusal to the newest start, in minutes: the skipped time and the real one together. */
  const sinceFirstRefusal = async () => ((await last()).startedAt!.getTime() - (await taskRuns()).find(run => run.error?.startsWith("retry_"))!.finishedAt!.getTime()) / MINUTE;
  const seen = async () => JSON.stringify((await taskRuns()).map(run => [run.status, run.errorCode, run.scheduledRetryReason, run.error?.slice(0, 160)]), null, 1);

  boxIt.each([[false, "Retry", "its server is gone"], [true, "Retry", "its server is gone"], [false, "a message", "its server is gone"], [true, "a message", "its server is gone"],
    [false, "Retry", "its connection was lost"], [true, "a message", "its connection was lost"]] as const)(
  "waits until that computer has stopped, then goes on in another one and never wakes the old one (chat: %s, %s, %s)", async (chat, how, why) => {
    const old = await turnWithoutItsServer({ chat, connectionLost: why === "its connection was lost" }), provider = realStops(old, true);
    const waiting = how === "Retry" ? await press() : await write(MORE);
    expect(waiting, await seen()).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "previous_turn_wait" });
    expect((await page()).interruption).toMatchObject({ state: "working", canRetry: false, retryWait: { message: PREVIOUS_TURN_WORDS.waitingForStop } });
    const minutes = await goesOn();
    const answer = await last();
    expect(answer.status, await seen()).toBe("succeeded");
    expect(minutes).toBeLessThan(3);
    expect(await t.turns(), "one new turn, never two").toHaveLength(3);
    // The computer had stopped before the new turn began, and the old turn has written nothing since.
    expect(provider.atStop()).toMatchObject({ turns: 2 });
    expect(await lines(old.box, "old-turn.txt")).toBe(provider.atStop()!.lines);
    expect(answer.nativeSessionId).not.toBe(old.first.nativeSessionId);
    expect(await t.heard(MORE)).toBe(how === "Retry" ? 0 : 1);
    // The new turn hears that somebody had worked, and the person that the last turn couldn't be saved.
    const text = (await t.turns()).at(-1)!.text ?? "";
    expect(text).toContain("Before you run the same thing again, check what the turn left behind.");
    expect(text).toContain("were not brought over");
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.authorType === "system").map(comment => comment.body))
      .toEqual([expect.stringContaining("Your last turn couldn't be saved")]);
    await write(LATER);
    if ((await last()).status === "scheduled_retry") await goesOn();
    expect((await last()).nativeSessionId, "the next turn goes on in the new conversation").toBe(answer.nativeSessionId);
    expect(await t.heard(LATER)).toBe(1);
    expect(provider.woken(), "the old turn would go on at once").toBe(false);
  }, 300_000);

  boxIt.each([[false, "Retry"], [true, "a message"]] as const)(
  "goes on a minute after that turn's own hour when nobody confirms the stop (chat: %s, %s)", async (chat, how) => {
    const old = await turnWithoutItsServer({ chat }), provider = realStops(old, false), said = vi.spyOn(logger, "info");
    await (how === "Retry" ? press() : write(MORE));
    await goesOn();
    // The provider's own error can carry a key. The log names the kind of failure only.
    const unconfirmed = said.mock.calls.filter(call => call[1] === "an ordered sandbox stop is not confirmed yet").map(call => call[0]);
    const askedAgain = said.mock.calls.filter(call => call[1] === "predecessor sandbox stop is still unconfirmed; acquiring as before").map(call => call[0]);
    said.mockRestore();
    expect(unconfirmed.length).toBeGreaterThan(0);
    for (const entry of unconfirmed) expect(entry).toEqual({ errorKind: "ordered_stop_unconfirmed", providerStopFailure: null, leaseId: expect.any(String) });
    // The start that goes on asks for the same stop once more while it takes its own sandbox.
    for (const entry of askedAgain) expect(entry).toMatchObject({ errorKind: "predecessor_stop_unconfirmed", providerStopFailure: null });
    for (const entry of askedAgain) expect(entry).not.toHaveProperty("err");
    expect((await last()).status, await seen()).toBe("succeeded");
    // Its Runner ends by itself when its connection hasn't been renewed for an hour, and that was before this start could be refused.
    // From the first refusal to the new start, the skipped time and the real one together.
    const refused = (await t.runs()).find(run => run.errorCode === "retry_previous_turn_at_work")!;
    const minutes = ((await last()).startedAt!.getTime() - refused.finishedAt!.getTime()) / MINUTE;
    console.log(`The new start came ${minutes.toFixed(2)} minutes after the first refusal`);
    expect(minutes).toBeGreaterThan(61);
    expect(minutes).toBeLessThan(62);
    expect(await t.turns()).toHaveLength(3);
    expect(provider.woken()).toBe(false);
    const fresh = [...t.boxes.entries()].findLast(([id]) => id !== old.id)![1] as unknown as Box;
    expect(await lines(fresh, "old-turn.txt"), "nothing of the old turn comes into the new folder").toBe(0);
  }, 420_000);

  // The rescue of its files is the server's work, and here that work never comes: "not written down yet" is no permission to take the folder.
  boxIt.each([["just now", 0], ["two hours ago", 120]] as const)("waits for the rescue of that turn's files also when nobody has written it down, and no longer than an hour (it ended %s)", async (_when, ago) => {
    const old = await turnWithoutItsServer({});
    await t.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_session_interrupted" }).where(eq(nativeRunFinalizations.runId, old.second.id));
    const earlier = (column: unknown) => sql`${column} - make_interval(mins => ${ago})`;
    await t.db.update(heartbeatRuns).set({ createdAt: earlier(heartbeatRuns.createdAt), startedAt: earlier(heartbeatRuns.startedAt), lastOutputAt: earlier(heartbeatRuns.lastOutputAt), finishedAt: earlier(heartbeatRuns.finishedAt) })
      .where(eq(heartbeatRuns.issueId, t.issueId));
    realStops(old, true);
    await press();
    const waited = (await goesOn(3)) + (await goesOn(50));
    expect(waited).toBeGreaterThan(3);
    expect((await last()).status, `still waiting: ${await seen()}`).toBe("scheduled_retry");
    expect(await t.turns(), "nothing has begun").toHaveLength(2);
    await goesOn();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect(await t.turns()).toHaveLength(3);
  }, 420_000);

  // Saved files are no proof: an old turn can work on after its last save, and two at once can send something twice.
  boxIt.each([["the stop is confirmed", true], ["nobody confirms the stop", false]] as const)("waits for the stop also when that turn's files are saved, and about an hour at most (%s)", async (_what, confirms) => {
    const old = await turnWithoutItsServer({ saved: true }), provider = realStops(old, confirms);
    await press();
    expect((await page()).interruption).toMatchObject({ retryWait: { message: PREVIOUS_TURN_WORDS.waitingForStop } });
    await goesOn();
    expect((await last()).status, await seen()).toBe("succeeded");
    const minutes = await sinceFirstRefusal();
    if (confirms) {
      expect(minutes).toBeLessThan(3);
      expect(await lines(old.box, "old-turn.txt"), "nothing ran beside it").toBe(provider.atStop()!.lines);
    } else {
      expect(minutes).toBeGreaterThan(61);
      expect(minutes).toBeLessThan(62);
    }
    expect(provider.woken()).toBe(false);
    // What was saved before is there. What that turn wrote last can be on its old computer only, so nobody tells the agent that the files are the same.
    const text = (await t.turns()).at(-1)!.text ?? "";
    expect(text).toContain("Why this conversation is new");
    expect(text).toContain("The task is the same;");
    expect(text).not.toContain("its files are the same");
    expect(text).toContain("may be missing from the saved files");
  }, 420_000);

  boxIt("waits as well after /new in a chat, which has no turn of its own", async () => {
    const old = await turnWithoutItsServer({ chat: true, connectionLost: true }), provider = realStops(old, true);
    await write("/new");
    await write(MORE);
    expect((await last()).status, await seen()).toBe("scheduled_retry");
    expect(await t.turns(), "nobody works beside the old turn").toHaveLength(2);
    await goesOn();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect(provider.atStop()).toMatchObject({ turns: 2 });
    expect(await lines(old.box, "old-turn.txt")).toBe(provider.atStop()!.lines);
    expect(await t.heard(MORE)).toBe(1);
  }, 300_000);

  // To save files the server wakes a stopped computer. If it can't be stopped again, its entry gets the earlier confirmation back, with a note.
  boxIt("doesn't believe an old confirmation once that computer was opened again", async () => {
    const old = await turnWithoutItsServer({ connectionLost: true }), now = new Date();
    const entry = (note: object) => t.db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: now,
      metadata: { ...old.lease.metadata, remoteExecutionTermination: remoteTerminationReceipt(old.lease, { providerLeaseId: old.id, state: "stopped" }), ...note } }).where(eq(environmentLeases.id, old.lease.id));
    await entry({ sandboxOpenInDoubt: { since: now.toISOString(), stops: 0 } });
    await press();
    expect((await last()).status, await seen()).toBe("scheduled_retry");
    expect(await goesOn(3)).toBeGreaterThan(2);
    expect((await last()).status, await seen()).toBe("scheduled_retry");
    expect(await t.turns(), "nobody works beside the old turn").toHaveLength(2);
    // The provider has confirmed the stop at last.
    await entry({});
    await goesOn();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect(await t.turns()).toHaveLength(3);
  }, 300_000);

  boxIt("goes on at once when the provider says that the computer is gone", async () => {
    const old = await turnWithoutItsServer({ connectionLost: true });
    const box = t.boxes.get(old.id)!;
    t.boxes.delete(old.id);
    await box.stop();
    await press();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect((await t.runs()).filter(run => run.error?.startsWith("retry_")), await seen()).toEqual([]);
  }, 240_000);

  boxIt("waits as well when the task was given to another agent in the meantime", async () => {
    const old = await turnWithoutItsServer({}), provider = realStops(old, true);
    const [{ id: _id, ...worker }] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)) as [typeof agents.$inferSelect];
    const [other] = await t.db.insert(agents).values({ ...worker, name: "Second worker" }).returning();
    const answer = await request(app()).patch(`/api/issues/${t.issueId}`).send({ assigneeAgentId: other!.id, status: "todo", comment: MORE });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
    await new Promise(resolve => setTimeout(resolve, 500));
    expect(await settled(), await seen()).toMatchObject({ agentId: other!.id, status: "scheduled_retry", scheduledRetryReason: "previous_turn_wait" });
    expect(await t.turns(), "nobody works beside the first agent's turn").toHaveLength(2);
    const minutes = await goesOn();
    expect(await last(), await seen()).toMatchObject({ agentId: other!.id, status: "succeeded" });
    expect(minutes).toBeLessThan(3);
    expect(await t.turns()).toHaveLength(3);
    expect(provider.atStop()).toMatchObject({ turns: 2 });
    expect(await lines(old.box, "old-turn.txt")).toBe(provider.atStop()!.lines);
    expect(await t.heard(MORE)).toBe(1);
    expect(provider.woken()).toBe(false);
  }, 300_000);

  boxIt("sends no order to stop to a computer where a later start is at work", async () => {
    const old = await turnWithoutItsServer({ saved: true }), provider = realStops(old, true);
    // Another task's start has taken that computer over and works there.
    const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Another task on this computer", status: "in_progress", priority: "medium", createdByUserId: t.owner }).returning();
    const [busy] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Neighbour", role: "engineer", status: "paused", adapterType: "process" }).returning();
    const [later] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: busy!.id, issueId: other!.id, status: "running", startedAt: new Date(), lastOutputAt: new Date(),
      invocationSource: "assignment", controllerLeaseExpiresAt: new Date(Date.now() + 30 * MINUTE), contextSnapshot: { issueId: other!.id } }).returning();
    const { id: _lease, ...row } = old.lease;
    const [theirs] = await t.db.insert(environmentLeases).values({ ...row, issueId: other!.id, heartbeatRunId: later!.id, status: "active", acquiredAt: new Date(), createdAt: new Date() }).returning();
    await (t.pluginWorkerManager as unknown as { call(...args: unknown[]): Promise<unknown> }).call("p", "environmentExecute", { lease: { providerLeaseId: old.id }, command: "sh", args: ["-c",
      "(setsid sh -c 'while :; do echo theirs >> /box/later-start.txt; sleep 1; done' >/dev/null 2>&1 &)"] });
    await expect.poll(() => lines(old.box, "later-start.txt"), { timeout: 20_000 }).toBeGreaterThan(1);
    await press();
    await goesOn();
    const minutes = await sinceFirstRefusal();
    expect((await last()).status, await seen()).toBe("succeeded");
    // Nobody may stop it, so nobody can prove that the old turn is over: this start waits the whole time.
    expect(minutes).toBeGreaterThan(61);
    expect(minutes).toBeLessThan(62);
    expect(provider.atStop(), "no stop reached it").toBeUndefined();
    const written = await lines(old.box, "later-start.txt");
    await expect.poll(() => lines(old.box, "later-start.txt"), { timeout: 20_000 }).toBeGreaterThan(written);
    const [now] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, theirs!.id));
    expect(now).toMatchObject({ status: "active", heartbeatRunId: later!.id, metadata: theirs!.metadata });
    expect([...t.boxes.keys()].at(-1), "this task goes on in a computer of its own").not.toBe(old.id);
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, later!.id));
  }, 420_000);

  boxIt.each([[false, "Retry", "a message"], [true, "Retry", "a message"], [true, "a message", "Retry"]] as const)(
  "answers both once when the other comes while it waits (chat: %s, %s, then %s)", async (chat, how, then) => {
    const old = await turnWithoutItsServer({ chat });
    realStops(old, true);
    await (how === "Retry" ? press() : write(MORE));
    await (then === "Retry" ? press() : write(MORE));
    await goesOn();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect(await t.heard(MORE), await seen()).toBe(1);
    // The turn without a server had heard it as well.
    expect(await t.heard(FIRST), await seen()).toBe(2);
  }, 300_000);

  boxIt.each([[false, "came first"], [true, "came first"], [true, "joined a start that was planned already"]] as const)(
  "says how long to wait before a press when the task's computer did not come back (chat: %s, the message %s)", async (chat, message) => {
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const manager = t.pluginWorkerManager as unknown as { call(plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]): Promise<unknown> };
    const call = manager.call.bind(manager);
    manager.call = async (plugin, method, params, ...rest) => {
      if (method === "environmentExecute" && params.args?.[1] === "exec sh -s") throw new JsonRpcCallError({ code: -32000, message: "The computer took no files" });
      return call(plugin, method, params, ...rest);
    };
    const failed = await write(MORE);
    expect(failed, await seen()).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    // That refusal takes minutes of real time. Here the failed start gets its name.
    await t.db.update(heartbeatRuns).set({ errorCode: "reusable_sandbox_resume_failed",
      error: 'Reusable sandbox lease "box" could not be resumed (cause=timeout); the lease was preserved and no replacement was created.',
      ...(message === "came first" ? {} : { createdAt: sql`(select max(written.created_at) - interval '1 millisecond' from issue_comments written where written.issue_id = ${t.issueId}::uuid and written.author_type = 'user')` }) }).where(eq(heartbeatRuns.id, failed.id));
    expect((await page()).interruption, await seen()).toMatchObject({ state: "failed", canRetry: true, retryWait: { message: PREVIOUS_TURN_WORDS.pressAgain } });
  }, 120_000);
});
