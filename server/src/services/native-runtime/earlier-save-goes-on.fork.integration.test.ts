// Fork: the last save of a conversation is really gone or damaged. The task goes on by itself in the same conversation, from the last
// earlier save that opens, and the agent and the person read from which hour that is.
// Real queue, worker, PostgreSQL, executor, Runner and S3 client; the other server is a process of its own.
import { randomUUID } from "node:crypto";
import { createServer, request } from "node:http";
import type { AddressInfo } from "node:net";
import { readdir, readFile, rename } from "node:fs/promises";
import { join } from "node:path";
import { desc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { environmentLeases, heartbeatRuns, issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { requestTaskRetry } from "../task-retry.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { LOST_SAVE, SAVED_CONVERSATION_LOST_HANDOFF } from "./unread-saved-conversation.fork.js";

describeEmbeddedPostgres("a conversation whose last save is gone or damaged", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let fault: "gone" | "wrong byte" = "gone", store = "", asked = 0;
  /** `good`: with it, this server finds no other saved conversation. The other server asks the store itself, so its saves go on being made. */
  const bad = new Set<string>(), good = new Set<string>(), refused = new Set<string>(), deleted: string[] = [];
  // In front of the store: the reads of the bad saves find nothing, or other bytes. Everything else is passed on.
  const front = createServer((incoming, answer) => {
    const url = incoming.url!, lies = incoming.method === "GET" && ([...bad].some(key => url.includes(key)) || good.size > 0 && url.includes("native-harness-backups") && ![...good].some(key => url.includes(key)));
    if (incoming.method === "DELETE") deleted.push(url);
    if (incoming.method === "PUT" && good.size > 0) good.add(new URL(url, store).pathname); // What this server saves itself, it finds.
    if (lies) asked++;
    if (lies && fault === "gone") {
      answer.writeHead(404, { "Content-Type": "application/xml" }).end("<Error><Code>NoSuchKey</Code><Message>NoSuchKey</Message></Error>");
      return;
    }
    if (incoming.method === "GET" && [...refused].some(key => url.includes(key))) {
      answer.writeHead(403, { "Content-Type": "application/xml" }).end("<Error><Code>AccessDenied</Code><Message>AccessDenied</Message></Error>");
      return;
    }
    const passed = request(new URL(url, store), { method: incoming.method, headers: incoming.headers }, reply => {
      answer.writeHead(reply.statusCode!, reply.headers);
      let first = lies;
      reply.on("data", (bytes: Buffer) => { if (first) { first = false; bytes = Buffer.from(bytes); bytes[bytes.length >> 1]! ^= 1; } answer.write(bytes); }).on("end", () => answer.end());
    });
    passed.on("error", () => answer.destroy());
    incoming.pipe(passed);
  });
  beforeAll(async () => {
    LOST_SAVE.secondLookMs = 0; // The cases put the clock of the wait forward.
    store = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    await new Promise<void>(resolve => front.listen(0, "127.0.0.1", resolve));
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(front.address() as AddressInfo).port}`);
  });
  afterAll(async () => { front.closeAllConnections(); await new Promise(resolve => front.close(resolve)); });

  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, end: undefined | (() => Promise<void>);
  afterEach(async () => { await end?.(); end = undefined; });
  async function open() {
    bad.clear(); good.clear(); refused.clear(); deleted.length = 0; asked = 0;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // With shared work the task's helper is such a server already.
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") end = () => t.close();
    else {
      const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
      const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
      end = async () => { await signals.stop(); await coordinator.stop(); await t.close(); };
      await signals.ready();
    }
    // No case finds the wait of an earlier one, or counts its lost saves: three within ten minutes would point to the storage.
    await t.db.update(nativeRunFinalizations).set({ updatedAt: new Date(Date.now() - 60 * 60_000) }).where(sql`${nativeRunFinalizations.failureDetail} ? 'savedConversationUnread'`);
    for (const run of await t.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "scheduled_retry")))
      await t.heartbeat.cancelRun(run.id, "The case is over", { expectedStatus: "scheduled_retry" });
  }
  const saves = () => t.db.select().from(nativeHarnessBackups).where(sql`${nativeHarnessBackups.issueId} = ${t.issueId} and ${nativeHarnessBackups.status} <> 'pending'`)
    .orderBy(desc(nativeHarnessBackups.createdAt));
  const keyOf = (save: Awaited<ReturnType<typeof saves>>[number]) => String(save.reference.objectKey);
  /** One turn on the other server, saved in the store. */
  async function turn(words: string, other: Awaited<ReturnType<typeof t.otherServer>>) {
    await t.say(words, {}, other.wakeup);
    const run = (await t.drain()).at(-1)!;
    expect(run.status, run.error ?? words).toBe("succeeded");
    await expect.poll(async () => (await saves()).find(save => save.status === "current")?.runId, { timeout: 15_000 }).toBe(run.id);
    return run;
  }
  async function neighbour() {
    await open();
    await turn("Check another year.", await t.otherServer());
    await end!();
  }
  async function loseBox() {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await expect.poll(async () => (await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).length, { timeout: 15_000 }).toBe(1);
    for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
  }
  const statesInBox = async () => {
    const files = [...t.boxes.values()][0]!.outside("/box");
    return (await readdir(files, { recursive: true })).filter(name => name.endsWith("/runner-state.json")).map(name => join(files, name));
  };
  /** Two turns, then the sandbox goes, and the saves of these runs are bad. */
  async function twoTurns(which: (first: string, second: string) => string[], boxStays = false) {
    await neighbour(); // Another conversation in the store, so that the store can be believed.
    await open();
    const front = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    if (boxStays) vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store);
    const other = await t.otherServer();
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", front);
    const first = await turn("Check March.", other), known = await t.db.select().from(nativeHarnessBackups), second = await turn("Now check February.", other);
    if (boxStays) for (const save of known) good.add(keyOf(save));
    else await loseBox();
    const runs = which(first.id, second.id), before = await saves();
    expect(before.map(save => save.runId)).toEqual(expect.arrayContaining([first.id, second.id]));
    for (const save of before) if (runs.includes(save.runId)) bad.add(keyOf(save));
    return { first, second, before, other };
  }
  async function round() {
    const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.recoverNativeRunsAfterRestart(new Date());
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    await t.drain();
  }
  const answered = async (words: string) => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(words) > 0;
  async function until(done: () => Promise<boolean>) { for (const stop = Date.now() + 120_000; Date.now() < stop && !await done();) await round(); }
  const story = async () => {
    const runs = (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    return `opens=${JSON.stringify(await t.opens())} knew=${JSON.stringify((await t.turns()).map(turn => turn.before))}\n${runs}`;
  };
  const notices = async () => (await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId} and ${issueComments.authorType} = 'system'`)).map(comment => comment.body);
  const WORDS = "Check April too.";

  boxIt.each(["gone", "wrong byte"] as const)("goes on by itself from the save before it: %s", async how => {
    fault = how;
    const { first, second, before } = await twoTurns((_first, second) => [second]);
    await t.say(WORDS);
    await t.drain();
    await until(() => answered(WORDS));
    const runs = await story(), opens = await t.opens(), turns = await t.turns(), last = (await t.runs()).at(-1)!;
    // The same conversation, which knows its first turn and not its second.
    expect(last, runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(new Set(opens.map(open => open.thread)).size, runs).toBe(1);
    expect(turns.map(turn => turn.before), runs).toEqual([0, 1, 1]);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    // Both read the hour of that save. What was said in the second turn stands before the agent as history.
    const from = before.find(save => save.runId === first.id)!.createdAt.toISOString();
    expect(turns.at(-1)!.text).toContain(`You go on from the saved copy of this conversation from ${from}`);
    const hours = (await t.runs()).find(run => run.id === second.id)!, missing = `(from ${hours.startedAt!.toISOString()} to ${hours.finishedAt!.toISOString()})`;
    expect(turns.at(-1)!.text).toContain(`Your last turn ${missing} is missing from this conversation, and you don't remember it. The files and comments of that turn are there: read them first`);
    expect(turns.at(-1)!.text).toContain("Now check February.");
    expect((await notices()).filter(body => body.includes(`goes on with its memory from ${from}. The last turn ${missing} is missing from it; the files and comments are there`)), "one line for the person").toHaveLength(1);
    // Nothing is deleted. The new save is the end of the line.
    await expect.poll(async () => (await saves()).find(save => save.status === "current")?.runId, { timeout: 15_000 }).toBe(last.id);
    expect((await saves()).map(save => save.id)).toEqual(expect.arrayContaining(before.map(save => save.id)));
    expect(deleted.filter(url => before.some(save => url.includes(keyOf(save))))).toEqual([]);
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing is left to do").toEqual([]);
    // The next message goes on from there, and is told nothing again.
    await t.say("And May?");
    await t.drain();
    await until(() => answered("And May?"));
    const next = (await t.turns()).at(-1)!;
    expect(next.before, await story()).toBe(2);
    expect(next.text).not.toContain("You go on from the saved copy");
    expect(second.nativeSessionId).toBe(first.nativeSessionId);
  }, 280_000);

  boxIt("goes on in the sandbox of the lost copy while that still stands: it holds the last turn too", async () => {
    fault = "gone";
    const { first } = await twoTurns((_first, second) => [second], true);
    await t.say(WORDS);
    await t.drain();
    await until(() => answered(WORDS));
    const runs = await story(), turns = await t.turns();
    expect(asked, "this server has no copy of its own, and the store has lost the last one").toBeGreaterThan(0);
    expect((await t.runs()).at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(new Set((await t.opens()).map(open => open.thread)).size, runs).toBe(1);
    expect(turns.map(turn => turn.before), runs).toEqual([0, 1, 2]);
    expect(turns.at(-1)!.text).not.toContain("saved copy of this conversation");
    expect(await t.heard(WORDS), runs).toBe(1);
    expect((await notices()).filter(body => body.includes("goes on with its memory from")), runs).toEqual([]);
  }, 280_000);

  boxIt("takes the earlier copy when the sandbox of the lost one stands but its state does not open", async () => {
    fault = "gone";
    const { first, other } = await twoTurns((_first, second) => [second], true), died = new Promise(resolve => other.child.once("exit", resolve));
    // The other server and the Runner in the sandbox die, and the file that names the state is gone from the sandbox, too.
    other.child.kill("SIGKILL");
    await died;
    [...t.boxes.values()][0]!.halt();
    const states = await statesInBox();
    expect(states).toHaveLength(1);
    await rename(states[0]!, `${states[0]!}.away`);
    await t.say(WORDS);
    await t.drain();
    await until(() => answered(WORDS));
    const runs = await story();
    expect((await t.runs()).at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), runs).toEqual([0, 1, 1]);
    expect(await t.heard(WORDS), runs).toBe(1);
  }, 280_000);

  boxIt("takes the earlier copy when the start itself finds the sandbox of the lost one gone", async () => {
    fault = "gone";
    const { first, other } = await twoTurns((_first, second) => [second], true), died = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await died;
    const [lost] = t.boxes.keys();
    for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
    await t.say(WORDS);
    await t.drain();
    await until(() => answered(WORDS));
    const runs = await story();
    expect((await t.runs()).at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), runs).toEqual([0, 1, 1]);
    expect(await t.heard(WORDS), runs).toBe(1);
    // The lease of the new sandbox carries the stamp of the lost one on. It is not the lost one: nobody waits for it, and it is not put aside.
    expect(runs).not.toContain("Its sandbox still holds the conversation");
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId));
    expect(leases.filter(lease => lease.providerLeaseId !== lost && lease.metadata?.reusableSandboxKeptAfterReplacement), runs).toEqual([]);
    const boxOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]?.providerLeaseId, went = await boxOf((await t.runs()).at(-1)!.id);
    await t.say("And May?");
    await t.drain();
    await until(() => answered("And May?"));
    expect((await t.turns()).at(-1)!.before, await story()).toBe(2);
    expect(went && await boxOf((await t.runs()).at(-1)!.id), "the same new sandbox for both").toBe(went);
  }, 280_000);

  boxIt("leaves the kept sandbox of the lost copy alone: waits while a cleanup is at work on it, then takes the earlier copy and never destroys it", async () => {
    fault = "gone";
    const { first, other } = await twoTurns((_first, second) => [second], true), died = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await died;
    const [kept, box] = [...t.boxes][0]!;
    box.halt();
    // As the cleanup leaves it when the save doesn't open: first at work, then the sandbox is kept for its save.
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, kept)).orderBy(desc(environmentLeases.createdAt)))[0]!;
    const cleanup = async (state: object) => t.db.update(environmentLeases).set({ status: "pending_cleanup", failureReason: "saved_conversation_not_opened", cleanupStatus: "failed",
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(state)}::jsonb` }).where(eq(environmentLeases.id, (await lease()).id));
    await cleanup({ pendingCleanupInFlight: true, pendingCleanupAttemptId: randomUUID(), pendingCleanupLeaseExpiresAtMs: Date.now() + 60 * 60_000 });
    const waits = async () => (await t.runs()).filter(run => run.error?.includes("Its sandbox still holds the conversation")).length;
    await t.say(WORDS);
    await t.drain();
    await until(async () => await waits() >= 2);
    expect(await waits(), await story()).toBeGreaterThanOrEqual(2);
    expect(await t.opens(), await story()).toHaveLength(1);
    await cleanup({ pendingCleanupInFlight: false });
    await until(() => answered(WORDS));
    const runs = await story(), stamp = (await lease()).metadata?.nativeHarnessBackup;
    expect((await t.runs()).at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), runs).toEqual([0, 1, 1]);
    expect(await t.heard(WORDS), runs).toBe(1);
    // The new save is the current one now, and nothing asks for the lost one any more. The sandbox stays, with its record.
    await expect.poll(async () => (await saves()).find(save => save.status === "current")?.runId, { timeout: 15_000 }).toBe((await t.runs()).at(-1)!.id);
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let sweep = 0; sweep < 3; sweep++) {
      await t.heartbeat.sweepPendingCleanupLeases();
      await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    }
    expect(t.boxes.has(kept), "the sandbox with the only copy of the missing turn").toBe(true);
    expect((await lease()).metadata).toMatchObject({ reusableSandboxKeptAfterReplacement: { onlyCopy: true }, nativeHarnessBackup: stamp });
  }, 280_000);

  boxIt("asks a person after the last try while the sandbox stands, and a Retry goes on from the earlier copy, not into another day", async () => {
    fault = "gone";
    const { first, second, before, other } = await twoTurns((_first, second) => [second], true), died = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await died;
    const [kept, box] = [...t.boxes][0]!;
    box.halt();
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, kept)).orderBy(desc(environmentLeases.createdAt)))[0]!;
    // A cleanup that never ends: the sandbox stands, and no start gets it.
    await t.db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed", metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupInFlight: true,
      pendingCleanupAttemptId: randomUUID(), pendingCleanupLeaseExpiresAtMs: Date.now() + 60 * 60_000 })}::jsonb` }).where(eq(environmentLeases.id, (await lease()).id));
    const waits = async () => (await t.runs()).filter(run => run.error?.includes("Its sandbox still holds the conversation")).length;
    await t.say(WORDS);
    await t.drain();
    await until(async () => await waits() >= 1);
    // The clock is put forward to the last of its tries.
    await t.db.update(heartbeatRuns).set({ scheduledRetryAttempt: 36 }).where(eq(heartbeatRuns.id, (await t.runs()).at(-1)!.id));
    expect((await t.runs()).at(-1)).toMatchObject({ status: "scheduled_retry", scheduledRetryAttempt: 36 });
    await until(async () => (await t.holds()).length > 0);
    const from = before.find(save => save.runId === first.id)!.createdAt.toISOString(), turn = (await t.runs()).find(run => run.id === second.id)!, waited = await waits();
    expect((await t.holds()).at(-1)?.nextAction, await story()).toContain(`the agent goes on from the saved copy of ${from}, and what came after it (from ${turn.startedAt!.toISOString()} to ${turn.finishedAt!.toISOString()}) is missing. The sandbox is kept.`);
    expect(await t.opens(), await story()).toHaveLength(1);
    const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
      observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    expect(receipt).toMatchObject({ accepted: true });
    await t.heartbeat.retryScheduledRetryNow({ issueId: t.issueId, actor: { actorType: "user", actorId: t.owner } }); // As the board's route does.
    await t.drain();
    await until(() => answered(WORDS));
    const runs = await story();
    expect(await waits(), runs).toBe(waited);
    expect((await t.runs()).at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), runs).toEqual([0, 1, 1]);
    expect(await t.heard(WORDS), runs).toBe(1);
    expect(t.boxes.has(kept), "the sandbox with the only copy of the missing turn").toBe(true);
    expect((await lease()).metadata).toMatchObject({ reusableSandboxKeptAfterReplacement: { onlyCopy: true }, nativeHarnessBackup: { manifestSha256: before[0]!.manifestSha256 } });
  }, 280_000);

  boxIt("keeps the sandbox with the only copy when no earlier copy opens, and a Retry after the last try begins a new conversation", async () => {
    fault = "gone";
    const { other } = await twoTurns((first, second) => [first, second], true), died = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await died;
    const [kept, box] = [...t.boxes][0]!;
    box.halt();
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, kept)).orderBy(desc(environmentLeases.createdAt)))[0]!;
    const cleanup = async (state: object) => t.db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed",
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(state)}::jsonb` }).where(eq(environmentLeases.id, (await lease()).id));
    await cleanup({ pendingCleanupInFlight: true, pendingCleanupAttemptId: randomUUID(), pendingCleanupLeaseExpiresAtMs: Date.now() + 60 * 60_000 });
    const waits = async () => (await t.runs()).filter(run => run.error?.includes("Its sandbox still holds the conversation")).length;
    await t.say(WORDS);
    await t.drain();
    await until(async () => await waits() >= 1);
    await t.db.update(heartbeatRuns).set({ scheduledRetryAttempt: 36 }).where(eq(heartbeatRuns.id, (await t.runs()).at(-1)!.id));
    await until(async () => (await t.holds()).length > 0);
    const card = "the agent goes on from an earlier saved copy, or in a new conversation when none opens. The sandbox is kept.";
    expect((await t.holds()).at(-1)?.nextAction, await story()).toContain(card);
    expect((await t.runs()).at(-1)!.error, "the last run says the same, and nothing against the storage").toContain(card);
    expect(await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
      observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() })).toMatchObject({ accepted: true });
    await t.heartbeat.retryScheduledRetryNow({ issueId: t.issueId, actor: { actorType: "user", actorId: t.owner } });
    await t.drain();
    await until(() => answered(WORDS));
    expect((await t.opens()).filter(open => open.event === "start"), await story()).toHaveLength(2);
    expect((await t.turns()).at(-1)!.text).toContain(SAVED_CONVERSATION_LOST_HANDOFF);
    // Now the cleanup that was at work on it goes on.
    await cleanup({ pendingCleanupInFlight: false });
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let sweep = 0; sweep < 3; sweep++) {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    }
    expect(t.boxes.has(kept), "the sandbox with the only copy of the conversation").toBe(true);
    expect((await lease()).metadata).toMatchObject({ reusableSandboxKeptAfterReplacement: { onlyCopy: true } });
  }, 280_000);

  boxIt("waits when the earlier save can't be read just now, and then goes on from it", async () => {
    fault = "gone";
    const { first, before } = await twoTurns((_first, second) => [second]), waits = async () => (await t.runs()).filter(run => run.error?.includes("refuses to give out")).length;
    refused.add(keyOf(before.find(save => save.runId === first.id)!));
    await t.say(WORDS);
    await t.drain();
    await until(async () => await waits() >= 2);
    expect(await waits(), await story()).toBeGreaterThanOrEqual(2);
    expect(await t.opens(), await story()).toHaveLength(1);
    refused.clear();
    await until(() => answered(WORDS));
    expect((await t.runs()).at(-1), await story()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), await story()).toEqual([0, 1, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 280_000);

  boxIt("begins a new conversation when no earlier save opens either", async () => {
    fault = "wrong byte";
    await twoTurns((first, second) => [first, second]);
    await t.say(WORDS);
    await t.drain();
    await until(() => answered(WORDS));
    expect((await t.opens()).filter(open => open.event === "start"), await story()).toHaveLength(2);
    expect((await t.turns()).at(-1)!.text).toContain(SAVED_CONVERSATION_LOST_HANDOFF);
  }, 280_000);

  boxIt("does not take a save that belongs to another AI account", async () => {
    fault = "gone";
    const { first } = await twoTurns((_first, second) => [second]);
    await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"aiConnection":{"sessionIdentity":"another account"}}'::jsonb` }).where(eq(heartbeatRuns.id, first.id));
    await t.say(WORDS);
    await t.drain();
    await until(() => answered(WORDS));
    expect((await t.opens()).filter(open => open.event === "start"), await story()).toHaveLength(2);
    expect((await t.turns()).at(-1)!.before).toBe(0);
  }, 280_000);

  boxIt("goes on once when two servers take it up at the same moment", async () => {
    fault = "gone";
    const { first, other } = await twoTurns((_first, second) => [second]);
    await t.say(WORDS);
    await t.drain();
    const decided = async () => (await t.db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId)))
      .some(row => row.detail?.savedConversationUnread === "earlier");
    for (let n = 0; n < 5 && !await decided(); n++) await round();
    // This server's next try falls due while the other one takes the person's next message.
    await Promise.all([t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000)).then(() => t.drain()), t.say("Are you there?", {}, other.wakeup)]);
    await until(async () => await answered(WORDS) && await answered("Are you there?"));
    const runs = await story();
    expect(new Set((await t.opens()).map(open => open.thread)).size, runs).toBe(1);
    expect((await t.runs()).at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.heard(WORDS), runs).toBe(1);
    expect(await t.heard("Are you there?"), runs).toBe(1);
    expect((await notices()).filter(body => body.includes("goes on with its memory from"))).toHaveLength(1);
  }, 280_000);
});
