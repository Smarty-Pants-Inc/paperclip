// Fork: a server can't READ the saved conversation just now: at the next message in a new sandbox, or after another server died
// while a start was under way. That says nothing against the conversation, so no new one may take its place. Only a save that is gone or
// damaged at a second look, while the storage gives out another one, ends it.
// Real queue, worker, PostgreSQL, executor, Runner and S3 client; the dying server is a process of its own.
import { randomUUID } from "node:crypto";
import { readdir, rm, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import supertest from "supertest";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { environmentLeases, environments, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { compressedSave } from "../../__tests__/helpers/compressed-save.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { getStorageService } from "../../storage/index.js";
import { createStorageService } from "../../storage/service.js";
import { STORAGE_OUTAGE_WAIT } from "../../storage/storage-unavailable.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { LOST_SAVE, SAVED_CONVERSATION_LOST_HANDOFF, SAVED_CONVERSATION_LOST_REASON } from "./unread-saved-conversation.fork.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a start whose saved conversation can't be read", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 5);
  type Fault = "refused" | "no answer" | "wrong byte" | "gone";
  const ANSWERS = { refused: [403, "AccessDenied"], "no answer": [503, "ServiceUnavailable"], gone: [404, "NoSuchKey"] } as const;
  let fault: Fault | null = null, only: string | null = null, asked = 0;
  const deleted: string[] = [];
  // In front of the store: it answers the reads of saved conversations (or of only this one) in this way, and passes everything else on.
  const front = createServer((incoming, answer) => {
    const url = incoming.url!, now = incoming.method === "GET" && url.includes("/native-harness-backups/") && (!only || url.includes(only)) ? fault : null;
    if (incoming.method === "DELETE") deleted.push(url);
    if (now) asked++;
    if (now && now !== "wrong byte") {
      const [status, code] = ANSWERS[now];
      answer.writeHead(status, { "Content-Type": "application/xml" }).end(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${code}</Message></Error>`);
      return;
    }
    const passed = request(new URL(url, store), { method: incoming.method, headers: incoming.headers }, reply => {
      answer.writeHead(reply.statusCode!, reply.headers);
      let first = now !== null;
      reply.on("data", (bytes: Buffer) => { if (first) { first = false; bytes = Buffer.from(bytes); bytes[bytes.length >> 1]! ^= 1; } answer.write(bytes); }).on("end", () => answer.end());
    });
    passed.on("error", () => answer.destroy());
    incoming.pipe(passed);
  });
  let store = "";
  const wait = STORAGE_OUTAGE_WAIT as { budgetMs: number }, budgetMs = wait.budgetMs, { atOnce } = LOST_SAVE, usualWait = { ...onlyCopyWait };
  beforeAll(async () => {
    wait.budgetMs = 3_000;
    LOST_SAVE.secondLookMs = 0; // The cases put the clock of the wait forward instead, and look at its length.
    store = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    await new Promise<void>(resolve => front.listen(0, "127.0.0.1", resolve));
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(front.address() as AddressInfo).port}`);
  });
  afterAll(async () => { wait.budgetMs = budgetMs; front.closeAllConnections(); await new Promise(resolve => front.close(resolve)); });

  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, end: undefined | (() => Promise<void>);
  afterEach(async () => { LOST_SAVE.atOnce = atOnce; Object.assign(onlyCopyWait, usualWait); await end?.(); end = undefined; });
  async function open() {
    fault = null; only = null; asked = 0; deleted.length = 0;
    t = await refusingSandboxTask(fixture);
    // As a real provider does: a sandbox comes back with the folder it had.
    t.provider.reopenRecordedFolder = true;
    // With shared work the task's helper is such a server already.
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") end = () => t.close();
    else {
      const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
      const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
      end = async () => { await signals.stop(); await coordinator.stop(); await t.close(); };
      await signals.ready();
    }
    // No case finds the wait of an earlier one, or counts its lost saves.
    await t.db.update(nativeRunFinalizations).set({ updatedAt: new Date(Date.now() - 60 * 60_000) }).where(sql`${nativeRunFinalizations.failureDetail} ? 'savedConversationUnread'`);
    for (const run of await t.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "scheduled_retry")))
      await t.heartbeat.cancelRun(run.id, "The case is over", { expectedStatus: "scheduled_retry" });
  }
  const save = async () => (await t.db.select().from(nativeHarnessBackups)
    .where(sql`${nativeHarnessBackups.issueId} = ${t.issueId} and ${nativeHarnessBackups.status} = 'current'`))[0];
  async function firstTurn(here = false) {
    await t.say("Check March.", {}, here ? undefined : (await t.otherServer()).wakeup);
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(save, { timeout: 15_000 }).toBeTruthy();
    return first;
  }
  /** Another task with a saved conversation of its own. */
  async function neighbour() {
    await open();
    const { id } = await firstTurn();
    await end!();
    return id;
  }
  /** The sandbox goes: only the save holds the conversation now. */
  async function loseBox() {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    // Once the first turn has let go of it. Until then nothing is destroyed.
    await expect.poll(async () => (await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).length, { timeout: 15_000 }).toBe(1);
    for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
  }
  /** The sandbox of a session that can't be closed is held for five minutes, and the next try waits for that. Here they are over. */
  async function endHold() {
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(jsonb_set(${environmentLeases.metadata}, '{warmCloseOwed,since}',
      to_jsonb(now() - interval '1 hour')), '{releaseDeferral,retryAt}', to_jsonb(now() - interval '1 second'))` })
      .where(sql`${environmentLeases.issueId} = ${t.issueId} and ${environmentLeases.metadata} ? 'warmCloseOwed'`);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
  }
  async function round() {
    const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.recoverNativeRunsAfterRestart(new Date());
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await endHold();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    await t.drain();
  }
  /** The server of the first turn lets go of its lost sandbox in its own time, and the next start waits for that. */
  async function rounds(done: () => Promise<boolean>) {
    for (const until = Date.now() + 120_000; Date.now() < until && !await done();) await round();
  }
  /** What a person does on the task's page. */
  async function board(action: "retry" | "comments", body: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const answer = await supertest(app).post(`/api/issues/${t.issueId}/${action}`).send(body);
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
  }
  const story = async (title: string) => {
    const runs = (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`${title} asked=${asked} heard=${await t.heard(WORDS)} opens=${JSON.stringify(await t.opens())} knew=${JSON.stringify((await t.turns()).map(turn => turn.before))}\n${runs}\n`
      + `HOLDS ${JSON.stringify((await t.holds()).map(hold => [hold.status, hold.ownerType, hold.nextAction]))}\n`);
    return runs;
  };
  const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;

  /** It waits, says why, and starts nothing new. A new message changes nothing. */
  async function expectWaiting(reason: string) {
    for (let n = 0; n < 2; n++) await round();
    const page = await taskInterruptionPresentation(t.db, (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!);
    expect(page).toMatchObject({ state: "retry_scheduled", canRetry: true, nextRetryAt: (await t.runs()).at(-1)!.scheduledRetryAt!.toISOString(),
      retryWait: { message: expect.stringContaining(reason) } });
    // A person's Retry, and then a message: each is a try at once.
    let tried = asked;
    await board("retry", { observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    await expect.poll(async () => { await endHold(); await t.drain(); return asked; }, { timeout: 20_000, message: "a Retry is a try at once" }).toBeGreaterThan(tried);
    tried = asked;
    await board("comments", { body: "Are you there?" });
    await expect.poll(async () => { await endHold(); await t.drain(); return asked; }, { timeout: 20_000, message: "a message is a try at once" }).toBeGreaterThan(tried);
    for (let n = 0; n < 2; n++) await round();
    const runs = await story("WAITING"), failed = (await t.runs()).filter(run => run.status === "failed");
    expect(asked, "the save was asked for").toBeGreaterThan(1);
    expect(await t.opens(), runs).toHaveLength(1);
    expect(failed.length, runs).toBeGreaterThan(1);
    expect(failed.map(run => run.errorCode), runs).toEqual(failed.map(() => "storage_unavailable"));
    expect(failed.at(-1)!.error, runs).toContain(reason);
    expect((await t.holds()).filter(hold => hold.status === "active"), runs).toEqual([]);
  }
  /** The next start opened the same conversation, which knew its first turn, and the message reached the model once. */
  async function expectSameConversation() {
    await rounds(answered);
    const runs = await story("AFTERWARDS"), opens = await t.opens(), all = await t.runs();
    expect(all.at(-1), runs).toMatchObject({ status: "succeeded", nativeSessionId: all[0]!.nativeSessionId });
    expect(opens.length, runs).toBeGreaterThan(1);
    expect(opens.slice(1), runs).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread })));
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual((await t.turns()).map((_, n) => n));
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing is left to do").toEqual([]);
  }
  /** A new conversation began by itself. The person and the agent read why, and the save lies where it was. */
  async function expectNewConversation(before: Awaited<ReturnType<typeof save>>) {
    await rounds(answered);
    const runs = await story("BEGUN ANEW");
    expect((await t.opens()).map(open => open.event), runs).toEqual(["start", "start"]);
    expect(await t.heard(WORDS), runs).toBe(1);
    expect((await t.turns()).at(-1)!.text, "what the agent reads").toContain(SAVED_CONVERSATION_LOST_HANDOFF);
    const comments = await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId} and ${issueComments.authorType} = 'system'`);
    expect(JSON.stringify(comments.map(comment => comment.metadata)), "what the person reads").toContain(SAVED_CONVERSATION_LOST_REASON);
    expect(await t.db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, before!.id))).toHaveLength(1);
    expect(deleted.filter(url => url.includes(String(before!.reference.objectKey)))).toEqual([]);
  }
  /** This server lets go of the session and has no copy of its own, as one that was replaced since. */
  async function onlyTheStoreHasIt() {
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ failed: 0 });
    for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups"), { recursive: true, force: true });
  }
  /** The start itself finds that the sandbox is gone. */
  async function endBoxes() {
    for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
  }
  async function sendWith(status: Fault | null, onlyThis = false, found?: "gone" | "expired" | "expired, own copy broken") {
    await firstTurn(found !== undefined);
    // The server has settled the loss before the next message, or the start itself finds that its idle sandbox is gone, or that it is said to be.
    if (!found) await loseBox();
    else {
      // This server still holds the session of the first turn, and its own copy is broken, after a full disk for example: the manifest is whole, and a file of it is not.
      if (found === "expired, own copy broken") {
        for (const name of await readdir(t.controller, { recursive: true })) if (name.includes("failover-backups") && name.endsWith("runner-state.json")) await writeFile(join(t.controller, name), "{}");
      } else await onlyTheStoreHasIt();
      let asked = 0;
      if (found === "expired, own copy broken") {
        // No copy opens outside the sandbox, so the start asks the sandbox for a while, and would go on in there. This one doesn't come back.
        const [away] = t.boxes.keys();
        Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
        t.provider.resume = id => id === away ? "expired" : undefined;
      } else if (found !== "gone") t.provider.resume = () => asked++ ? undefined as never : "expired";
      else await endBoxes();
    }
    const [old] = t.boxes.keys(), saved = await save();
    only = onlyThis ? String(saved!.reference.objectKey) : null;
    fault = status;
    await t.say(WORDS);
    await t.drain();
    if (old && status) expect(t.boxes.has(old), "it can hold the only copy").toBe(true);
    return saved;
  }

  boxIt("goes on at the next message, in a new sandbox", async () => {
    await open();
    await sendWith(null);
    await expectSameConversation();
  }, 280_000);

  boxIt.each([["refused", "refuses to give out"], ["no answer", "can't be reached at the moment"], ["gone", "the storage itself probably has a fault"],
    ["wrong byte", "the storage itself probably has a fault"]] as const)("waits, and goes on by itself, when the store answers every read with: %s", async (status, reason) => {
    if (status === "gone" || status === "wrong byte") await neighbour();
    await open();
    await sendWith(status);
    const [, first, next] = await t.runs();
    expect(first).toMatchObject({ status: "failed", errorCode: "storage_unavailable", error: expect.stringContaining("Paperclip") });
    expect(next).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "storage_unavailable_wait" });
    expect(next!.scheduledRetryAt!.getTime() - first!.finishedAt!.getTime(), "the time to the second look").toBeGreaterThan(55_000);
    await expectWaiting(reason);
    fault = null;
    await expectSameConversation();
  }, 280_000);

  boxIt.each((["gone", "expired"] as const).flatMap(found => ([[null, ""], ["refused", "refuses to give out"], ["no answer", "can't be reached at the moment"],
    ["gone", "the storage itself probably has a fault"], ["wrong byte", "the storage itself probably has a fault"]] as const).map(([status, reason]) => [found, status, reason] as const)))(
    "does the same when the start itself finds its sandbox %s, with this answer of the store: %s", async (found, status, reason) => {
    if (status === "gone" || status === "wrong byte") await neighbour();
    await open();
    await sendWith(status, false, found);
    if (status) await expectWaiting(reason);
    fault = null;
    await expectSameConversation();
  }, 280_000);

  boxIt.each([["refused", "refuses to give out"], ["gone", "the storage itself probably has a fault"]] as const)(
    "does the same when this server's own copy of the conversation is broken too, with this answer of the store: %s", async (status, reason) => {
    if (status === "gone") await neighbour();
    await open();
    await sendWith(status, false, "expired, own copy broken");
    await expectWaiting(reason);
    fault = null;
    await expectSameConversation();
  }, 280_000);

  // As after a way back from a server that compresses its saves: this one reads them and saves plain again.
  boxIt("goes on from a compressed save in a new sandbox, and its next save is one to go on from as well", async () => {
    await open();
    await firstTurn(true);
    await onlyTheStoreHasIt();
    const plain = await save(), storage = getStorageService(), objectKey = String(plain!.reference.objectKey), chunks: Buffer[] = [];
    for await (const chunk of (await storage.getObject(t.companyId, objectKey)).stream) chunks.push(chunk as Buffer);
    const { body, reference } = compressedSave(plain!, Buffer.concat(chunks));
    await storage.putFile({ companyId: t.companyId, namespace: "native-harness-backups", objectKey, originalFilename: null, contentType: "application/octet-stream", body });
    await t.db.update(nativeHarnessBackups).set({ reference }).where(eq(nativeHarnessBackups.id, plain!.id));
    await endBoxes();
    await t.say(WORDS);
    await t.drain();
    await expectSameConversation();
    await expect.poll(async () => (await save())!.runId, { timeout: 15_000 }).not.toBe(plain!.runId);
    expect((await save())!.reference).not.toHaveProperty("encoding");
  }, 280_000);

  // A large save needs room that a small one doesn't. That the storage gives out the small ones says nothing against the large one.
  boxIt("waits while this server's disk has no room for the save, although the saves of others open", async () => {
    await neighbour();
    await open();
    await firstTurn();
    await loseBox();
    const saved = await save(), storage = getStorageService(), read = storage.getObject, full = await writeFile("/dev/full", "x").catch((error: unknown) => error);
    const disk = vi.spyOn(storage, "getObject").mockImplementation((company, key, options) => {
      if (key !== saved!.reference.objectKey) return read(company, key, options);
      asked++;
      return Promise.reject(full);
    });
    try {
      await t.say(WORDS);
      await t.drain();
      await expectWaiting("can't be reached at the moment");
    } finally { disk.mockRestore(); }
    await expectSameConversation();
  }, 280_000);

  // A day of failed starts is longer than the look back that finds the run which used the conversation last.
  boxIt.each(["the server's own try", "a message"] as const)("goes on after a whole day of failed starts, by %s", async by => {
    await open();
    await sendWith("refused");
    const [, failed] = await t.runs(), [ended] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed!.id));
    // Written as the server leaves them, without the waiting.
    for (let n = 1; n <= 35; n++) {
      const id = randomUUID(), own = <T>(row: T): T => JSON.parse(JSON.stringify(row).replaceAll(failed!.id, id)) as T, at = new Date(failed!.createdAt.getTime() + n);
      await t.db.insert(heartbeatRuns).values({ ...failed!, id, wakeupRequestId: null, createdAt: at, runnerProfileJson: own(failed!.runnerProfileJson), resultJson: own(failed!.resultJson) });
      await t.db.insert(nativeRunFinalizations).values({ ...ended!, runId: id, createdAt: at });
    }
    const last = (await t.runs()).at(-1)!;
    expect(last.status, "the next try waits").toBe("scheduled_retry");
    fault = null;
    if (by === "a message") { await t.say("Are you there?"); await t.drain(); }
    await expectSameConversation();
  }, 280_000);

  boxIt("goes on when the save is back at the second look", async () => {
    await open();
    await sendWith("gone", true);
    expect((await t.runs())[1]!.error).toContain("looks again by itself");
    fault = null;
    await expectSameConversation();
  }, 280_000);

  boxIt("does not believe that a save is gone when too many are at once", async () => {
    const other = await neighbour();
    await open();
    await t.db.update(nativeRunFinalizations).set({ failureDetail: { savedConversationUnread: "gone" }, updatedAt: new Date() }).where(eq(nativeRunFinalizations.runId, other));
    LOST_SAVE.atOnce = 2;
    await sendWith("gone", true);
    await expectWaiting("the storage itself probably has a fault");
    fault = null;
    await expectSameConversation();
  }, 280_000);

  boxIt.each([["gone", "lost before"], ["wrong byte", "lost before"], ["gone", "expired"]] as const)(
    "begins a new conversation, and says so, when only this save is still so at the second look: %s, the sandbox %s", async (status, box) => {
    await neighbour();
    await open();
    await expectNewConversation(await sendWith(status, true, box === "expired" ? box : undefined));
  }, 280_000);

  boxIt.each(["it is back at the next message", "it is not back yet at the next message", "it is not back yet at the next Retry"])("stops for a person after a day, and goes on when the store is back: %s", async when => {
    await open();
    await sendWith("refused");
    // The pauses it will have made. The clock is put forward through most of them.
    const waits = async () => (await t.runs()).filter(run => run.scheduledRetryReason === "storage_unavailable_wait");
    const pause = async () => { const all = await t.runs(), last = all.at(-1)!; return Math.round((last.scheduledRetryAt!.getTime() - all.at(-2)!.finishedAt!.getTime()) / 60_000); };
    const pauses = [await pause()];
    for (let n = 0; n < 2; n++) { await round(); pauses.push(await pause()); }
    for (const tried of [10, 11, 12, 13, 35]) {
      const last = (await waits()).at(-1)!;
      await t.db.update(heartbeatRuns).set({ scheduledRetryAttempt: tried }).where(eq(heartbeatRuns.id, last.id));
      await round();
      pauses.push(await pause());
    }
    expect(pauses).toEqual([1, 1, 1, 5, 15, 30, 60, 60]);
    await rounds(async () => (await t.holds()).length > 0);
    const runs = await story("STOPPED");
    expect(await t.opens(), runs).toHaveLength(1);
    expect((await t.holds()).at(-1)?.nextAction, "what the task says").toContain("could not be read in 36 tries");
    if (when !== "it is back at the next message") {
      // That start finds the store as it was. It is followed by a try of its own again, and nobody has to write once more.
      const before = (await t.runs()).length;
      if (when.endsWith("Retry")) await board("retry", { observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      else await t.say("Are you there?");
      await expect.poll(async () => { await t.drain(); return (await t.runs())[before]?.errorCode; }, { timeout: 60_000 }).toBe("storage_unavailable");
      const again = await story("NOT BACK YET");
      expect((await t.runs()).slice(before).map(run => run.scheduledRetryReason), again).toEqual([null, "storage_unavailable_wait"]);
      fault = null;
      await expectSameConversation();
      return;
    }
    fault = null;
    await t.say("The store is back.");
    await t.drain();
    await expectSameConversation();
  }, 280_000);

  boxIt.each([null, "refused", "no answer", "gone", "wrong byte"] as const)("goes on after another server died during the start, with this answer of the store: %s", async status => {
    await open();
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"reuseLease":false}'::jsonb` }).where(sql`${environments.id} = ${t.environmentId}`);
    await firstTurn();
    await loseBox();
    const other = await t.otherServer(), died = new Promise(resolve => other.child.once("exit", resolve));
    // It dies while it fills the new sandbox, once it has claimed the start: the server that takes over loads the save anew.
    t.provider.refuse = async ({ direction }) => {
      const last = (await t.runs()).at(-1)!, [claim] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, last.id));
      if (direction === "in" && claim?.leaseOwner && claim.phase === "observed") { fault = status; other.child.kill("SIGKILL"); await died; }
      return false;
    };
    void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
    await died;
    t.provider.refuse = () => false;
    const over = new Date(Date.now() - 1_000), run = (await t.runs()).at(-1)!;
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: over }).where(eq(nativeRunFinalizations.runId, run.id));
    await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: over }).where(eq(heartbeatRuns.id, run.id));
    if (status) await expectWaiting("");
    fault = null;
    await expectSameConversation();
  }, 280_000);
});
