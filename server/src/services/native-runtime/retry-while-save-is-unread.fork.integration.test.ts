// Fork: a sandbox crashed in the middle of a turn, and the file storage can't give out the saved conversation for a while. The next try is
// planned, and meanwhile the person presses Retry or writes. Each such start ends like the one before it, without having used the
// conversation, so it is no proof against it: when the storage is back, the same conversation goes on, however often it was tried.
// Real queue, worker, PostgreSQL, executor, Runner and S3 client; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdirSync, writeFileSync } from "node:fs";
import { createServer, request as forward } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { LOST_SAVE } from "./unread-saved-conversation.fork.js";

const WORDS = "Please go on.", CUT = "Your last turn was cut off when the sandbox stopped, and you don't remember it.";
const DAMAGED = `sha256:${"0".repeat(64)}`;

describeEmbeddedPostgres("a try by a person while a crashed task waits for its saved conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  // In front of the store: for a while it refuses every read of a saved conversation.
  let refusing = false, refused = 0, store = "";
  const front = createServer((incoming, answer) => {
    if (refusing && incoming.method === "GET" && incoming.url!.includes("/native-harness-backups/")) {
      refused++;
      return void answer.writeHead(403, { "Content-Type": "application/xml" }).end("<Error><Code>AccessDenied</Code><Message>AccessDenied</Message></Error>");
    }
    const passed = forward(new URL(incoming.url!, store), { method: incoming.method, headers: incoming.headers }, reply => { answer.writeHead(reply.statusCode!, reply.headers); reply.pipe(answer); });
    passed.on("error", () => answer.destroy());
    incoming.pipe(passed);
  });
  const looks = { ...LOST_SAVE };
  beforeAll(async () => {
    store = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    await new Promise<void>(resolve => front.listen(0, "127.0.0.1", resolve));
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(front.address() as AddressInfo).port}`);
  });
  afterAll(async () => { front.closeAllConnections(); await new Promise(resolve => front.close(resolve)); });
  async function open() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  }
  beforeEach(async () => { refusing = false; refused = 0; if (boxSupported) await open(); });
  afterEach(async () => { Object.assign(LOST_SAVE, looks); await t?.close(); });

  /** One finished turn, saved; then a turn that has begun when every process in the sandbox is gone at once. */
  async function crash(/** As soon as the turn has begun. */ inTheTurn?: () => unknown) {
    const had = (await t.runs()).length;
    await t.say("Check March.");
    const first = (await t.drain()).at(-1);
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 15_000 }).toContain("current");
    await t.endlessNextTurn();
    void t.say("Check April too.").catch(() => undefined);
    await expect.poll(async () => {
      const run = (await t.runs())[had + 1];
      return run ? (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length : 0;
    }, { timeout: 60_000 }).toBeGreaterThan(0);
    inTheTurn?.();
    const [box] = [...t.boxes.values()], cut = async () => (await t.runs())[had + 1]!;
    t.provider.outage = true;
    box!.halt();
    box!.cut();
    await expect.poll(async () => (await cut()).status, { timeout: 180_000, interval: 500 }).not.toBe("running");
    expect((await cut()).status).toBe("failed");
    t.provider.outage = false;
    t.provider.refuse = () => false;
    const at = new Date();
    // The provider started the sandbox again, with the same disk.
    t.provider.lastReboot = () => at;
    t.provider.files = () => "whole";
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return { first: first!, box: box!, at };
  }

  /** This server's own copy of the conversation doesn't open, so only the stored one is left. */
  function breakOwnCopy() {
    for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
      if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
    }
  }
  const unread = async () => (await t.runs()).filter(run => run.errorCode === "storage_unavailable");
  const detailOf = async (runId: string) => (await t.db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]?.detail ?? {};
  async function story() {
    const runs = await t.runs();
    return [...await Promise.all(runs.map(async run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} retry=${run.scheduledRetryReason} ${JSON.stringify(await detailOf(run.id))} ${run.error ?? ""}`)),
      `opens=${JSON.stringify(await t.opens())}`].join("\n");
  }
  /** The first start has failed and the next one is planned: now the person does this. */
  async function act(who: "presses Retry" | "writes") {
    await expect.poll(async () => (await t.runs()).at(-1)!.scheduledRetryReason, { timeout: 15_000 }).toBe("storage_unavailable_wait");
    if (who === "writes") return void await t.say("Are you there?");
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, getStorageService(), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const answer = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
  }
  async function answered(ms: number) {
    const before = (await t.turns()).length;
    await serverWorksUntil(t, async () => (await t.turns()).length > before && (await t.runs()).at(-1)!.status === "succeeded", ms);
    return { last: (await t.runs()).at(-1)!, said: (await t.turns()).at(-1)!, opens: (await t.opens()).map(open => open.event), seen: await story() };
  }

  boxIt.each(["presses Retry", "writes", "does nothing"] as const)("goes on in the same conversation once the storage gives it out again, when the person %s meanwhile", async who => {
    const { first } = await crash();
    refusing = true;
    breakOwnCopy();
    await t.say(WORDS);
    await serverWorksUntil(t, async () => (await unread()).length >= 1, 120_000);
    if (who !== "does nothing") await act(who);
    await serverWorksUntil(t, async () => (await unread()).length >= 3, 240_000);
    expect((await unread()).length, await story()).toBeGreaterThanOrEqual(3);
    expect(refused).toBeGreaterThan(2);
    refusing = false;
    const { last, said, opens, seen } = await answered(240_000);
    expect(last.status, seen).toBe("succeeded");
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect(opens, seen).toEqual(["start", "resume"]);
    expect(await t.heard(WORDS), seen).toBe(1);
    expect(said.before, "it knows the saved turn").toBe(1);
    expect(said.text).toContain(CUT);
  }, 700_000);

  // Two starts that found it missing are no second look when the second came too early. The one after them looks, and only that ends the conversation.
  boxIt.each(["presses Retry", "writes"] as const)("looks a second time before a damaged save ends the conversation, when the person %s meanwhile", async who => {
    await t.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.manifestSha256, DAMAGED));
    // Another task has a save that opens, so the storage is sound.
    await t.say("Check May.");
    await t.drain();
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")))).length, { timeout: 15_000 }).toBe(1);
    await t.close();
    await open();
    Object.assign(LOST_SAVE, { atOnce: 100, secondLookMs: Number.MAX_SAFE_INTEGER });
    const { first } = await crash();
    await t.db.update(nativeHarnessBackups).set({ manifestSha256: DAMAGED }).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));
    breakOwnCopy();
    await t.say(WORDS);
    await serverWorksUntil(t, async () => (await unread()).length >= 1, 120_000);
    await act(who);
    await serverWorksUntil(t, async () => (await unread()).length >= 3, 240_000);
    // However many starts came too early: no new conversation.
    expect((await unread()).length, await story()).toBeGreaterThanOrEqual(3);
    expect((await t.opens()).map(open => open.event), await story()).toEqual(["start"]);
    LOST_SAVE.secondLookMs = 0;
    const { last, opens, seen } = await answered(240_000);
    expect(last.status, seen).toBe("succeeded");
    expect(last.nativeSessionId, seen).not.toBe(first.nativeSessionId);
    expect(opens, seen).toEqual(["start", "start"]);
    const details = await Promise.all((await t.runs()).map(run => detailOf(run.id)));
    // The start that looked a second time says so. One more can end the same way before the new conversation begins.
    expect(details.filter(detail => detail.savedConversationUnread === "lost").length, seen).toBeGreaterThanOrEqual(1);
    expect(await t.heard(WORDS), seen).toBe(1);
  }, 700_000);

  boxIt("does not say of a turn that was cut in the middle that it did nothing, when its save can't be read either", async () => {
    const { first } = await crash(() => { refusing = true; breakOwnCopy(); }), cut = (await t.runs())[1]!;
    expect(await detailOf(cut.id), await story()).not.toHaveProperty("savedConversationUnread");
    expect(await detailOf(cut.id), await story()).not.toMatchObject({ beforeFirstTurn: true });
    expect(cut.errorCode, await story()).not.toBe("storage_unavailable");
    await t.say(WORDS);
    await serverWorksUntil(t, async () => (await unread()).length >= 1, 120_000);
    expect((await unread()).length, await story()).toBeGreaterThanOrEqual(1);
    expect(await detailOf(cut.id), await story()).not.toHaveProperty("savedConversationUnread");
    refusing = false;
    const { last, said, opens, seen } = await answered(240_000);
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect(opens, seen).toEqual(["start", "resume"]);
    expect(said.text, seen).toContain(CUT);
  }, 700_000);
});
