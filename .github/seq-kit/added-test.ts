// Fork: a turn breaks off because its sandbox is lost, and its files are fetched. What becomes of a message that its person writes
// meanwhile, or that already waited behind that turn. Real queue, worker, PostgreSQL, object store, executor and Runner; the sandbox
// provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, assets, heartbeatRunEvents, issueAttachments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";

vi.mock("./native-runner-recovery-contract.js", async original => ({ ...await original<Record<string, unknown>>(), REMOTE_RUNNER_RECONNECT_GRACE_MS: 10_000 }));

const CUT = "Check April too.", WORDS = "What about May?", AGAIN = "And June?";
const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

describeEmbeddedPostgres("a message beside a turn that broke off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;

  async function onTask(shared: boolean, body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    (await import("../fresh-continuation-fallback.js") as { resetBacklogContinuationPacingForTests?: (db: unknown) => void }).resetBacklogContinuationPacingForTests?.(t.db);
    try { await body(); }
    finally {
      delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      t.provider.outage = false;
      for (const box of t.boxes.values()) { box.halt(); box.cut(); }
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await Promise.race([t.close(), wait(60_000)]);
    }
  }
  async function serverWorks(done: () => Promise<boolean>, ms: number) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const also = t.heartbeat as unknown as { registerCancelledWorkspacePreservationWork?: (work: unknown, on: () => boolean) => { ready: Promise<unknown> } };
    await also.registerCancelledWorkspacePreservationWork?.(work, () => true).ready;
    try { await Promise.race([serverWorksUntil(t, done, ms, 0), wait(ms + 20_000)]); }
    finally { await Promise.race([work.stop(), wait(10_000)]); }
  }
  /** One answered and saved turn, then a second one that has begun and does not end by itself. */
  async function inItsTurn() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await t.endlessNextTurn();
    void t.say(CUT).catch(() => undefined);
    await expect.poll(async () => {
      const run = (await t.runs())[1];
      return run ? (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length : 0;
    }, { timeout: 60_000 }).toBeGreaterThan(0);
    return { cut: (await t.runs())[1]!, box: [...t.boxes.values()][0]! };
  }
  /** The page's own route, as the signed-in person; a picture is uploaded first, as the page does. */
  async function writes(body: string, picture: boolean) {
    let attachmentIds: string[] | undefined;
    if (picture) {
      const stored = await getStorageService().putFile({ companyId: t.companyId, namespace: "issues", originalFilename: "shelf.png", contentType: "image/png",
        body: Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==", "base64") } as never) as Record<string, unknown>;
      const [asset] = await t.db.insert(assets).values({ companyId: t.companyId, provider: stored.provider, objectKey: stored.objectKey, contentType: "image/png",
        byteSize: stored.byteSize, sha256: stored.sha256, originalFilename: "shelf.png", createdByUserId: t.owner } as never).returning();
      const [row] = await t.db.insert(issueAttachments).values({ companyId: t.companyId, issueId: t.issueId, assetId: asset!.id } as never).returning();
      attachmentIds = [row!.id];
    }
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "admin", status: "active" }] } as never;
      next();
    });
    app.use("/api", issueRoutes(t.db, getStorageService() as never, { pluginWorkerManager: t.pluginWorkerManager } as never));
    app.use(errorHandler);
    const res = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body, clientRequestId: randomUUID(), ...(attachmentIds ? { attachmentIds } : {}) });
    process.stdout.write(`\nWM writes "${body}" picture=${picture} -> ${res.status}${res.status === 201 ? "" : ` ${res.text.slice(0, 400)}`}\n`);
    expect(res.status).toBe(201);
  }
  const requests = async (body: string) => JSON.stringify(await t.db.execute(sql`select w.status, w.reason, w.payload->'executionWait'->>'reason' as waits_for,
    w.payload->'executionWait'->>'recoveryActionId' is not null as names_a_hold, w.error from agent_wakeup_requests w where w.agent_id = ${t.agentId}
    and exists (select 1 from issue_comments c where c.issue_id = ${t.issueId} and c.body = ${body} and w.payload::text like '%' || c.id::text || '%')`));
  const taskStatus = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;

  const TAKES = [[1, "away", 0], [2, "away", 8_000], [3, "back", 0], [4, "back", 1_500], [5, "back", 5_000], [6, "own", 0], [7, "own", 1]] as const;
  boxIt.each([...["plain", "picture"].flatMap(kind => TAKES.map(([n, when, ms]) => [kind, n, when, ms] as const)),
    ...[1, 2, 3, 4, 5].map(n => ["picture-behind", n, "behind", 0] as const),
    ...TAKES.map(([n, when, ms]) => ["chat-picture", n, when, ms] as const), ...[1, 2, 3, 4].map(n => ["chat-behind", n, "behind", 0] as const)])("off %s take %i: its person writes %s + %i ms", async (kind, take, when, ms) => {
    const shared = take % 2 === 0;
    await onTask(shared, async () => {
      // A chat with the agent is a task of its own kind; no turn sets it to done.
      if (kind.startsWith("chat")) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active", title: "Chat" }).where(eq(issues.id, t.issueId));
      const { cut, box } = await inItsTurn(), picture = kind !== "plain";
      if (when === "behind") await writes(WORDS, picture);
      if (shared) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
      t.provider.outage = true;
      box.halt();
      box.cut();
      await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 180_000, interval: 500 }).not.toBe("running");
      if (when === "away") { await wait(ms); await writes(WORDS, picture); }
      const at = new Date();
      t.provider.lastReboot = () => at;
      t.provider.files = () => "whole";
      t.provider.outage = false;
      const from = Date.now(), /** As soon as the server has made a start of its own (0), or while that one is at work (1). */
        itsOwn = async () => {
          for (const end = Date.now() + 75_000; Date.now() < end; await wait(50)) {
            const own = (await t.runs())[2];
            if (own && (!ms || own.status !== "queued")) { process.stdout.write(`\nWM ${kind} ${take} OWN START ${own.status} after ${Math.round((Date.now() - from) / 1_000)} s ${own.contextSnapshot?.wakeReason}\n`); return; }
          }
          process.stdout.write(`\nWM ${kind} ${take} NO OWN START within 75 s\n`);
        },
        written = when === "back" ? wait(ms).then(() => writes(WORDS, picture)) : when === "own" ? itsOwn().then(() => writes(WORDS, picture)) : Promise.resolve();
      await serverWorks(async () => { await written; return await t.heard(WORDS) + (await t.steers()).filter(steer => steer.text!.includes(WORDS)).length > 0; }, 120_000);
      const turns = await t.heard(WORDS), pushed = (await t.steers()).filter(steer => steer.text!.includes(WORDS)).length, runs = await t.runs();
      process.stdout.write(`\nWM ${kind} ${take} ${when}+${ms} shared=${shared}: ${turns + pushed ? "HEARD" : "LYING"} turns=${turns} pushed=${pushed} after ${Math.round((Date.now() - from) / 1_000)} s; task ${await taskStatus()}; request ${await requests(WORDS)}\n`
        + `WM ${kind} ${take} runs ${JSON.stringify(runs.map(run => [run.id === cut.id ? "THE BROKEN ONE" : "", run.status, run.errorCode, run.contextSnapshot?.wakeReason, run.contextSnapshot?.wakeCommentIds ? "brings a message" : "brings none"]))}\n`);
      // Every turn that has her words: where they stand in what the model got, and whether the picture's name is there.
      for (const [i, turn] of (await t.turns()).entries()) if (turn.text!.includes(WORDS)) {
        const text = turn.text!, at = text.indexOf(WORDS);
        for (const what of [WORDS, "shelf.png", "bjective", "ttachment"]) for (let k = 0, from = text.indexOf(what); from >= 0 && k < 6; k++, from = text.indexOf(what, from + what.length))
          process.stdout.write(`\nWM ${kind} ${take} TURN ${i + 1} PLACE ${what} ${k + 1} at ${from}: ${JSON.stringify(text.slice(Math.max(0, from - 260), from + 240))}\n`);
        process.stdout.write(`\nWM ${kind} ${take} TURN ${i + 1} has her words ${text.split(WORDS).length - 1} time(s) at ${at} of ${text.length}, picture named ${text.includes("shelf.png")}: ${JSON.stringify(text.slice(Math.max(0, at - 700), at + 500))}\n`);
      }
      if (!(turns + pushed)) {
        await writes(AGAIN, false);
        const again = Date.now();
        await serverWorks(async () => await t.heard(AGAIN) > 0, 90_000);
        process.stdout.write(`\nWM ${kind} ${take} WRITES AGAIN: next heard ${await t.heard(AGAIN)}, first heard ${await t.heard(WORDS)} after ${Math.round((Date.now() - again) / 1_000)} s\n`);
      }
      expect(turns + pushed, "the message reaches the agent").toBeGreaterThan(0);
    });
  }, 600_000);
});
