// Fork: a chat with the agent. Its saved conversation can't be opened, twice in a row: for the person's message, and for the start that the
// server makes by itself. What becomes of a message that the person writes in between? Real queue, worker, PostgreSQL, object store,
// executor and Runner; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, assets, authUsers, companyMemberships, issueAttachments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const CUT = "Check April too.", WORDS = "What about May?", AGAIN = "And June?";
const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

describeEmbeddedPostgres("a message between two starts of a chat that fall", () => {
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
      await t.releaseAnswer().catch(() => undefined);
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
    process.stdout.write(`\nWF writes "${body}" picture=${picture} -> ${res.status}${res.status === 201 ? "" : ` ${res.text.slice(0, 400)}`}\n`);
    expect(res.status).toBe(201);
  }
  const requests = async (body: string) => JSON.stringify(await t.db.execute(sql`select w.status, w.reason, w.payload->'executionWait'->>'reason' as waits_for,
    w.payload->'executionWait'->>'recoveryActionId' is not null as names_a_hold, w.error from agent_wakeup_requests w where w.agent_id = ${t.agentId}
    and exists (select 1 from issue_comments c where c.issue_id = ${t.issueId} and c.body = ${body} and w.payload::text like '%' || c.id::text || '%')`));
  const taskStatus = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;

  /** Everything that decides, at every change: the chat, the runs, and her request with its two marks. */
  async function watch(label: string, stop: () => boolean) {
    let last = ""; const from = Date.now(); let both = "";
    while (!stop()) {
      const wakes = [...await t.db.execute(sql`select w.status, w.reason, w.payload->'executionWait'->>'reason' as waits, w.payload->'executionWait'->>'recoveryActionId' as hold,
        (select a.status from issue_recovery_actions a where a.id::text = w.payload->'executionWait'->>'recoveryActionId') as hold_status from agent_wakeup_requests w where w.agent_id = ${t.agentId}
        and exists (select 1 from issue_comments c where c.issue_id = ${t.issueId} and c.body = ${WORDS} and w.payload::text like '%' || c.id::text || '%')`)] as Record<string, string | null>[];
      const status = await taskStatus(), runs = await t.runs();
      const now = `chat ${status}; runs ${runs.map(run => `${run.status}/${run.errorCode ?? "-"}/${String(run.contextSnapshot?.wakeReason ?? "-")}${run.contextSnapshot?.leavesWaitingMessages ? "/LEAVES MESSAGES OUT" : ""}`).join(", ")}; her request ${wakes.map(w => `${w.status} ${w.reason} WAIT ${w.waits ?? "-"} HOLD ${w.hold ? `${w.hold.slice(0, 4)} ${w.hold_status}` : "-"}`).join(" | ") || "none"}`;
      if (now !== last) { last = now; process.stdout.write(`\nWF ${label} +${((Date.now() - from) / 1_000).toFixed(1)} s ${now}\n`); }
      if (wakes.some(w => w.status === "deferred_issue_execution" && w.waits === "execution_recovery" && w.hold)) both = `yes, last while the chat was ${status}`;
      await wait(100);
    }
    return both || "never";
  }

  boxIt.each(["plain", "picture"].flatMap(kind => [[1, "falls at work"], [2, "falls at work"], [3, "falls at work"], [4, "falls at work"], [5, "falls at work"], [6, "falls while it opens"], [7, "falls while it opens"], [8, "ends well"]].map(([n, own]) => [kind, n, own] as const)))("FORCED %s take %i, the server's own start %s", async (kind, take, own) => {
    const label = `${kind} ${take} (own start ${own})`;
    await onTask(Number(take) % 2 === 0, async () => {
      if (Number(take) % 2 === 0) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
      await t.db.insert(authUsers).values({ id: t.owner, name: "Owner", email: `${t.owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" }).onConflictDoNothing();
      await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting", status: "in_review", originKind: "agent_conversation",
        assigneeAgentId: t.agentId, assigneeUserId: null }).where(eq(issues.id, t.issueId));
      let over = false, watching: Promise<string> | undefined, working: Promise<void> | undefined;
      const heard = async () => await t.heard(WORDS) + (await t.steers()).filter(steer => steer.text!.includes(WORDS)).length;
      try {
        await writes("Check March.", false);
        const [first] = await t.drain();
        expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
        await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
        await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
        await t.crashNextResume();
        watching = watch(label, () => over);
        await writes(CUT, false);
        working = serverWorks(async () => over, 420_000);
        await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 90_000, interval: 50 }).toBe("failed");
        const turns = (await t.turns()).length, fallen = (await t.runs())[1]!;
        if (own === "falls while it opens") await t.crashNextResume(); else await t.waitForInput();
        await wait(1_000);
        const from = Date.now();
        await writes(WORDS, kind === "picture");
        // The server's own start is at work: its turn has begun, or, where it falls earlier, it is running.
        await expect.poll(async () => own === "falls while it opens" ? !["queued", undefined].includes((await t.runs())[2]?.status) : (await t.turns()).length > turns, { timeout: 180_000, interval: 50 }).toBe(true);
        // The look at waiting messages that the server makes when the fallen run's computer is given back (heartbeat.ts), at this moment.
        await (t.heartbeat as unknown as { resumeRemoteStopComments: (run: unknown) => Promise<unknown> }).resumeRemoteStopComments(fallen);
        process.stdout.write(`\nWF ${label} THE LOOK is made ${((Date.now() - from) / 1_000).toFixed(1)} s after she wrote; request ${await requests(WORDS)}\n`);
        await wait(1_000);
        const early = await heard();
        if (own === "falls at work") { t.crashPi(); process.stdout.write(`\nWF ${label} THE OWN START'S PROGRAM IS KILLED at work; heard before that ${early}\n`); await expect.poll(async () => (await t.runs())[2]!.status, { timeout: 90_000, interval: 50 }).not.toBe("running"); }
        await t.releaseAnswer();
        while (Date.now() - from < 200_000 && !await heard()) await wait(250);
        await wait(1_500);
        const n = await heard(), secs = Math.round((Date.now() - from) / 1_000);
        process.stdout.write(`\nWF RESULT ${label}: ${n ? "HEARD" : "LYING"} ${n} time(s) after ${secs} s; chat ${await taskStatus()}; request ${await requests(WORDS)}\n`);
        if (!n) {
          await writes(AGAIN, false);
          const at = Date.now();
          while (Date.now() - at < 90_000 && !await t.heard(AGAIN)) await wait(250);
          process.stdout.write(`\nWF ${label} WRITES AGAIN: next heard ${await t.heard(AGAIN)}, first heard ${await heard()} after ${Math.round((Date.now() - at) / 1_000)} s\n`);
        }
        over = true;
        process.stdout.write(`\nWF MARKS ${label}: both together ${await watching}\n`);
        expect(n, "the message reaches the agent").toBeGreaterThan(0);
      } finally { over = true; await Promise.race([Promise.allSettled([watching, working]), wait(60_000)]); }
    });
  }, 600_000);
});
