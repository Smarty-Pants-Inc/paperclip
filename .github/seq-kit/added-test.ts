// Fork: a chat with the agent. Its turn loses the computer, the server starts by itself, and that turn loses its computer for good. What becomes
// of a message that the person writes meanwhile, and what brings it on? Real queue, worker, PostgreSQL, object store, executor and Runner;
// the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, assets, authUsers, companyMemberships, heartbeatRunEvents, issueAttachments, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

vi.mock("./native-runner-recovery-contract.js", async original => ({ ...await original<Record<string, unknown>>(), REMOTE_RUNNER_RECONNECT_GRACE_MS: 10_000 }));

const CUT = "Check April too.", WORDS = "What about May?", AGAIN = "And June?";
const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

describeEmbeddedPostgres("a message beside a computer of a chat that is gone for good", () => {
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
  function page() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "admin", status: "active" }] } as never;
      next();
    });
    app.use("/api", issueRoutes(t.db, getStorageService() as never, { pluginWorkerManager: t.pluginWorkerManager } as never));
    app.use(errorHandler);
    return app;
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
    const app = page();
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

  boxIt.each(["plain", "picture"].flatMap(kind => [[1, "during it"], [2, "after it"]].map(([n, when]) => [kind, n, when] as const)))("GONE FOR GOOD %s take %i, she writes %s", async (kind, take, when) => {
    const label = `${kind} ${take} (${when})`;
    await onTask(false, async () => {
      if (Number(take) % 2 === 0) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
      await t.db.insert(authUsers).values({ id: t.owner, name: "Owner", email: `${t.owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" }).onConflictDoNothing();
      await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting", status: "in_review", originKind: "agent_conversation",
        assigneeAgentId: t.agentId, assigneeUserId: null }).where(eq(issues.id, t.issueId));
      let over = false, watching: Promise<string> | undefined, working: Promise<void> | undefined;
      const heard = async () => await t.heard(WORDS) + (await t.steers()).filter(steer => steer.text!.includes(WORDS)).length;
      const begun = async (index: number) => { const run = (await t.runs())[index]; return run ? (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length > 0 : false; };
      const lose = async (index: number, what: string) => {
        t.provider.outage = true;
        for (const box of t.boxes.values()) { box.halt(); box.cut(); }
        process.stdout.write(`\nWF ${label} LOST: the computer of ${what}\n`);
        await expect.poll(async () => (await t.runs())[index]!.status, { timeout: 180_000, interval: 50 }).not.toBe("running");
      };
      const back = () => { const at = new Date(); t.provider.lastReboot = () => at; t.provider.files = () => "whole"; t.provider.outage = false; process.stdout.write(`\nWF ${label} BACK: the computer\n`); };
      try {
        await writes("Check March.", false);
        const [first] = await t.drain();
        expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
        await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
        await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
        watching = watch(label, () => over);
        await t.endlessNextTurn();
        await writes(CUT, false);
        working = serverWorks(async () => over, 560_000);
        await expect.poll(() => begun(1), { timeout: 90_000, interval: 50 }).toBe(true);
        await lose(1, "her turn");
        await t.waitForInput();
        back();
        await expect.poll(() => begun(2), { timeout: 150_000, interval: 50 }).toBe(true);
        await wait(1_000);
        let from = Date.now();
        if (when === "during it") { await writes(WORDS, kind === "picture"); await wait(2_000); }
        const early = await heard();
        await lose(2, "the server's own start");
        if (when === "after it") { await wait(1_000); from = Date.now(); await writes(WORDS, kind === "picture"); }
        await t.releaseAnswer();
        // The provider answers again, and says that this computer no longer exists. A new one can be had.
        for (const [id, box] of [...t.boxes]) { box.halt(); t.boxes.delete(id); await Promise.race([Promise.resolve(box.stop()).catch(() => undefined), wait(5_000)]); }
        t.provider.resume = () => "expired"; t.provider.files = () => "missing"; t.provider.outage = false;
        process.stdout.write(`\nWF ${label} GONE FOR GOOD: the second computer; a new one can be had\n`);
        const tells = async (at: string) => {
          const queue = await request(page()).get(`/api/issues/${t.issueId}/queued-comments`);
          const notes = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(row => row.authorType === "system").map(row => row.body.slice(0, 260));
          const holds = await t.db.execute(sql`select cause, status, outcome, owner_type, next_action from issue_recovery_actions where source_issue_id = ${t.issueId} order by created_at`);
          process.stdout.write(`\nWF ${label} PAGE ${at}: chat ${await taskStatus()}; waits ${JSON.stringify(queue.body?.executionWait ?? null)}; waiting ${JSON.stringify((queue.body?.entries ?? []).map((e: any) => e.comment?.body))}; notes ${JSON.stringify(notes)}; holds ${JSON.stringify([...holds]).slice(0, 900)}; request ${await requests(WORDS)}\n`);
        };
        const listens = async (ms: number) => { const at = Date.now(); while (Date.now() - at < ms && await heard() <= early) await wait(250); await wait(1_500); return await heard() > early; };
        let helped = await listens(150_000) ? "BY ITSELF" : "";
        const n = await heard();
        process.stdout.write(`\nWF RESULT ${label}: ${helped ? "HEARD" : "WAITS"} ${n} time(s) [${early} before the second fall] after ${Math.round((Date.now() - from) / 1_000)} s; chat ${await taskStatus()}; request ${await requests(WORDS)}\n`);
        await tells("after 150 s");
        for (const [what, act] of [
          ["HER NEXT MESSAGE", async () => { await writes(AGAIN, false); return 201; }],
          ["RETRY", async () => { const last = (await t.runs()).at(-1)!; const res = await request(page()).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: last.id, idempotencyKey: randomUUID() }); return `${res.status} ${res.text.slice(0, 200)}`; }],
          ["TODO", async () => { const res = await request(page()).patch(`/api/issues/${t.issueId}`).send({ status: "todo" }); return `${res.status} ${res.status < 300 ? "" : res.text.slice(0, 200)}`; }],
        ] as const) {
          if (helped) break;
          const at = Date.now(), answer = await act();
          if (await listens(60_000)) helped = what;
          process.stdout.write(`\nWF HELPS ${label} ${what} -> ${answer}: first message ${helped ? "HEARD" : "still waits"}, next message heard ${await t.heard(AGAIN)}, after ${Math.round((Date.now() - at) / 1_000)} s; chat ${await taskStatus()}\n`);
        }
        if (n <= early) await tells("at the end");
        over = true;
        process.stdout.write(`\nWF MARKS ${label}: both together ${await watching}\n`);
        expect(helped, "the message reaches the agent after the second fall").not.toBe("");
      } finally { over = true; await Promise.race([Promise.allSettled([watching, working]), wait(60_000)]); }
    });
  }, 720_000);
});
