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
/** A look for two records that wait for each other: it must give one row here after three minutes. */
const LOOK = `with k as (select a.company_id, a.source_issue_id iss, a.id, a.owner_type own, a.created_at at0, coalesce(a.evidence->>'runId', split_part(a.fingerprint,':',2)) rid
  from issue_recovery_actions a where a.status='active' and a.cause='provider_failure_meaning_unverified'),
p as (select k.id, min(b.updated_at) since, min(b.cause) cause, bool_or(b.evidence->>'runId'=k.rid or b.fingerprint like '%'||k.rid||'%') same from k join issue_recovery_actions b on b.company_id=k.company_id and b.source_issue_id=k.iss
  and b.evidence->>'continuationDelivery'='pending' and b.created_at>k.at0-interval '1 day' group by k.id),
w as (select k.id, count(*) filter (where h.status='running') run, count(*) filter (where h.status='queued') n from k join heartbeat_runs h on h.company_id=k.company_id and h.issue_id=k.iss and h.status in ('queued','running') group by k.id)
select 'R|'||case when p.id is not null then 'A' else 'B' end||'|'||i.identifier||'|'||i.status||'|'||'who'||'|'||(i.conversation_agent_id is not null)::text||'|'||coalesce(g.name,'-')||'|'||left(k.rid,8)||'|'||k.own||'|'||round(extract(epoch from now()-k.at0)/60)||'|'||coalesce(p.cause,'-')||'|'||coalesce(p.same::text,'-')||'|'||k.id||'|'||coalesce(w.n,0)
from k join issues i on i.id=k.iss left join agents g on g.id=i.assignee_agent_id left join p on p.id=k.id left join w on w.id=k.id
where coalesce(w.run,0)=0 and ((p.id is not null and least(now()-k.at0,now()-p.since)>interval '3 minutes') or (coalesce(w.n,0)=0 and now()-k.at0>interval '20 minutes'))`;
const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

describeEmbeddedPostgres("a turn whose computer is gone for good, and nobody writes", () => {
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

  boxIt.each([["task", 3], ["task", 4], ["chat", 3], ["chat", 4]] as const)("NOBODY WRITES %s take %i", async (kind, take) => {
    const label = `${kind} ${take} (nobody writes)`;
    await onTask(false, async () => {
      if (take === 2) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
      await t.db.insert(authUsers).values({ id: t.owner, name: "Owner", email: `${t.owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" }).onConflictDoNothing();
      if (kind === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting", status: "in_review", originKind: "agent_conversation",
        assigneeAgentId: t.agentId, assigneeUserId: null }).where(eq(issues.id, t.issueId));
      let over = false, watching: Promise<string> | undefined, working: Promise<void> | undefined;
      const begun = async (index: number) => { const run = (await t.runs())[index]; return run ? (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length > 0 : false; };
      try {
        await writes("Check March.", false);
        for (const end = Date.now() + 60_000; Date.now() < end && ["queued", "running", undefined].includes((await t.runs())[0]?.status);) { await t.drain(); await wait(200); }
        const [first] = await t.runs();
        expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
        await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
        await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
        watching = watch(label, () => over);
        await t.endlessNextTurn();
        await writes(CUT, false);
        working = serverWorks(async () => over, 1_500_000);
        await expect.poll(() => begun(1), { timeout: 90_000, interval: 50 }).toBe(true);
        const turns = (await t.turns()).length;
        // The computer is gone, and the provider says so at once.
        const lost = Date.now();
        for (const [id, box] of [...t.boxes]) { box.halt(); box.cut(); t.boxes.delete(id); await Promise.race([Promise.resolve(box.stop()).catch(() => undefined), wait(5_000)]); }
        t.provider.resume = () => "expired"; t.provider.files = () => "missing";
        process.stdout.write(`\nWF ${label} GONE FOR GOOD at work; nobody writes\n`);
        await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 240_000, interval: 50 }).not.toBe("running");
        const fell = Date.now();
        process.stdout.write(`\nWF ${label} THE TURN FELL ${Math.round((fell - lost) / 1_000)} s after the loss\n`);
        for (const minute of [1.5, 4, 5]) {
          while (Date.now() - fell < minute * 60_000 && (await t.turns()).length <= turns) await wait(500);
          if ((await t.turns()).length > turns) break;
          const rows = await t.db.execute(sql.raw(LOOK)).then(found => JSON.stringify([...found]), error => `ERROR ${String(error?.cause ?? error).slice(0, 300)}`);
          process.stdout.write(`\nWF LOOK ${label} at minute ${minute}: ${rows}\n`);
        }
        const own = (await t.turns()).length > turns;
        process.stdout.write(`\nWF RESULT ${label}: the server's own turn ${own ? `began ${Math.round((Date.now() - fell) / 1_000)} s after the fall` : "did NOT begin in 5 minutes"}; chat ${await taskStatus()}; runs ${JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.contextSnapshot?.wakeReason]))}\n`);
        if (!own) {
          // Her assistant sets the task to "todo" again; then Retry; then a message of hers.
          const more = async (what: string, act: () => Promise<{ status: number; text: string }>) => {
            const at = Date.now(), res = await act();
            while (Date.now() - at < 90_000 && (await t.turns()).length <= turns) await wait(250);
            const came = (await t.turns()).length > turns;
            process.stdout.write(`\nWF HELPS ${label} ${what} -> ${res.status} ${res.status < 300 ? "" : res.text.slice(0, 200)}: ${came ? `a turn began after ${Math.round((Date.now() - at) / 1_000)} s` : "NO turn in 90 s"}; task ${await taskStatus()}\n`);
            return came;
          };
          const todo = () => more("TODO", async () => await request(page()).patch(`/api/issues/${t.issueId}`).send({ status: "todo" })), retry = () => more("RETRY", async () => await request(page()).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() }));
          const helped = Number(take) === 3 ? await todo() || await retry() : await retry() || await todo();
          const from = Date.now();
          if (!helped) await writes(WORDS, false);
          while (!helped && Date.now() - from < 120_000 && !await t.heard(WORDS)) await wait(250);
          if (!helped) process.stdout.write(`\nWF HELPS ${label} HER MESSAGE: ${await t.heard(WORDS) ? `heard after ${Math.round((Date.now() - from) / 1_000)} s` : "NOT heard in 2 minutes"}\n`);
        }
        over = true;
        expect(own, "the server goes on by itself").toBe(true);
      } finally { over = true; await Promise.race([Promise.allSettled([watching, working]), wait(60_000)]); }
    });
  }, 1_800_000);
});
