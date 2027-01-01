// test-budget:allow-standalone-db: fork-only caught RED over the recovery passes and the assigned-work sweep; their owning suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { createAutomaticFollowUpPacing } from "../services/recovery/automatic-follow-up-pacing.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork. A person's message waits for a busy agent, and the person sets the task to Blocked: the run for the message is held back and never
// starts. Then the person takes the message back and sets the task to In progress. The task goes on exactly as it does without that message:
// each case plays both. The passes took the held-back run for the task's last run, and most of them blocked the task again. The real routes,
// queue, claim and recovery passes. The agent is a real process that leaves a mark each time it starts.
describe("a run that was held back and whose message was taken back is no attempt at the task", () => {
  const PERSON = "deciding-person", MINUTE = 60_000;
  let db!: ReturnType<typeof createDb>, temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-held-back-run-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: PERSON, email: "person@example.invalid", createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  let seq = 0, free = () => {};
  afterEach(() => free());
  const ago = (minutes: number) => new Date(Date.now() - minutes * MINUTE);
  const runsOf = (issueId: string) => db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`).orderBy(asc(heartbeatRuns.createdAt));

  async function setup() {
    seq += 1;
    const companyId = randomUUID(), agentId = randomUUID(), dir = mkdtempSync(join(tmpdir(), "mark-")), mark = join(dir, "started"), hold = join(dir, "hold");
    const script = `const fs=require("fs");fs.appendFileSync(${JSON.stringify(mark)},process.env.PAPERCLIP_RUN_ID+"\\n");(function w(){if(fs.existsSync(${JSON.stringify(hold)}))setTimeout(w,20)})()`;
    await db.insert(companies).values({ id: companyId, name: `Held back ${seq}`, issuePrefix: `HB${seq}`, requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process", permissions: {},
      adapterConfig: { command: process.execPath, args: ["-e", script], cwd: dir }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } });
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: true,
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1])); app.use(errorHandler);
    const started = () => existsSync(mark) ? readFileSync(mark, "utf8").trim().split("\n") : [];
    let number = 0;
    const task = async (values: Partial<typeof issues.$inferInsert> = {}) => (await db.insert(issues).values({ companyId, title: "Write the summary", status: "in_progress",
      issueNumber: ++number, identifier: `HB${seq}-${number}`, assigneeAgentId: agentId, createdByUserId: PERSON, responsibleUserId: PERSON, originKind: "manual",
      createdAt: ago(300), updatedAt: ago(60), ...values }).returning())[0]!.id;
    /** An earlier run of the task, as an earlier day left it. A run without a result is the ordinary kind. */
    const earlier = async (issueId: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) => (await db.insert(heartbeatRuns).values({ companyId, agentId,
      issueId, invocationSource: "assignment", status: "succeeded", responsibleUserId: PERSON, createdAt: ago(90), startedAt: ago(90), finishedAt: ago(60),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" }, ...values }).returning())[0]!;
    return { companyId, agentId, app, started, task, earlier, hold };
  }
  type T = Awaited<ReturnType<typeof setup>>;
  const now = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const patch = async (t: T, id: string, body: Record<string, unknown>) => {
    const r = await request(t.app).patch(`/api/issues/${id}`).send(body); expect(r.status, JSON.stringify(r.body)).toBe(200); };
  /** Every run that may start has started and ended. */
  async function settled() { const heartbeat = heartbeatService(db); for (let i = 0; i < 2; i += 1) { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); } }

  /** The person's steps while the agent works on another task: a message or none, then Blocked. The agent gets free, and the message is taken back. */
  async function blocked(t: T, id: string, message: boolean) {
    const heartbeat = heartbeatService(db);
    writeFileSync(t.hold, ""); free = () => rmSync(t.hold, { force: true });
    const other = await t.task({ title: "Another task", status: "todo" }), before = t.started().length;
    await heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: other },
      contextSnapshot: { issueId: other, taskId: other, wakeReason: "issue_assigned" } });
    await expect.poll(() => t.started().length, { timeout: 30_000 }).toBe(before + 1);
    const known = (await runsOf(id)).map(run => run.id), fresh = async () => (await runsOf(id)).filter(run => !known.includes(run.id));
    let said: string | null = null;
    if (message) {
      const r = await request(t.app).post(`/api/issues/${id}/comments`).send({ body: "Please add April." }); expect(r.status, JSON.stringify(r.body)).toBe(201); said = r.body.id;
      await expect.poll(async () => (await fresh()).map(run => run.status), { timeout: 15_000 }).toEqual(["queued"]);
    }
    await patch(t, id, { status: "blocked", unblockDescriptor: { owner: { userId: PERSON }, action: "Wait for my answer." } });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, other)); free();
    await expect.poll(async () => { await settled(); return (await runsOf(other)).map(run => run.status).filter(status => ["queued", "running"].includes(status)); }, { timeout: 20_000, interval: 200 }).toEqual([]);
    expect(await fresh()).toMatchObject(message ? [{ status: "cancelled", startedAt: null, resultJson: { heldByPerson: true } }] : []);
    if (said) {
      const { body } = await request(t.app).get(`/api/issues/${id}/queued-comments`);
      const r = await request(t.app).delete(`/api/issues/${id}/queued-comments/${said}`).send({ queueId: body.queueId, revision: body.revision });
      expect(r.status, JSON.stringify(r.body)).toBe(200);
    }
    return known;
  }

  const BOOTSTRAP = { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } };
  const run = (values: Partial<typeof heartbeatRuns.$inferInsert> = {}) => (t: T, id: string) => t.earlier(id, values);
  const fell = run({ status: "failed", errorCode: "process_lost", error: "The process is gone.", resultJson: BOOTSTRAP });
  type Row = [name: string, place: "task" | "chat", before: (t: T, id: string) => Promise<unknown>, next: [reason: string, retryOf?: "the earlier run"] | null];
  const rows: Row[] = [
    // The run before it ended well: the server asks what became of the task.
    ["had a run that ended well", "task", run(), ["issue_disposition_repair"]],
    ["had a run that a person stopped", "task", run({ status: "cancelled", errorCode: "cancelled", resultJson: { cancelledByActorType: "user" } }), null],
    ["had a run that a person stopped", "chat", run({ status: "cancelled", errorCode: "cancelled", resultJson: { cancelledByActorType: "user" } }), null],
    // It has no result at all, and still it is the task's last run.
    ["had a run that was cancelled without a result", "task", run({ status: "cancelled", errorCode: "cancelled" }), null],
    ["had a run whose setup failed", "chat", run({ status: "failed", errorCode: "setup_failed", startedAt: null, resultJson: BOOTSTRAP }), ["issue_continuation_needed"]],
    ["had a run that fell before it did any work", "task", fell, ["transient_failure_retry", "the earlier run"]],
    ["had a run that fell after it had asked a question, which is answered", "task", async (t, id) => {
      const asked = await fell(t, id);
      await db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: id, kind: "request_confirmation", status: "accepted", continuationPolicy: "wake_assignee",
        sourceRunId: asked.id, payload: { version: 1, prompt: "Send it?" }, resolvedAt: ago(50), resolvedByUserId: PERSON, createdAt: ago(70), updatedAt: ago(50) }); },
    ["transient_failure_retry", "the earlier run"]],
    ["never had a run", "task", async () => undefined, ["issue_assigned"]],
    ["never had a run", "chat", async () => undefined, null],
  ];
  describe.each([["after a message was taken back", true], ["without any message", false]])("In progress %s", (_when, message) => {
    it.each(rows)("goes on as ever when it %s (%s)", async (_name, place, before, next) => {
      const t = await setup(), id = await t.task(place === "chat" ? { originKind: "chat_channel" } : {}); await before(t, id);
      const known = await blocked(t, id, message), all = (await runsOf(id)).length;
      await patch(t, id, { status: "in_progress" }); await settled();
      // The server's own passes, in its order. The second one waits out the grace after the last change, so its clock is ahead.
      const heartbeat = heartbeatService(db), scope = { companyId: t.companyId, issueId: id };
      await heartbeat.reconcileStrandedAssignedIssues(scope);
      const sweep = assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, pacing: createAutomaticFollowUpPacing(), now: () => new Date(Date.now() + 20 * MINUTE) });
      if ((await sweep.listSuspects(scope, null, 1)).length) await sweep.checkIssue(scope);
      await settled();
      const [first] = (await runsOf(id)).slice(all);
      const seen = first && [first.contextSnapshot?.wakeReason, ...(first.retryOfRunId ? [first.retryOfRunId === known[0] ? "the earlier run" : first.retryOfRunId] : [])];
      expect([seen ?? null, (await now(id)).status]).toEqual([next, "in_progress"]);
    }, 60_000);
  });
});
