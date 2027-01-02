import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, issueThreadInteractions, provisionProcessWorkClaims } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { terminalizeLegacyExecution } from "../services/legacy-execution-recovery.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { idleWorkSnapshot } from "../services/task-admission.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// What the agent does in each turn: wait until it may end, and leave a comment on the task, but no outcome.
const AGENT = `const [url, gate] = process.argv.slice(1), sql = require("postgres")(url), run = process.env.PAPERCLIP_RUN_ID;
  (async () => {
    while (!require("fs").existsSync(gate)) await new Promise((next) => setTimeout(next, 50));
    await sql\`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, created_by_run_id, body)
      select company_id, issue_id, 'agent', agent_id, id, 'Still at it.' from heartbeat_runs where id = \${run}\`;
    await sql.end();
  })()`;

const support = await getEmbeddedPostgresTestSupport();

// Fork. A run that the server plans for later holds its task. When it comes due and is refused instead, nothing of that task
// runs any more, so what waited behind it starts now, unless the person has closed the task meanwhile.
// Real PostgreSQL, board routes, heartbeat service, delivery worker and process adapter, as on a server that shares its work with others.
(support.supported ? describe : describe.skip)("a wake saved behind a planned run that is refused when it comes due (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>, files: string;
  let heartbeat: ReturnType<typeof heartbeatService>, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, savedWork: ReturnType<typeof createDeliveryWorkCoordinator>;
  let stopSharing: () => Promise<void>, starts: ReturnType<typeof createRunStartHandover>;
  const errors: unknown[] = [], gates: string[] = [];

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    database = await startEmbeddedPostgresTestDatabase("saved-wake-refused-retry-");
    db = createDb(database.connectionString);
    files = await mkdtemp(join(tmpdir(), "saved-wake-refused-retry-"));
    await provisionProcessWorkClaims(db);
    const worker = (crossProcessQueues: boolean) => createDeliveryWorkCoordinator({ owner: db, crossProcessQueues, canRun: () => true, canReconcile: () => true, onError: (error) => errors.push(error) });
    coordinator = worker(true);
    savedWork = worker(false); // Only looks at saved input, so that a case can ask it when it looks next.
    stopSharing = await startCrossProcessWork(db, database.connectionString, () => true);
    starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts);
    await starts.ready;
    await starts.begin();
    heartbeat = heartbeatService(db);
    await heartbeat.registerQueuedRunDispatchWork(coordinator, () => true).ready;
    await heartbeat.registerDeferredReceiptWork(savedWork, () => true).ready;
  }, 60_000);
  afterEach(async () => { for (const gate of gates.splice(0)) await writeFile(gate, ""); await heartbeat.drainActiveRunExecutions(); errors.length = 0; });
  afterAll(async () => {
    await starts?.stop(); registerRunStartHandover(null); await savedWork?.stop(); await coordinator?.stop(); await stopSharing?.(); await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 }); await database?.cleanup(); await rm(files, { recursive: true, force: true }); vi.unstubAllEnvs();
  }, 30_000);

  /** The agent's turns on an open task leave no outcome, so the server plans a repair for later. `gated`: the first turn goes on until `end()`. */
  async function task(options: { gated?: boolean } = {}) {
    const companyId = randomUUID(), person = randomUUID(), issueId = randomUUID(), gate = join(files, issueId);
    await db.insert(authUsers).values({ id: person, name: "Ann", email: `${person}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Office", issuePrefix: `S${companyId.slice(0, 6)}`, defaultResponsibleUserId: person, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    if (options.gated) gates.push(gate);
    else await writeFile(gate, "");
    const [agent] = await db.insert(agents).values({ companyId, name: "First", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", AGENT, database.connectionString, gate], cwd: fileURLToPath(new URL("../../../packages/db/", import.meta.url)) },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
    const agentId = agent!.id;
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(heartbeatRuns.createdAt);
    const plannedRun = async () => (await runs()).find((run) => run.status === "scheduled_retry" && run.scheduledRetryReason === "issue_disposition_repair");
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    if (options.gated) await expect.poll(async () => (await runs()).map((run) => run.status), { timeout: 20_000 }).toEqual(["running"]);
    else await expect.poll(async () => Boolean(await plannedRun()), { timeout: 30_000, message: "the server plans a repair for later" }).toBe(true);
    const planned = (await plannedRun())?.id ?? "";

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId] }; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(files)), {}));
    app.use(errorHandler);
    const call = async (method: "post" | "patch", path: string, body: Record<string, unknown>) => {
      const res = await request(app)[method](`/api/issues/${issueId}${path}`).send(body);
      expect([200, 201], JSON.stringify(res.body)).toContain(res.status);
      return res.body as { id: string };
    };
    const waiting = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    return {
      companyId, issueId, planned, agentId, runs, waiting,
      async end() {
        await writeFile(gate, "");
        await expect.poll(async () => (await runs())[0]!.status, { timeout: 20_000 }).toBe("succeeded");
        await heartbeat.drainActiveRunExecutions();
      },
      /** The person answers a card of the agent's. The answer waits behind the planned run. */
      async answer() {
        const card = randomUUID(), already = (await waiting()).length;
        await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId, kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: agentId,
          payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", options: [{ id: "march", label: "March" }] }] } });
        await call("post", `/interactions/${card}/respond`, { answers: [{ questionId: "month", optionIds: ["march"] }] });
        await expect.poll(async () => (await waiting()).length, { timeout: 10_000 }).toBe(already + 1);
        return card;
      },
      message: async () => (await call("post", "/comments", { body: "Check April too." })).id,
      set: (status: string) => call("patch", "", { status, ...(status === "blocked" ? { unblockDescriptor: { owner: "board", action: "Wait for the books." } } : {}) }),
      status: async () => (await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId)))[0]!.status,
      /** The planned run comes due and is refused. */
      async refuse() {
        await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.id, planned), eq(heartbeatRuns.status, "scheduled_retry")));
        // Repairs of the other cases' tasks can come due here, too.
        expect((await heartbeat.promoteDueScheduledRetries()).runIds).not.toContain(planned);
        expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, planned)))[0]).toMatchObject({ status: "cancelled", errorCode: "issue_disposition_repair_superseded", startedAt: null });
      },
      /** What the server does with saved input at intervals: each by its number, as its own worker does, and then all that waits. */
      async look() {
        for (const wake of await waiting()) await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id });
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await heartbeat.drainActiveRunExecutions();
      },
      /** The turns that started for this answer or message: each run that was made out of the request that carries it. */
      async runsWith(inputId: string) {
        const requests = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)))
          .filter((wake) => wake.payload?.interactionId === inputId || wake.payload?.commentId === inputId).map((wake) => wake.id);
        return (await runs()).filter((run) => requests.includes(run.wakeupRequestId ?? "") && run.status !== "cancelled").map((run) => run.status);
      },
    };
  }

  it("starts the run for a person's answer as soon as the planned run is refused", async () => {
    const t = await task(), card = await t.answer();
    await t.refuse();
    await expect.poll(() => t.runsWith(card), { timeout: 20_000 }).toEqual(["succeeded"]);
    await t.look();
    expect(await t.runsWith(card)).toEqual(["succeeded"]);
    expect(errors).toEqual([]);
  }, 60_000);

  it("does so too when the worker has just looked at the answer", async () => {
    const t = await task(), card = await t.answer();
    // Its next look is at least 15 seconds away, so only the refusal itself can bring the answer forward.
    await expect.poll(() => idleWorkSnapshot().active === 0 && (savedWork.nextWakeAt() ?? Infinity) > Date.now() + 15_000, { timeout: 60_000, interval: 20 }).toBe(true);
    await t.refuse();
    await expect.poll(() => t.runsWith(card), { timeout: 12_000 }).toEqual(["succeeded"]);
    expect(errors).toEqual([]);
  }, 120_000);

  it("leaves the task Done when the person closed it after the answer, and still hears what the person writes later", async () => {
    const t = await task(), card = await t.answer();
    await t.set("done");
    await t.refuse();
    await t.look();
    await t.look();
    expect([await t.status(), await t.runsWith(card)]).toEqual(["done", []]);
    const later = await t.message();
    await expect.poll(() => t.runsWith(later), { timeout: 20_000 }).toEqual(["succeeded"]);
    expect(errors).toEqual([]);
  }, 60_000);

  it("starts the answer's run once when the person closed the task and opened it again", async () => {
    const t = await task(), card = await t.answer();
    await t.set("done");
    await t.set("in_progress");
    await t.refuse();
    await t.look();
    await expect.poll(() => t.runsWith(card), { timeout: 20_000 }).toEqual(["succeeded"]);
    expect(errors).toEqual([]);
  }, 60_000);

  it.each(["cancelled", "blocked"])("starts nothing when the person set the task to %s after the answer", async (status) => {
    const t = await task(), card = await t.answer();
    await t.set(status);
    await t.refuse();
    await t.look();
    expect([await t.status(), await t.runsWith(card)]).toEqual([status, []]);
    expect(errors).toEqual([]);
  }, 60_000);

  it.each([[false, ["succeeded"]], [true, []]] as const)("gives the agent an answer that it had not read when it closed the task itself (the person then says Done too: %s)", async (personToo, expected) => {
    const t = await task(), card = await t.answer();
    await issueService(db).update(t.issueId, { status: "done", actorAgentId: t.agentId });
    if (personToo) await t.set("done");
    await t.refuse();
    await t.look();
    await expect.poll(() => t.runsWith(card), { timeout: 20_000 }).toEqual(expected);
    if (personToo) expect(await t.status()).toBe("done");
    expect(errors).toEqual([]);
  }, 60_000);

  it.each([[false, ["succeeded"]], [true, []]] as const)("gives the agent a message and an answer that came during its turn once (the person then says Done: %s)", async (done, expected) => {
    const t = await task({ gated: true }), message = await t.message();
    await expect.poll(async () => (await t.waiting()).length, { timeout: 10_000 }).toBe(1);
    const card = await t.answer();
    if (done) await t.set("done");
    await t.end();
    await t.look();
    await t.look();
    await expect.poll(async () => [await t.runsWith(message), await t.runsWith(card)], { timeout: 20_000 }).toEqual([expected, expected]);
    if (done) expect(await t.status()).toBe("done");
    expect(errors).toEqual([]);
  }, 60_000);

  it("starts one run for each of two answers when two servers look at once", async () => {
    const t = await task(), cards = [await t.answer(), await t.answer()], other = heartbeatService(createDb(database.connectionString));
    await Promise.all([t.refuse(), other.promoteDueScheduledRetries().catch(() => undefined)]);
    for (let i = 0; i < 3; i++) await Promise.all([t.look(), other.resumeDeferredExecutionReceipts({ companyId: t.companyId }).then(() => other.drainActiveRunExecutions())]);
    await expect.poll(async () => [await t.runsWith(cards[0]!), await t.runsWith(cards[1]!)], { timeout: 20_000 }).toEqual([["succeeded"], ["succeeded"]]);
    expect(errors).toEqual([]);
  }, 60_000);

  it("still holds the answer when an earlier turn was interrupted and nobody knows how far it got", async () => {
    const t = await task(), card = await t.answer();
    // Settle it through the same path as a server that lost its worker.
    const [earlier] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, invocationSource: "on_demand", status: "running",
      startedAt: new Date(), contextSnapshot: { issueId: t.issueId, taskId: t.issueId } }).returning();
    await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: earlier!.id, seq: 1, eventType: "turn.started" });
    await terminalizeLegacyExecution({ db, run: earlier!, status: "interrupted", reconcileIfNeeded: true, patch: { errorCode: "process_lost", finishedAt: new Date() } });
    await t.refuse();
    await t.look();
    expect([await t.runsWith(card), (await t.waiting()).length]).toEqual([[], 1]);
    expect(await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.status, "active")))).toHaveLength(1);
    expect(errors).toEqual([]);
  }, 60_000);

  it.each([
    ["no turn before it", { retryOfRunId: null }, null],
    ["a mark that its first turn was sent", { resultJson: { firstTurnDispatchCommitted: true } }, null],
    ["a mark of finished work", null, "item.completed"],
  ] as const)("still holds the answer when the refused run has %s", async (_what, patch, eventType) => {
    const t = await task(), card = await t.answer();
    if (patch) await db.update(heartbeatRuns).set(patch).where(eq(heartbeatRuns.id, t.planned));
    if (eventType) await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: t.planned, seq: 900, eventType });
    await t.refuse();
    await t.look();
    expect([await t.runsWith(card), (await t.waiting()).length]).toEqual([[], 1]);
    expect(errors).toEqual([]);
  }, 60_000);
});
