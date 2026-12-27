import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { TRY_AGAIN_HELD_TASK_IDS, TRY_AGAIN_HELD_TASK_ROWS } from "./helpers/try-again-held-task-rows.js";

const support = await getEmbeddedPostgresTestSupport();
const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g;

/** A board user's Try again (POST /recovery-actions/resolve {restored, todo}) on a task that another hold still
 * keeps. Real embedded PostgreSQL, the real route and the real heartbeat admission; no fakes of our own code. */
describe.skipIf(!support.supported)("Try again on a still-held task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("try-again-retry-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    // Background run executions (setup, release) finish before the database closes.
    await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end();
    await database?.cleanup();
  });

  /** Seeds the captured rows under fresh ids. The run was cancelled by the system after provider work, its
   * retained files were recovered, the no-replay hold keeps the task for a person, and the active hold is
   * the agent's interrupted-session hold. */
  async function seedHeldTask(options: { stopReceipt: boolean; stoppedBy?: "system" | "person"; strandedRunId?: "stopped" | "other" }) {
    const fresh = new Map<string, string>();
    const remap = (text: string) => text.replace(UUID, id => fresh.get(id) ?? (fresh.set(id, randomUUID()), fresh.get(id)!));
    const ids = JSON.parse(remap(JSON.stringify(TRY_AGAIN_HELD_TASK_IDS))) as Record<keyof typeof TRY_AGAIN_HELD_TASK_IDS, string>;
    const rows = JSON.parse(remap(JSON.stringify(TRY_AGAIN_HELD_TASK_ROWS))) as typeof TRY_AGAIN_HELD_TASK_ROWS;
    await db.insert(companies).values({ id: ids.companyId, name: "Try again", defaultResponsibleUserId: "board",
      issuePrefix: `T${ids.companyId.slice(0, 6)}` });
    for (const [table, list] of Object.entries(rows)) {
      await db.execute(sql`insert into ${sql.identifier(table)}
        select * from json_populate_recordset(null::${sql.identifier(table)}, ${JSON.stringify(list)}::json)`);
    }
    // As in production: the stopped run had started, and its finalization ended terminal after one attempt.
    const [started] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ids.runId));
    await db.update(heartbeatRuns).set({ startedAt: new Date(started!.finishedAt!.getTime() - 120_000) })
      .where(eq(heartbeatRuns.id, ids.runId));
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 1 })
      .where(eq(nativeRunFinalizations.runId, ids.runId));
    if (options.stoppedBy === "person") {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ids.runId));
      await db.update(heartbeatRuns).set({ errorCode: "operator_interrupted", resultJson: { ...run!.resultJson,
        operatorInterrupted: true, interruptionSource: "issue_comment_interrupt" } }).where(eq(heartbeatRuns.id, ids.runId));
    }
    if (options.strandedRunId) {
      // A stranded-issue hold as buildStrandedRecoveryActionEvidence writes it: only latestRunId names a run.
      const latestRunId = options.strandedRunId === "stopped" ? ids.runId : randomUUID();
      await db.update(issueRecoveryActions).set({ kind: "stranded_assigned_issue", cause: "stranded_assigned_issue",
        ownerType: "board", ownerAgentId: null, evidence: { sourceIssueId: ids.issueId, previousStatus: "in_progress",
          latestIssueStatus: "blocked", latestRunId, latestRunStatus: "cancelled", latestRunErrorCode: "cancelled",
          retryReason: null, recoveryCause: "stranded_assigned_issue", sourceRunId: null, correctiveRunId: null } })
        .where(eq(issueRecoveryActions.id, ids.holdId));
    }
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, ids.leaseId));
    const cleanup = lease!.metadata!.workspaceRecoveryCleanup as Record<string, unknown>;
    const recordedStopReceipt = cleanup.stopReceipt;
    expect(recordedStopReceipt, "recovery recorded the sandbox stop").toBeDefined();
    if (!options.stopReceipt) await db.update(environmentLeases).set({ metadata: { ...lease!.metadata,
      workspaceRecoveryCleanup: { ...cleanup, stopReceipt: undefined } } }).where(eq(environmentLeases.id, ids.leaseId));
    expect(await getExecutionBlocker(db, ids.companyId, ids.issueId)).toMatchObject({
      nextAction: "Saved work recovered. Send a message to continue." });
    // Nothing continues the stopped run by itself before the person asks.
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.companyId)))
      .filter(row => row.id !== ids.runId)).toEqual([]);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", source: "local_implicit" }; next(); });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const tryAgain = () => request(app).post(`/api/issues/${ids.issueId}/recovery-actions/resolve`)
      .send({ actionId: ids.holdId, outcome: "restored", sourceIssueStatus: "todo" });
    const resolved = await tryAgain();
    expect(resolved.status, JSON.stringify(resolved.body)).toBe(200);
    const read = async () => {
      const wakes = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, ids.companyId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${ids.issueId}`))).filter(wake => wake.requestedByActorType === "user");
      const newRuns = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.companyId)))
        .filter(row => row.id !== ids.runId);
      const seen = JSON.stringify({ wakes: wakes.map(wake => ({ reason: wake.reason, status: wake.status, error: wake.error,
        wait: (wake.payload as Record<string, unknown> | null)?.executionWait })), newRuns: newRuns.length });
      return { wakes, newRuns, seen };
    };
    /** The admitted run executes in the background; wait (bounded) until it ends before the test does. */
    const runsEnded = () => vi.waitFor(async () => {
      const running = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.companyId)))
        .filter(row => row.id !== ids.runId && !["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(row.status));
      expect(running.map(row => row.status)).toEqual([]);
    }, { timeout: 20_000, interval: 100 });
    return { ids, read, recordedStopReceipt, tryAgain, runsEnded };
  }

  it("keeps a board user's Try again on a stopped task with recovered files as that person's request, never a skipped wake", async () => {
    const { ids, read, runsEnded } = await seedHeldTask({ stopReceipt: true });
    // Admission runs after the reply; wait (bounded) until the person's request has settled into a run.
    await vi.waitFor(async () => { const now = await read(); expect(now.newRuns.length, now.seen).toBeGreaterThan(0); },
      { timeout: 10_000, interval: 50 });
    const { wakes, newRuns, seen } = await read();
    // The person's request is never recorded as a skipped wait that nothing promotes.
    expect(wakes.filter(wake => wake.status === "skipped"), seen).toEqual([]);
    // The person's one receipt (and the admission it caused) is bound to exactly that one run.
    const retries = wakes.filter(wake => wake.reason === "task_retry");
    expect(retries.length, seen).toBeGreaterThan(0);
    expect(newRuns, seen).toHaveLength(1);
    expect(new Set(retries.map(wake => wake.runId)), seen).toEqual(new Set([newRuns[0]!.id]));
    const reserved = retries.filter(wake => wake.idempotencyKey === `task-retry:recovery-restore:${ids.holdId}`);
    expect(reserved, seen).toHaveLength(1);
    // The receipt is the person's own Retry of the stopped run: the user who pressed it, from their session.
    expect(reserved[0], seen).toMatchObject({ requestedByActorType: "user", payload: { issueId: ids.issueId,
      taskRetry: { sourceRunId: ids.runId, actorSource: "local_implicit", actorId: reserved[0]!.requestedByActorId } } });
    await runsEnded();
  }, 40_000);

  it("shows a board user's Try again waiting while the stopped sandbox is unconfirmed, then starts it once when the stop is confirmed", async () => {
    const { ids, read, recordedStopReceipt, tryAgain, runsEnded } = await seedHeldTask({ stopReceipt: false });
    // Admission runs after the reply; wait (bounded) until it has recorded the Retry's wait.
    await vi.waitFor(async () => { const now = await read(); expect(now.wakes.some(wake => wake.reason === "task_retry"
      && (wake.payload as Record<string, unknown> | null)?.executionWait), now.seen).toBe(true); }, { timeout: 10_000, interval: 50 });
    const waiting = await read();
    expect(waiting.wakes.filter(wake => wake.status === "skipped"), waiting.seen).toEqual([]);
    const receipt = waiting.wakes.find(wake => wake.reason === "task_retry" && wake.status === "deferred_issue_execution");
    expect(receipt, waiting.seen).toBeDefined();
    expect(waiting.newRuns, waiting.seen).toHaveLength(0);
    // The task says what it waits for and that the request will start by itself.
    const [issueRow] = await db.select().from(issues).where(eq(issues.id, ids.issueId));
    const presentation = await taskInterruptionPresentation(db, issueRow!);
    expect(presentation?.retryWait, JSON.stringify(presentation)).toMatchObject({ reason: "remote_cleanup",
      message: "Retry is waiting for the previous environment to stop. Your message is saved." });
    // Past the presentation's in-flight window (10 s), the task still names what the Retry waits for.
    await db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - 11_000) })
      .where(eq(agentWakeupRequests.id, receipt!.id));
    const older = await taskInterruptionPresentation(db, (await db.select().from(issues).where(eq(issues.id, ids.issueId)))[0]!);
    expect(older, JSON.stringify(older)).toMatchObject({ canRetry: false, retryWait: { reason: "remote_cleanup",
      message: "Retry is waiting for the previous environment to stop. Your message is saved." } });
    // The same Try again again (a double click or a retried request) replays: one receipt, still waiting.
    const replayed = await tryAgain();
    expect(replayed.status, JSON.stringify(replayed.body)).toBe(200);
    const afterReplay = await read();
    expect(afterReplay.wakes.filter(wake => wake.idempotencyKey === `task-retry:recovery-restore:${ids.holdId}`), afterReplay.seen)
      .toHaveLength(1);
    expect(afterReplay.wakes.filter(wake => wake.status === "skipped"), afterReplay.seen).toEqual([]);
    expect(afterReplay.newRuns, afterReplay.seen).toHaveLength(0);
    // The person also sends a message while the Retry waits; it must not become a second run.
    const [comment] = await db.insert(issueComments).values({ companyId: ids.companyId, issueId: ids.issueId,
      authorType: "user", authorUserId: receipt!.requestedByActorId!, body: "Please continue from the saved files." }).returning();
    await heartbeatService(db).wakeup(ids.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: ids.issueId, commentId: comment!.id }, requestedByActorType: "user",
      requestedByActorId: receipt!.requestedByActorId!, contextSnapshot: { issueId: ids.issueId, taskId: ids.issueId,
        wakeReason: "issue_commented", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] } });
    expect((await read()).wakes.filter(wake => wake.reason !== "task_retry").length, (await read()).seen).toBeGreaterThan(0);
    // The stop is confirmed: the same receipt is promoted, once.
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, ids.leaseId));
    const cleanup = lease!.metadata!.workspaceRecoveryCleanup as Record<string, unknown>;
    await db.update(environmentLeases).set({ metadata: { ...lease!.metadata,
      workspaceRecoveryCleanup: { ...cleanup, stopReceipt: recordedStopReceipt } } }).where(eq(environmentLeases.id, ids.leaseId));
    for (let pass = 0; pass < 2; pass += 1) await heartbeatService(db).resumeTaskRetry(ids.companyId, receipt!.id);
    const started = await read();
    expect(started.wakes.filter(wake => wake.status === "skipped"), started.seen).toEqual([]);
    expect(started.newRuns, started.seen).toHaveLength(1);
    // The same receipt was promoted, once, into that run.
    const [promoted] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt!.id));
    expect(promoted?.runId, started.seen).toBe(started.newRuns[0]!.id);
    await runsEnded();
  }, 40_000);

  it("takes a board user's Try again after their own Stop as one explicit Retry, never an automatic redo", async () => {
    // Control: the person stopped the run. Nothing restarted it (checked in the seed); their Try again is their
    // explicit request, and it continues the task once.
    const { ids, read, runsEnded } = await seedHeldTask({ stopReceipt: true, stoppedBy: "person" });
    await vi.waitFor(async () => { const now = await read(); expect(now.newRuns.length, now.seen).toBeGreaterThan(0); },
      { timeout: 10_000, interval: 50 });
    const { wakes, newRuns, seen } = await read();
    expect(wakes.filter(wake => wake.status === "skipped"), seen).toEqual([]);
    expect(newRuns, seen).toHaveLength(1);
    expect(wakes.filter(wake => wake.idempotencyKey === `task-retry:recovery-restore:${ids.holdId}`), seen).toHaveLength(1);
    await runsEnded();
  }, 40_000);
  it("takes a board user's Try again on a stranded hold that names the stopped run only as latestRunId as their Retry", async () => {
    const { ids, read, runsEnded } = await seedHeldTask({ stopReceipt: true, strandedRunId: "stopped" });
    await vi.waitFor(async () => { const now = await read(); expect(now.newRuns.length, now.seen).toBeGreaterThan(0); },
      { timeout: 10_000, interval: 50 });
    const { wakes, newRuns, seen } = await read();
    expect(wakes.filter(wake => wake.status === "skipped"), seen).toEqual([]);
    expect(newRuns, seen).toHaveLength(1);
    const reserved = wakes.filter(wake => wake.idempotencyKey === `task-retry:recovery-restore:${ids.holdId}`);
    expect(reserved, seen).toHaveLength(1);
    expect((reserved[0]!.payload as { taskRetry: { sourceRunId: string } }).taskRetry.sourceRunId, seen).toBe(ids.runId);
    await runsEnded();
  }, 40_000);

  it("keeps the ordinary wake for a stranded hold whose latestRunId is not the run the remaining hold keeps", async () => {
    // Control: the stranded hold names another run, so the remaining hold is not its run's; no Retry is reserved.
    const { ids, read, runsEnded } = await seedHeldTask({ stopReceipt: true, strandedRunId: "other" });
    await vi.waitFor(async () => { const now = await read(); expect(now.wakes.length, now.seen).toBeGreaterThan(0); },
      { timeout: 10_000, interval: 50 });
    const { wakes, seen } = await read();
    expect(wakes.filter(wake => wake.idempotencyKey === `task-retry:recovery-restore:${ids.holdId}`), seen).toEqual([]);
    expect(wakes.some(wake => wake.reason === "execution_reconciliation_required"), seen).toBe(true);
    await runsEnded();
  }, 40_000);
});
