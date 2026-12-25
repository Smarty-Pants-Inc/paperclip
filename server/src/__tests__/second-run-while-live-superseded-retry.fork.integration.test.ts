// A person moves the task on and comments after its native run failed, before that run's own retry is due. The new run
// reaches the workspace gate while the failed one is still its writer. A waiter is not a replacement.
// The state is made by the product itself: real queue, board routes, PostgreSQL, object store, executor and Runner, and two
// servers. The first one ends after its run has failed; the second one gets the comment. Only the provider and the model are
// stand-ins. Each case then starts from its own copy of that database.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { PROCESS_START_REQUESTED } from "../services/native-process-start-events.js";
import express from "express";
import request from "supertest";
import { afterEach, beforeAll, expect } from "vitest";
import { agents, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";

describeEmbeddedPostgres("a second run waiting on a busy workspace whose native writer failed and is due for its own retry", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let own: ReturnType<typeof createDb> | undefined, source: URL, ids: { companyId: string; agentId: string; issueId: string; firstRunId: string; endedWriterId: string };

  beforeAll(async () => {
    if (!boxSupported) return;
    const t = await refusingSandboxTask(fixture);
    try {
      const first = await t.otherServer();
      await t.say("Check March.", {}, first.wakeup);
      const [ended] = await t.runs();
      expect(ended!.status, ended!.error ?? "first turn").toBe("succeeded");

      // The first server's Runner dies in the middle of a turn, and nothing comes out of its sandbox any more.
      await t.holdNextTurn();
      const turn = t.say("Please continue with the report.", {}, first.wakeup).catch(() => undefined);
      await waitForReal(async () => expect(await t.heard("Please continue with the report.")).toBe(1), { timeout: 60_000 });
      t.provider.refuse = ({ direction }) => direction === "out";
      t.provider.answers = () => false;
      for (const box of t.boxes.values()) box.halt();
      await waitForReal(async () => expect((await t.runs()).at(-1)!.status).toBe("failed"), { timeout: 60_000 });
      await turn;
      const writer = (await t.runs()).at(-1)!;
      const [due] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, writer.id));
      expect(due).toMatchObject({ phase: "retryable_failure", attempt: 1, recoveryState: "resuming_session",
        failureDetail: { recoveryMode: "exact_checkpoint_resume" } });
      // Then that server ends too. What it knew of the session is gone with it.
      const gone = new Promise(resolve => first.child.once("exit", resolve));
      first.child.kill("SIGKILL");
      await gone;

      // A person moves the task on, which frees its execution lock, and comments, both through the real routes.
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "local-board" }; next(); });
      app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      expect((await request(app).patch(`/api/issues/${t.issueId}`).send({ status: "todo" })).status).toBe(200);
      const commented = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body: "Now continue with the report." });
      expect(commented.status).toBe(201);
      await waitForReal(async () => {
        expect((await t.drain()).some(r => r.status === "scheduled_retry")).toBe(true);
      }, { timeout: 30_000 });
      await waitForReal(async () => expect(Date.now()).toBeGreaterThan(due!.nextAttemptAt!.getTime()), { timeout: 90_000 });

      ids = { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, firstRunId: writer.id, endedWriterId: ended!.id };
      // A copy needs a database that nobody is connected to.
      source = new URL(fixture.current.temporary.connectionString);
      const admin = createDb(Object.assign(new URL(source), { pathname: "/postgres" }).toString());
      await admin.execute(sql`select pg_terminate_backend(pid) from pg_stat_activity where datname = ${source.pathname.slice(1)}`);
      await admin.execute(sql.raw(`create database second_run_state template "${source.pathname.slice(1)}"`));
      await admin.$client.end({ timeout: 5 });
    } finally { await t.close(); }
  }, 280_000);

  afterEach(async () => { await own?.$client.end({ timeout: 5 }); own = undefined; });

  boxIt.each(["parked", "legacy", "native", "turn.started", PROCESS_START_REQUESTED, "provider work", "unproven", "unrelated retry",
    "legacy success", "transient refused", "transient started", "transient cancelled", "reservation", "checkpoint", "other agent",
    "parked after process start", "waiter after process start", "chain parked once", "chain parked twice", "chain refused",
    "chain unrelated", "chain with process start"])("checks the later attempt before refusing the original retry: %s", async variant => {
    const { companyId, agentId, issueId, firstRunId, endedWriterId } = ids;
    const name = `second_run_${randomUUID().slice(0, 8)}`;
    const admin = createDb(Object.assign(new URL(source), { pathname: "/postgres" }).toString());
    await admin.execute(sql.raw(`create database "${name}" template second_run_state`));
    await admin.$client.end({ timeout: 5 });
    const db = own = createDb(Object.assign(new URL(source), { pathname: `/${name}` }).toString());
    const readRuns = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const runs = await readRuns();
    const waiting = runs.find(run => run.status === "scheduled_retry")!;
    const waiter = runs.find(run => run.errorCode === "workspace_busy")!;
    expect(waiter).toMatchObject({ status: "cancelled", resultJson: { workspaceBusy: { holderRunId: firstRunId },
      executionRecovery: { kind: "workspace_wait", providerWorkStarted: false } } });
    expect(waiting).toMatchObject({ scheduledRetryReason: "workspace_busy", retryOfRunId: waiter.id, startedAt: null });
    expect(runs.find(run => run.id === firstRunId)?.status).toBe("failed");
    const failedAt = new Date();
    const claim = () => claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [firstRunId] });
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    if (variant.startsWith("chain ")) {
      // The workspace retry and up to two transient successors are each
      // refused before dispatch. Check either transient while it still owns the lock.
      const chain = [waiting.id, randomUUID(), randomUUID()];
      const parked = variant !== "chain refused";
      const length = variant === "chain parked once" ? 2 : 3;
      for (let index = 0; index < length; index++) {
        const id = chain[index]!;
        const parent = index === 2 && variant === "chain unrelated" ? endedWriterId : chain[index - 1];
        if (index) await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, status: "scheduled_retry",
          retryOfRunId: parent, scheduledRetryReason: "transient_failure", scheduledRetryAttempt: index,
          invocationSource: "automation", contextSnapshot: { issueId, wakeReason: "transient_failure_retry" } });
        if (!parked || index < length - 1) await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(),
          errorCode: "execution_reconciliation_required" }).where(eq(heartbeatRuns.id, id));
      }
      const owner = parked ? chain[length - 1]! : null;
      await db.update(issues).set({ executionRunId: owner }).where(eq(issues.id, issueId));
      if (variant === "chain with process start") await db.insert(heartbeatRunEvents).values({ companyId, agentId,
        runId: chain[1]!, seq: 99, eventType: PROCESS_START_REQUESTED });
      if (variant.startsWith("chain parked")) {
        expect(await claim()).toMatchObject([{ kind: "blocked", reason: "issue_execution_lock_changed" }]);
        expect((await task()).executionRunId).toBe(owner);
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), errorCode: "execution_reconciliation_required" })
          .where(eq(heartbeatRuns.id, owner!));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      }
    } else if (variant.endsWith("after process start")) {
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: variant.startsWith("parked") ? waiting.id : waiter.id,
        seq: 99, eventType: PROCESS_START_REQUESTED });
    } else if (variant === "unrelated retry") {
      await db.update(heartbeatRuns).set({ retryOfRunId: endedWriterId }).where(eq(heartbeatRuns.id, waiting.id));
    } else {
      if (variant === "parked") {
        // A scheduled waiter still owns its lock. Don't take it or terminalize the writer.
        expect(await claim()).toMatchObject([{ kind: "blocked", reason: "issue_execution_lock_changed" }]);
        expect((await task()).executionRunId).toBe(waiting.id);
        expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, firstRunId)))[0])
          .toMatchObject({ phase: "retryable_failure", attempt: 1 });
      }
      // Match a later dispatch refusal and release, when the retry can reclaim the free lock.
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: failedAt, errorCode: "execution_reconciliation_required" })
        .where(eq(heartbeatRuns.id, waiting.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
      if (variant === "legacy success") {
        await db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null, resultJson: null }).where(eq(heartbeatRuns.id, waiter.id));
      } else if (variant !== "parked" && variant !== "legacy") {
        // The same gate after native selection rather than before it.
        await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, runtimeModeResolvedAt: waiter.startedAt,
          ...(variant === "unproven" ? { resultJson: sql`${heartbeatRuns.resultJson} - 'executionRecovery'` }
            : variant === "provider work" ? { resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{executionRecovery,providerWorkStarted}', 'true')` } : {})
        }).where(eq(heartbeatRuns.id, waiter.id));
        if (variant.startsWith("transient")) await db.insert(heartbeatRuns).values({ companyId, agentId, issueId,
          status: "cancelled", retryOfRunId: waiting.id, invocationSource: "automation", scheduledRetryReason: "transient_failure",
          contextSnapshot: { issueId, wakeReason: "transient_failure_retry" }, finishedAt: failedAt,
          startedAt: variant === "transient started" ? failedAt : null,
          errorCode: variant === "transient cancelled" ? "cancelled" : "execution_reconciliation_required" });
        if (variant === "other agent") {
          const [other] = await db.insert(agents).values({ companyId, name: "Other", adapterType: "paperclip_runner" }).returning();
          await db.update(heartbeatRuns).set({ agentId: other!.id }).where(eq(heartbeatRuns.id, waiter.id));
        }
        if (variant === "checkpoint") await db.update(heartbeatRuns).set({ runnerProfileJson: { sessionCheckpoint: { activeTurnId: randomUUID() } } })
          .where(eq(heartbeatRuns.id, waiter.id));
        if (variant === "reservation") await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted": true}'::jsonb` })
          .where(eq(heartbeatRuns.id, waiter.id));
        if (variant === "turn.started" || variant === PROCESS_START_REQUESTED) await db.insert(heartbeatRunEvents).values({
          companyId, agentId, runId: waiter.id, seq: 99, eventType: variant,
        });
      }
    }
    if (!["parked", "native", "legacy", "transient refused", "chain parked once", "chain parked twice", "chain refused"].includes(variant)) {
      expect(await claim()).toMatchObject([{ kind: "blocked", reason: "native_retry_source_superseded" }]);
      return;
    }
    expect(await claim()).toMatchObject([{ kind: "reattach_remote_runner", runId: firstRunId }]);
    expect((await task()).executionRunId).toBe(firstRunId);
    expect((await claim()).some(d => d.kind === "reattach_remote_runner")).toBe(false);
    expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, firstRunId),
      eq(heartbeatRunEvents.eventType, "native.recovery.execution_reclaimed")))).toHaveLength(1);
    expect((await readRuns()).filter(r => r.status === "running").map(r => r.id)).toEqual([firstRunId]);
  }, 120_000);
});
