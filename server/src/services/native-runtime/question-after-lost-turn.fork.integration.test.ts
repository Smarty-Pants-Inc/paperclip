// A person writes a comment and the turn is lost with its sandbox. The person's Retry or the server's recovery goes on with
// it, and the agent then ends its turn by asking. PostgreSQL, object storage, queue, recovery, routes, workers and Runner
// are the product; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, statusDecisions, toolInvocations } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const guard = { timeout: 240_000, interval: 50 };
const question = "I can't tell whether the mail went out. Shall I send it again?";
type Run = typeof heartbeatRuns.$inferSelect;

describeEmbeddedPostgres("the agent's question after a lost turn", () => {
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let app: express.Express;
  /** Delivers a recovery's wake: this server's own, or that of another server which then runs the turn. */
  let wakeup: Parameters<typeof deliverReconciledExecutions>[1];
  beforeEach(async () => {
    const prior = t?.agentId;
    t = await refusingSandboxTask(fixture);
    // Background recovery sweeps the shared database. A previous case must not start in this case's provider.
    if (prior) await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, prior));
    t.provider.reopenRecordedFolder = true;
    wakeup = t.heartbeat.wakeup;
    app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, getStorageService(), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
  });

  const url = () => `/api/issues/${t.issueId}`;
  const retry = async () => request(app).post(`${url()}/retry`).send({ observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
  const run = async (id: string) => (await t.runs()).find(row => row.id === id)!;
  const isUnread = async () => (await request(app).get(`/api/companies/${t.companyId}/issues`).query({ touchedByUserId: "me" }).expect(200))
    .body.find((row: { id: string }) => row.id === t.issueId)?.isUnreadForMe;

  // The same periodic work as the server's.
  async function tick() {
    await t.drain();
    // A run records the time of the message it got. So the stored time moves only while none is at work.
    if (!(await t.runs()).some(row => ["queued", "running"].includes(row.status))) await advanceStoredTimeBesideWork(t.db, 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(and(eq(nativeRunFinalizations.issueId, t.issueId), eq(nativeRunFinalizations.phase, "retryable_failure")));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, wakeup);
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.drain();
  }

  /** The sandbox stops, and the provider no longer knows it. */
  async function loseSandbox() {
    await [...t.boxes.values()].at(-1)!.stop();
    t.boxes.clear();
  }

  /** The person's comment reaches the model, and the turn is lost with its sandbox. An open action leaves the rest to the
   * person's Retry; otherwise the server recovers by itself. `unheard`: the server has not heard that the turn began. */
  async function loseTurn({ goesOn, stopped = false, unheard = false }: { goesOn: "Retry" | "recovery"; stopped?: boolean; unheard?: boolean }) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const before = (await t.turns()).length;
    await (unheard ? t.holdNextTurn() : t.endlessTurns(true));
    const asked = t.say("Check May.").then(() => t.drain());
    await expect.poll(async () => (await t.turns()).length, guard).toBe(before + 1);
    const { id } = (await t.runs()).at(-1)!;
    const began = async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, id)))
      .some(event => ["turn.started", "turn.accepted"].includes(event.type));
    if (!unheard) await expect.poll(began, guard).toBe(true);
    // The person presses Stop, and then the sandbox goes too: this model never says that its turn ended.
    const stop = stopped ? t.heartbeat.cancelRun(id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }) : null;
    if (goesOn === "Retry" && !stopped) await t.db.insert(toolInvocations).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId,
      runId: id, toolName: "send_email", riskLevel: "write", status: "timed_out", argumentsHash: "x", startedAt: new Date(), completedAt: new Date() });
    await loseSandbox();
    await stop;
    await asked;
    await t.endlessTurns(false);
    if (unheard) expect(await began()).toBe(false);
    if (goesOn === "recovery") return;
    if (!stopped) await expect.poll(async () => {
      await tick();
      return (await t.holds()).some(hold => (hold.evidence.retainedSourceFallbackCheck as { reason?: string })?.reason === "external_action_uncertain");
    }, guard).toBe(true);
    expect((await retry()).status).toBe(202);
  }

  /** While the server's periodic work goes on, the next turn begins and ends by asking. */
  async function asks({ during, afterwards }: { during?: (current: Run) => Promise<unknown>; afterwards?: () => Promise<unknown> } = {}) {
    const answer = t.asks(), before = (await t.turns()).length;
    let over = false, open = false;
    const work = (async () => { while (!over) await tick(); })();
    try {
      await expect.poll(async () => (await t.turns()).length, guard).toBe(before + 1);
      open = true;
      const asking = (await t.runs()).find(row => row.status === "running")!;
      // The person has seen everything up to here.
      await request(app).post(`${url()}/read`).send({}).expect(200);
      await during?.(asking);
      open = false;
      await answer({ summary: question });
      await afterwards?.();
      await expect.poll(async () => (await run(asking.id)).finishedAt, guard).not.toBeNull();
      return asking.id;
    } finally {
      if (open) await answer({ summary: question });
      over = true;
      await work;
    }
  }

  /** The person sees the question once, the task waits for the person, and nothing goes on by itself. */
  async function expectAskedOnce(runId: string) {
    const count = (await t.runs()).length;
    for (let n = 0; n < 3; n++) await tick();
    expect(await t.runs(), "no run was started").toHaveLength(count);
    expect(await t.db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .toMatchObject([{ reasonCode: "response_wake_waiting_for_input", toStatus: "in_progress", applicationState: "applied" }]);
    const comments: (typeof issueComments.$inferSelect)[] = (await request(app).get(`${url()}/comments`).expect(200)).body;
    expect(comments.filter(comment => comment.body === question)).toMatchObject([{ createdByRunId: runId, authorAgentId: t.agentId }]);
    expect(await isUnread(), "marked as unread for the person").toBe(true);
  }

  boxIt.each([
    { lost: "before the server heard that it began", unheard: true },
    { lost: "while it worked" },
    { lost: "after the person's Stop", stopped: true },
  ])("is saved once after the person's Retry of a turn that was lost $lost", async ({ unheard, stopped }) => {
    await loseTurn({ goesOn: "Retry", unheard, stopped });
    await expectAskedOnce(await asks());
  }, 900_000);

  boxIt("is saved once when the person presses Retry once more while the retried turn is open", async () => {
    await loseTurn({ goesOn: "Retry" });
    await expectAskedOnce(await asks({ during: async current => {
      expect((await request(app).post(`${url()}/retry`).send({ observedRunId: current.id, idempotencyKey: randomUUID() })).status).toBeLessThan(500);
    } }));
  }, 900_000);

  boxIt("is saved once by the recovery after the person's Retry was lost too", async () => {
    await loseTurn({ goesOn: "Retry" });
    const before = (await t.turns()).length;
    await t.endlessTurns(true);
    let over = false;
    const work = (async () => { while (!over) await tick(); })();
    await expect.poll(async () => (await t.turns()).length, guard).toBe(before + 1);
    await t.endlessTurns(false);
    await loseSandbox();
    over = true;
    await work;
    await expectAskedOnce(await asks());
  }, 900_000);

  boxIt("is saved once when the server is killed right after saving it", async () => {
    const control = await mkdtemp(join(tmpdir(), "crash-"));
    vi.stubEnv("PAPERCLIP_CRASH_POINT_CONTROL", join(control, "arm"));
    vi.stubEnv("PAPERCLIP_CRASH_POINT_RECEIPT", join(control, "hit"));
    try {
      const other = await t.otherServer();
      wakeup = async (agentId, options) => {
        const known = new Set((await t.runs()).map(row => row.id));
        void other.wakeup(agentId, options).catch(() => undefined);
        // This server must not take the queued run first.
        const started = async () => (await t.runs()).find(row => !known.has(row.id) && row.status !== "queued");
        await expect.poll(started, guard).toBeTruthy();
        return (await started())!;
      };
      await loseTurn({ goesOn: "recovery" });
      const runId = await asks({
        during: () => writeFile(join(control, "arm"), `now native.finalize.after_decision_before_projection pid=${other.child.pid}`),
        // The server that is left looks after the runs of the one that is gone.
        afterwards: async () => {
          await expect.poll(() => other.child.signalCode, guard).toBe("SIGKILL");
          await t.heartbeat.recoverNativeRunsAfterRestart();
        },
      });
      expect(await readFile(join(control, "hit"), "utf8")).toContain("native.finalize.after_decision_before_projection");
      await expectAskedOnce(runId);
    } finally { await rm(control, { recursive: true, force: true }); }
  }, 900_000);
});
