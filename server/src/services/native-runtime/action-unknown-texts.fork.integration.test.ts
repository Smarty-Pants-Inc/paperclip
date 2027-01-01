// Fork: a sandbox is lost while a turn runs, its files were never saved, and an outside action of the turn has no known result.
// The person reads that the action may or may not have gone through, first while Paperclip goes on by itself.
// Real queue, worker, HTTP route, PostgreSQL, object store, executor and Runner; only the provider (at its plug-in's RPC edge)
// and the model are stand-ins.
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { issues, toolInvocations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const CUT = "Check May.";
const HAPPENED = "Your agent was cut off, and its latest files couldn't be saved. "
  + "An action it had started, for example sending an email, may or may not have gone through. Please check it yourself. ";
const WAIT = HAPPENED + "Your message is saved. Paperclip continues by itself, usually within 15 minutes.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("an action with no known result after a lost sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
    await t.worksInFolder();
  });
  afterEach(async () => { await t?.close(); });

  /** What the task's page is given, over the board's own route. */
  async function page() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(`${fixture.current.runtimeRoot}/test-http`)),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return (await request(app).get(`/api/issues/${t.issueId}`)).body;
  }
  const card = async () => (await page()).executionBlocker?.nextAction as string | undefined;
  /** The server's own regular work, once. */
  async function round() {
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.drain();
  }
  /** A turn that started an email is cut: its sandbox is lost before anything of it was saved. */
  async function cutWithAction(kind: "task" | "chat") {
    if (kind === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" } as never)
      .where(eq(issues.id, t.issueId));
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (kind === "chat") await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.execute(sql`select 1 from native_harness_backups where issue_id = ${t.issueId} and status = 'current'`)).length,
      { timeout: 60_000 }).toBeGreaterThan(0);
    await t.endlessTurns(true);
    const asked = t.say(CUT).then(() => t.drain()).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).filter(turn => turn.endless).length, { timeout: 60_000 }).toBe(1);
    const running = (await t.runs()).at(-1)!;
    await t.db.insert(toolInvocations).values({ companyId: t.companyId, runId: running.id, issueId: t.issueId, agentId: t.agentId,
      toolName: "send_email", riskLevel: "write", status: "timed_out", startedAt: new Date(), completedAt: new Date() } as never);
    t.provider.resume = id => t.boxes.has(id) ? undefined as never : "expired";
    for (const [id, box] of [...t.boxes]) { await box.stop(); t.boxes.delete(id); }
    await asked;
    await t.endlessTurns(false);
  }
  const uncertain = async () => (await t.holds()).some(hold => (hold.evidence as { retainedSourceFallbackCheck?: { reason?: string } })
    .retainedSourceFallbackCheck?.reason === "external_action_uncertain");

  boxIt.each(["task", "chat"] as const)("says in a %s, while Paperclip goes on by itself, that the action may have gone through", async kind => {
    await cutWithAction(kind);
    await expect.poll(async () => { await round(); return uncertain(); }, { timeout: 180_000, interval: 5_000 }).toBe(true);
    expect(await card()).toBe(WAIT);
  }, 600_000);
});
