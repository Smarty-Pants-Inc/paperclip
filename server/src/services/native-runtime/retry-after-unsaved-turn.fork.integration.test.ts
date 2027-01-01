// Fork: a turn worked and ended, but its files never left its computer, and the next start then falls while its own computer is set up.
// One Retry, or one more message, answers: in the task's folder, from its last save, in a new conversation, and the person is told.
import { randomUUID } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, environments, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const LOST = "The second turn, never saved.", WORDS = "Check April too.", MORE = "And May, please.";

describeEmbeddedPostgres("a turn whose files never left its computer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    // This server shares its work with others, as in production.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
  });
  afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });
  const ended = async () => {
    await expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);
    return (await t.runs()).at(-1)!;
  };
  const seen = async () => JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error?.slice(0, 160)]), null, 1);
  const due = () => t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
    .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);

  /** The server's own periodic work, minutes later. */
  async function pass(minutes: number) {
    await advanceStoredTime(t.db, minutes * 60_000, { betweenStarts: true });
    await due();
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    return ended();
  }
  async function press() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const failed = (await t.runs()).findLast(run => run.status === "failed")!;
    const answer = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
  }

  /** The first turn is saved. The second one's files never leave its computer, and the start after it falls while its own computer is set up.
   * `settings`: somebody changes the environment in between. `noStop`: nobody confirms that the fallen start's computer has stopped. */
  async function untilNextStartFell(other: { settings?: boolean; noStop?: boolean } = {}) {
    await t.worksInFolder();
    await t.wake();
    const first = await ended();
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    const [old] = [...t.boxes.keys()], refuses = { transfers: true, setup: false }; let fell: string | undefined;
    const manager = t.pluginWorkerManager as unknown as { call(plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]): Promise<unknown> }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (refuses.transfers && (params.lease?.providerLeaseId ?? params.providerLeaseId) === old && /^environmentSync(In|Out)$/.test(method)) throw new JsonRpcCallError({ code: -32000, message: "The transfer was refused" });
      const box = params.lease?.providerLeaseId ?? params.providerLeaseId;
      if (other.noStop && box && box === fell && /Stop|Destroy|Release/.test(method)) throw new JsonRpcCallError({ code: -32000, message: "The provider did not answer in time" });
      if (refuses.setup && method === "environmentExecute" && params.args?.[1] === "exec sh -s" && box !== old) fell = box;
      if (refuses.setup && method === "environmentExecute" && params.args?.[1] === "exec sh -s") throw new JsonRpcCallError({ code: -32000, message: "The command was refused" });
      // A real provider stops the box when it is released.
      return call(plugin, method === "environmentReleaseLease" ? "environmentStopLease" : method, params, ...rest);
    };
    await t.say(LOST);
    await ended();
    for (let n = 0; n < 10 && !(await t.runs()).some(run => run.errorCode === "native_workspace_sync_out_retry_exhausted"); n++) {
      await due(); await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await t.heartbeat.drainActiveRunExecutions();
    }
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    refuses.setup = true;
    if (other.settings) await t.db.update(environments).set({ description: "Changed by a person", updatedAt: new Date() }).where(eq(environments.id, t.environmentId));
    await t.say(WORDS);
    await ended();
    for (let n = 0; n < 24 && (await t.runs()).length < 3; n++) await pass(3);
    expect(await t.runs(), "the next start fell").not.toHaveLength(2);
    expect(await t.heard(WORDS)).toBe(0);
    refuses.setup = false;
    return first;
  }

  // Right after that start fell, its folder is still being let go. The next one waits for that and goes on by itself: nobody presses twice.
  boxIt.each([[false, "Retry"], [true, "Retry"], [false, "a message"], [true, "a message"]] as const)(
  "is left behind, and the task goes on after its next start fell (chat: %s, %s)", async (chat, how) => {
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    const first = await untilNextStartFell();
    if (how === "Retry") await press(); else await t.say(MORE);
    await new Promise(resolve => setTimeout(resolve, 500));
    await ended();
    for (let n = 0; n < 24 && !(await t.heard(WORDS) && (how === "Retry" || await t.heard(MORE))); n++) await pass(3);
    const answer = (await t.runs()).at(-1)!, runs = await seen();
    expect(answer.status, runs).toBe("succeeded");
    expect(await t.heard(WORDS), runs).toBe(1);
    expect(await t.heard(MORE), runs).toBe(how === "Retry" ? 0 : 1);
    expect(answer.nativeSessionId, "the turn that was never saved is missing in the old conversation").not.toBe(first.nativeSessionId);
    expect(answer.contextSnapshot?.executionWorkspaceId, "the task's own folder").toBe(first.contextSnapshot?.executionWorkspaceId);
    const box = [...t.boxes.values()].at(-1)!, ledger = (await readdir(box.outside("/box"), { recursive: true })).find(name => name.endsWith("ledger.txt"));
    expect((await readFile(join(box.outside("/box"), ledger!), "utf8")).split("\n").filter(Boolean), "the first turn's line from the last save, and this turn's").toHaveLength(2);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.authorType === "system" && comment.body.startsWith("New session"))).toHaveLength(1);
  }, 400_000);

  // Such a start notes that the settings have changed. That note is no work on the files, so the folder is free at once.
  boxIt.each([[false], [true]] as const)("answers both messages in one turn when the settings had changed and nobody confirms the stop (chat: %s)", async chat => {
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    await untilNextStartFell({ settings: true, noStop: true });
    await t.say(MORE);
    await new Promise(resolve => setTimeout(resolve, 500));
    await ended();
    for (let n = 0; n < 5 && !await t.heard(MORE); n++) await pass(1);
    const last = (await t.runs()).at(-1)!, runs = await seen(), written = await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    expect(last.status, runs).toBe("succeeded");
    expect(queuedCommentIdsFromRunContext(last.contextSnapshot).map(id => written.find(comment => comment.id === id)?.body), runs).toEqual([WORDS, MORE]);
    expect([await t.heard(WORDS), await t.heard(MORE)], runs).toEqual([1, 1]);
  }, 400_000);
});
