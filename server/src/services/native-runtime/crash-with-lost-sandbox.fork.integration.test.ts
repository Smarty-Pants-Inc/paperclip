// Fork: the provider crashes while it opens a saved conversation for a person's message, and then the sandbox is gone for good. The files of
// that start can't be saved any more. Nobody has to press anything: the message is answered from the last saves.
// Real queue, PostgreSQL, object store, executor and Runner. The sandbox provider and the model are stand-ins.
import { existsSync } from "node:fs";
import { join } from "node:path";
import { eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { agents, issueComments, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import type { AttentionFeed } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { routeApp } from "../../__tests__/helpers/route-test-harness.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { agentRoutes } from "../../routes/agents.js";
import { attentionRoutes } from "../../routes/attention.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May?";

describeEmbeddedPostgres("a crash at the opening of a conversation, and then its sandbox is gone", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  /** Sandboxes that the provider doesn't have any more. Closing the task ends only those that it still has. */
  const lost = new Set<{ stop: () => Promise<unknown> }>();
  afterEach(async () => {
    for (const box of lost) await box.stop();
    lost.clear();
    await t?.close();
  });

  const saves = async (runId: string) => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId));
  const holds = async () => t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
  const story = async () => JSON.stringify([(await t.runs()).map(run => [run.status, run.errorCode]), (await holds()).map(hold => [hold.cause, hold.status, hold.outcome, hold.ownerType])]);
  const last = async () => (await t.runs()).at(-1)!;

  /** One minute goes by, and the server does its regular work. The sweeps that start a task by themselves are among it. */
  async function minute() {
    await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.heartbeat.resumeQueuedRuns();
    await t.drain();
  }
  async function minutesUntil(done: () => Promise<boolean>, most: number) {
    for (let passed = 0; passed < most && !await done(); passed++) await minute();
  }

  /** Two answered turns, saved and asleep. */
  async function asleep() {
    t = await refusingSandboxTask(fixture);
    resetBacklogContinuationPacingForTests(t.db);
    t.provider.reopenRecordedFolder = true;
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId)); // The cases share a company.
    for (const words of ["Check March.", "Check March again."]) { await t.say(words); expect((await t.drain()).at(-1)!.status).toBe("succeeded"); }
    const good = await last();
    await expect.poll(async () => (await saves(good.id)).some(save => save.status === "current"), { timeout: 60_000 }).toBe(true);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const [[box, sandbox]] = [...t.boxes];
    sandbox.halt();
    return { good, box, gone: () => { sandbox.halt(); lost.add(sandbox); t.boxes.delete(box); t.running.delete(box); } };
  }
  const askedForConversation = () => existsSync(join(t.controller, "..", "model", "held"));

  /** The start for the third message crashes at the opening, and its sandbox is gone. */
  async function crashed(when: "before" | "after") {
    const { good, box, gone } = await asleep(), refuse = t.provider.refuse;
    // Its files are asked for once the model was asked for the conversation. There is no sandbox any more.
    if (when === "before") t.provider.refuse = asked => asked.providerLeaseId === box && asked.direction === "out" && askedForConversation() && (gone(), true);
    await t.holdNextResume();
    await t.say(WORDS);
    await t.drain();
    await expect.poll(async () => (await last()).status, { timeout: 150_000, interval: 500 }).toBe("failed");
    const fallen = await last();
    expect(fallen).toMatchObject({ errorCode: "native_provider_process_crashed", nativeSessionId: good.nativeSessionId });
    if (when === "after") await minutesUntil(async () => (await saves(fallen.id)).length > 0, 10);
    expect((await saves(fallen.id)).length > 0).toBe(when === "after");
    gone();
    t.provider.refuse = refuse;
    expect(await t.heard(WORDS)).toBe(0);
    return fallen;
  }

  boxIt("when the replacement cannot restore the folder, its failure reaches the owner once", async () => {
    const crash = await crashed("after");
    const replies = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
      .filter(comment => comment.authorAgentId === t.agentId).map(comment => comment.id).sort();
    const before = await replies();
    expect(before).toHaveLength(2);
    t.provider.refuse = transfer => transfer.direction === "in";
    // Exhaust the restore retries within the crash's own waiting window. Its later timeout must not be needed.
    await minutesUntil(async () => (await holds()).some(h => h.ownerType === "board" && h.status === "active"), 20);
    const failed = await last();
    expect(failed.id).not.toBe(crash.id);
    expect(failed, await story()).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });

    const app = routeApp(t.db, { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId],
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false }, attentionRoutes);
    const cards = async () => {
      const { body } = await request(app).get(`/api/companies/${t.companyId}/attention?view=all`).expect(200);
      return (body as AttentionFeed).items.map(item => item.subject)
        .filter(subject => subject.id === t.issueId || subject.metadata?.sourceIssueId === t.issueId);
    };
    const shown = await cards();
    expect(shown, await story()).toEqual([expect.objectContaining({ kind: "recovery_action", href: expect.stringContaining(t.issueId),
      title: expect.stringMatching(/saved work.*sandbox.*retry/i) })]);
    for (let again = 0; again < 35; again++) await minute();
    expect(await cards()).toEqual(shown);
    expect((await last()).id).toBe(failed.id);
    expect(await replies()).toEqual(before);
    expect(await t.heard(WORDS)).toBe(0);
  }, 900_000);

  boxIt.each(["before", "after"] as const)("gone %s its files were saved: the message is answered by itself, once", async when => {
    await crashed(when);
    const answered = async () => await t.heard(WORDS) > 0 && (await last()).status === "succeeded";
    await minutesUntil(answered, 45);
    expect(await answered(), await story()).toBe(true);
    const runs = (await t.runs()).length;
    for (let again = 0; again < 35; again++) await minute();
    expect((await t.runs()).length, await story()).toBe(runs);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await holds()).filter(hold => ["active", "escalated"].includes(hold.status)), "nothing is left for a person").toEqual([]);
  }, 600_000);

  boxIt("a person stops the start while it opens the conversation: nothing starts by itself, and their next message is answered", async () => {
    const { gone } = await asleep(), app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    await t.holdNextResume();
    const said = t.say(WORDS);
    await expect.poll(askedForConversation, { timeout: 60_000 }).toBe(true);
    await request(app).post(`/api/heartbeat-runs/${(await last()).id}/cancel`).expect(200);
    await said;
    await t.drain();
    gone();
    const runs = (await t.runs()).length;
    for (let passed = 0; passed < 45; passed++) await minute();
    expect((await t.runs()).length, await story()).toBe(runs);
    await t.say(MORE);
    await minutesUntil(async () => await t.heard(MORE) > 0 && (await last()).status === "succeeded", 30);
    expect(await t.heard(MORE), await story()).toBe(1);
  }, 600_000);

  boxIt("no new start gets into a sandbox either: a person is told, and nothing is answered twice", async () => {
    await crashed("before");
    const runs = (await t.runs()).length;
    t.provider.refuse = asked => asked.direction === "in";
    const told = async () => (await holds()).filter(hold => hold.ownerType === "board" && ["active", "escalated"].includes(hold.status) && hold.nextAction).length > 0;
    await minutesUntil(async () => (await t.runs()).length > runs && await told(), 120);
    expect(await told(), await story()).toBe(true);
    expect(await t.heard(WORDS)).toBe(0);
  }, 900_000);
});
