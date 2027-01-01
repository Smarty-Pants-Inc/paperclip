// Fork: another person's message goes on in the task's own folder, in a conversation of its own. A start failed before its first
// turn and its save was given up; the message comes while that start's successor waits, or while the files are still checked.
// Real queue, file worker, PostgreSQL, executor and Runner. Only the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issues, issueThreadInteractions, nativeHarnessBackups, runIdentityContexts } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;
type Run = typeof heartbeatRuns.$inferSelect;
const HERS = "Check April too.", HIS = "Only May, please.";

describeEmbeddedPostgres("another person's message after a start that failed before its turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, him: string;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    him = randomUUID();
    await t.db.insert(authUsers).values({ id: him, name: "Colleague", email: `${him}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: him, principalType: "user", status: "active", membershipRole: "owner" });
  });
  afterEach(async () => { resetProcessRunAdmissionForTests(); await t?.close(); });

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const outside = (run: Run) => { const { providerLeaseId, remoteCwd } = folder(run); return t.boxes.get(providerLeaseId)!.outside(remoteCwd); };
  const ids = (run: Run) => (run.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds ?? [];
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} for=${run.responsibleUserId} session=${run.nativeSessionId} messages=${ids(run).length} ${JSON.stringify(run.runnerProfileJson?.remoteWorkspace ?? null)}`).join("\n");

  async function writes(person: string, body: string, context: Record<string, unknown> = {}) {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...context } });
    return comment!.id;
  }

  /** Two finished turns. The first one left a file in the task's folder. */
  async function twoTurns() {
    await writes(t.owner, "Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await writeFile(join(outside(first), "month.txt"), "march 41");
    await writes(t.owner, "Check it again.");
    const saved = (await t.drain())[1]!;
    expect(saved.status, saved.error ?? "second turn").toBe("succeeded");
    await expect.poll(async () => t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.status, "current")),
      { timeout: 30_000 }).toContainEqual({ runId: saved.id });
    return saved;
  }

  /** One upload of the next start is refused before its first turn. */
  function refuseOneStart() {
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
  }

  /** Her start falls in its preparation, her next try waits, somebody writes or not, and that try's upload is refused.
   * The server then saves the files by itself. It gives them up when no record says that her first start never had a turn. */
  async function herTryFallsToo(writer: string | null, files: "saved" | "given up") {
    const lease = eq(environmentLeases.issueId, t.issueId);
    await expect.poll(async () => {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
        (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
    }, { timeout: 60_000 }).toBe(true);
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let down = false;
    manager.call = async (plugin, method, params, ...rest) => {
      const first = !down && method === "environmentExecute" && (params.args ?? []).join(" ").includes("const cwd=fs.realpathSync(");
      if (!down && !first) return call(plugin, method, params, ...rest);
      down = true;
      if (first) await call(plugin, method, params, ...rest);
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: method === "environmentExecute"
        ? "Boat command result_unconfirmed, evidence=unknown (possibly ran)." : "Boat request failed: 502 Bad Gateway" });
    };
    try {
      await writes(t.owner, HERS);
      await t.drain();
      await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBe(4);
      closeProcessRunAdmission();
    } finally { manager.call = call; }
    const message = writer ? await writes(writer, HIS) : "";
    refuseOneStart();
    resetProcessRunAdmissionForTests();
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return (await t.drain())[3]!.status;
    }, { timeout: 30_000 }).toBe("failed");
    const [, , first, second] = await t.runs();
    expect(second, await seen()).toMatchObject({ responsibleUserId: t.owner });
    if (files === "given up") await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'executionRecovery'` }).where(eq(heartbeatRuns.id, first!.id));
    return message;
  }

  /** The one run that went well with this message. */
  async function runOf(body: string) {
    const [message] = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, body)));
    const runs = (await t.runs()).filter(run => run.status === "succeeded" && ids(run).includes(message!.id));
    expect(runs, `${body}\n${await seen()}`).toHaveLength(1);
    return runs[0]!;
  }

  /** The server's periodic work, a minute of stored time each pass, until the last message was heard and nothing runs. */
  async function untilHeard(eachMinute: () => Promise<void> = async () => undefined) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let minute = 0; minute < 25; minute++) {
      resetBacklogContinuationPacingForTests(t.db);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await eachMinute();
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).sweepPending();
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      const runs = await t.drain();
      // Her own message can still get a run of hers after his.
      if (await t.heard(HIS) > 0 && runs.every(run => ["succeeded", "failed", "cancelled"].includes(run.status))) return await runOf(HIS);
      await advanceStoredTime(t.db, 60_000);
    }
    throw new Error(`Not heard\n${await seen()}`);
  }

  const notices = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
    sql`${issueComments.metadata}->>'kind' = 'unrecovered_files_notice'`)));

  async function expectTaskFolder(last: Run, saved: Run, his: string, conversation: "his own" | "any" = "his own") {
    const report = await seen();
    expect.soft(last, report).toMatchObject({ status: "succeeded" });
    // His words run on his access. Her saved message can join his turn after that, and then the turn goes on for her.
    const people = await t.db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, last.id), eq(runIdentityContexts.status, "accepted"))).orderBy(runIdentityContexts.revision);
    const at = people.findIndex(one => one.messageId === his), later = people.slice(at + 1);
    expect.soft(people[at]?.responsibleUserId, report).toBe(him);
    expect.soft(later.map(one => [one.cause, one.responsibleUserId]), report).toEqual(later.map(() => ["steering", t.owner]));
    expect.soft(last.responsibleUserId, report).toBe(later.length ? t.owner : him);
    expect.soft(ids(last), report).toEqual([his]);
    expect.soft(folder(last).workspaceId, report).toBe(folder(saved).workspaceId);
    expect.soft(await readFile(join(outside(last), "month.txt"), "utf8").catch(() => "missing"), "the file of the first turn").toBe("march 41");
    if (conversation === "his own") {
      expect.soft(last.nativeSessionId, "a conversation of his own").not.toBe(saved.nativeSessionId);
      expect.soft((await t.turns()).find(turn => turn.text!.includes(HIS))!.before, "it knows none of her turns").toBe(0);
    }
    expect.soft(await t.heard(HIS)).toBe(1);
    expect(await notices(), "nothing was left behind").toEqual([]);
  }

  boxIt.each(["saved", "given up"] as const)("goes on in the task's folder when her waiting try falls too, its files %s", async files => {
    const saved = await twoTurns(), his = await herTryFallsToo(him, files);
    // With the files saved, her conversation is whole as well. Then his message can go on in it, as on a healthy task.
    const last = await untilHeard();
    await expectTaskFolder(last, saved, his, files === "saved" ? "any" : "his own");
    // Her message doesn't stay behind: it joins his turn while that one still works, or it gets a run of hers after it.
    const waiting = await t.db.select().from(agentWakeupRequests).where(and(inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${t.issueId}`));
    expect(waiting, `nothing waits\n${await seen()}`).toEqual([]);
    for (const run of (await t.runs()).filter(run => run.createdAt > last.createdAt)) expect(run, await seen()).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
  }, 240_000);

  const saveIsGivenUp = async () => (await t.holds()).some(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "exhausted");

  boxIt("goes on in the task's folder when the message comes while the saved files are checked", async () => {
    const saved = await twoTurns();
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: saved.id, createdByAgentId: t.agentId, continuationPolicy: "wake_assignee", payload: { version: 1,
        questions: [{ id: "ledger", prompt: "Which ledger?", selectionMode: "single", required: true, options: [{ id: "plum", label: "Plum ledger" }] }] } }).returning();
    refuseOneStart();
    await writes(t.owner, HERS, { refreshTools: true });
    await t.drain();
    expect((await t.runs())[2], await seen()).toMatchObject({ status: "failed" });
    await t.db.update(issueThreadInteractions).set({ status: "answered", resolvedByUserId: t.owner, resolvedAt: new Date(),
      result: { version: 1, answers: [{ questionId: "ledger", optionIds: ["plum"] }] } }).where(eq(issueThreadInteractions.id, card!.id));
    // Once, the provider opens the box at its home and not at the task's folder. The save of the files is given up then.
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let saves = 0;
    const saving = async () => (await t.holds()).some(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "running");
    manager.call = async (plugin, method, params, ...rest) => {
      const answer = await call(plugin, method, params, ...rest) as { metadata?: object };
      return method === "environmentResumeLease" && await saving() && saves++ === 0
        ? { ...answer, metadata: { ...answer.metadata, remoteCwd: "/box" } } : answer;
    };
    let his: string | undefined;
    const last = await untilHeard(async () => { if (!his && await saveIsGivenUp()) his = await writes(him, HIS); });
    await expectTaskFolder(last, saved, his!);
  }, 240_000);

  /** The record of the folder's files as the failed start found them is gone. */
  const forgetTheFiles = async (saved: Run) => {
    await t.db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} - 'remoteWorkspaceUnchangedBaseline'` }).where(eq(executionWorkspaces.id, folder(saved).workspaceId));
  };

  boxIt("still tells the same person once that files were not recovered", async () => {
    const saved = await twoTurns();
    await herTryFallsToo(null, "given up");
    let hers: string | undefined;
    const last = await untilHeard(async () => {
      await forgetTheFiles(saved);
      if (!hers && await saveIsGivenUp()) hers = await writes(t.owner, HIS);
    });
    const report = await seen();
    expect.soft(last, report).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    expect.soft(ids(last), report).toContain(hers);
    expect.soft(folder(last).workspaceId, report).not.toBe(folder(saved).workspaceId);
    expect(await notices(), report).toMatchObject([{ presentation: { title: "Some files were not recovered" }, metadata: { successorRunId: last.id } }]);
  }, 240_000);

  boxIt("leaves a box whose Runner stayed silent at two starts, and keeps the task's folder", async () => {
    const saved = await twoTurns();
    let silent: string | undefined, his: string | undefined;
    t.provider.answers = id => id !== (silent ??= id);
    await writes(t.owner, HERS, { refreshTools: true });
    await t.drain();
    const last = await untilHeard(async () => {
      const runs = await t.runs();
      if (!his && runs[3]?.status === "failed") his = await writes(him, HIS);
      const reopened = runs.some(run => run.responsibleUserId === him && (run.runnerProfileJson?.remoteWorkspace as { providerLeaseId?: string } | undefined)?.providerLeaseId === silent);
      expect(reopened, await seen()).toBe(false);
    });
    const report = await seen(), runs = await t.runs();
    expect.soft(runs.slice(2, 4).map(run => [run.errorCode, folder(run).providerLeaseId]), report)
      .toEqual([["runner_ingress_startup_failed", silent], ["runner_ingress_startup_failed", silent]]);
    expect.soft(folder(last).providerLeaseId, report).not.toBe(silent);
    await expectTaskFolder(last, saved, his!);
  }, 560_000);

  boxIt("says so when the task's folder cannot be proven unchanged", async () => {
    const saved = await twoTurns(), his = await herTryFallsToo(him, "given up");
    const last = await untilHeard(() => forgetTheFiles(saved));
    const report = await seen();
    expect.soft(ids(last), report).toEqual([his]);
    expect.soft(folder(last).workspaceId, report).not.toBe(folder(saved).workspaceId);
    expect.soft(existsSync(join(outside(last), "month.txt")), report).toBe(false);
    expect(await notices(), report).toMatchObject([{ presentation: { title: "The task continues in a new folder" },
      body: expect.stringContaining("Files that exist only in that folder are not here."), metadata: { successorRunId: last.id } }]);
  }, 240_000);
});
