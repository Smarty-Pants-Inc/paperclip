// Fork: a file transfer the sandbox provider refuses before a turn never costs the conversation, and a person's
// message reaches the model once. Real queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at
// its plug-in's RPC edge. Exercise both a text-only refusal and the worker's bounded delay hint.
import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { and, eq, isNull, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { issueRoutes } from "../../routes/issues.js";
import { errorHandler } from "../../middleware/index.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { afterEach, beforeEach, expect, vi, afterAll } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions,
  issues, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, workspaceOperations } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { releaseUnchangedRemoteWorkspaceWriterById } from "../remote-workspace-unchanged-release.js";
import { loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { resolveRunnerAuthorityCollision } from "./runner-authority-collision.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { requestTaskRetry } from "../task-retry.js";
import { preparePredecessorRetirementFallback } from "../heartbeat/predecessor-retirement-fallback.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { FRESH_CONTINUATION_PROGRESS_BOUND_MS, FRESH_CONTINUATION_SAVED_WORK_BOUND_MS, resetBacklogContinuationPacingForTests, ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { closeWarmNativeSessionsForEnvironment, warmIdleCloseRetryTiming } from "./native-session-executor.js";

/** What the person writes. Each case has words of its own: a late run of an earlier case must not count as this one's. */
let WORDS = "";
/** How long the provider's edge holds a transfer before it answers that the provider's own server cannot be reached. */
const UNREACHABLE_MS = 19_700;
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a transfer the sandbox provider refuses before a turn", () => {
  const idleRetryMs = warmIdleCloseRetryTiming.retryMs, wait = { ...onlyCopyWait }, crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  // While the newest answer is only in a sandbox, a start waits for it for minutes. Here for seconds.
  Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  afterAll(() => { Object.assign(onlyCopyWait, wait); });
  let t: Task;
  // The server runs teardown hooks in order. Close the warm owner while its database is still open.
  afterEach(async () => {
    warmIdleCloseRetryTiming.retryMs = idleRetryMs;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcessWork);
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // In three parts: the files with ".part-2" and ".part-3" in their names play the other two thirds of these cases.
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    WORDS = `Check April too, ledger ${t.issueId.slice(0, 8)}.`;
    // The cases share a company, a server process and its model. Work that an earlier case left waiting must not start in this one:
    // it would run on this case's sandboxes and write its turns into this case's list. Its tasks are closed too (a chat can't be): the
    // server takes up only so many held tasks a minute, and theirs would use this case's places.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    await t.db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(and(eq(issues.companyId, t.companyId), ne(issues.id, t.issueId), isNull(issues.conversationAgentId)));
    resetBacklogContinuationPacingForTests(t.db);
  });

  /** One finished turn, its session held warm and its conversation saved. */
  async function firstTurn(chat = false) {
    if (chat) await t.say("Check March.", { conversationSessionGeneration: 0 });
    const [first] = chat ? await t.drain() : await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (chat) await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    return first!;
  }

  /** The conversation went on: same session, the model knew every turn before, and heard the person once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof firstTurn>>, known = [0, 1], heard = 1) {
    const runs = await t.runs(), last = runs.at(-1)!, [opened] = await t.opens();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`CONVERSATION before=${first.nativeSessionId} after=${last.nativeSessionId} heard=${await t.heard(WORDS)}`
      + ` opens=${JSON.stringify(await t.opens())}\n${seen}\n`);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(last.contextSnapshot?.forceFreshSession, seen).not.toBe(true);
    expect.soft(await t.opens(), seen).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual(known);
    expect(await t.heard(WORDS)).toBe(heard);
  }

  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass(due?: Map<string, number>, stopBeforeDelivery = false) {
    const last = (await t.runs()).at(-1)!;
    // File recovery works in real time and has half an hour. Let it end before the clock moves on, or the task gives it up.
    await expect.poll(async () => (await t.holds()).filter(h => (h.evidence.systemRecovery as { state?: string } | undefined)?.state === "running").length,
      { timeout: 30_000 }).toBe(0);
    // A pass can observe a save still running and set the next check relative
    // to its supplied clock. Advance to that deadline, not the previous pass.
    const signIn = last.errorCode === "runner_ingress_startup_failed";
    const checks = (await t.holds()).map(h => {
      const check = h.evidence.freshContinuationCheck as { nextCheckAt?: number; firstPendingAt?: number } | undefined;
      // An idle restore reaches the progress bound before the board deadline.
      const bound = signIn ? FRESH_CONTINUATION_PROGRESS_BOUND_MS : FRESH_CONTINUATION_SAVED_WORK_BOUND_MS;
      return Math.max(check?.nextCheckAt ?? 0, (check?.firstPendingAt ?? 0) + bound);
    });
    const later = new Date(Math.max(Date.now() + (signIn ? 2 : 60) * 60_000, ...checks) + 1);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    // The clock moves by an hour below. A save under way ends before that, as it does within seconds in truth.
    await expect.poll(async () => (await t.holds()).some(hold => readSystemRecovery(hold.evidence)?.state === "running"), { timeout: 30_000 }).toBe(false);
    if (due) {
      // Read what another server would pick up before advancing to that deadline.
      await settleUnrecoverableExecutions(t.db, new Date());
      for (const { evidence } of await t.holds()) {
        const check = evidence.freshContinuationCheck as { nextCheckAt?: number } | undefined;
        if (check?.nextCheckAt && typeof evidence.runId === "string") {
          due.set(evidence.runId, Math.min(due.get(evidence.runId) ?? Infinity, check.nextCheckAt));
        }
      }
    }
    await settleUnrecoverableExecutions(t.db, later);
    if (stopBeforeDelivery) return last;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each(["comment", "system", "comment before delivery", "Retry before delivery"] as const)("answers after a backup without a reusable lease: %s", async source => {
    const first = await firstTurn();
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    // A prior server released the box without a provider stop receipt. Its last save is still current.
    await t.db.update(environmentLeases).set({ status: "expired", releasedAt: new Date(), cleanupStatus: "success",
      metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` })
      .where(eq(environmentLeases.heartbeatRunId, first.id));
    if (source === "comment") await t.say(WORDS);
    else {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed",
        requestedByActorType: "system", payload: { issueId: t.issueId },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_status_changed" } });
    }
    const [, failed] = await t.drain();
    expect(failed).toMatchObject({ status: "failed", errorCode: "runner_harness_state_mismatch",
      error: "native_session_recovery_failed: Error: runner_harness_state_mismatch: backup_without_reusable_lease" });
    expect(await t.heard(WORDS)).toBe(0);
    if (source.endsWith("before delivery")) {
      // The person acts while the system's fresh continuation still awaits its wake.
      const pending = async () => (await t.holds()).some(h => h.evidence.runId === failed!.id && h.evidence.continuationDelivery === "pending");
      for (let n = 0; n < 6 && !await pending(); n++) await pass(undefined, true);
      expect(await pending()).toBe(true);
      if (source === "comment before delivery") await t.say(WORDS);
      else {
        const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
          actorSource: "local_implicit", observedRunId: failed!.id, idempotencyKey: randomUUID() });
        expect(receipt.accepted).toBe(true);
        await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
      }
    }
    let next = (await t.drain()).at(-1)!;
    for (let n = 0; n < 6 && next.id === failed!.id; n++) next = await pass();
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    expect(await t.drain()).toHaveLength(3);
    expect(next.status, next.error ?? "next reply").toBe("succeeded");
    expect(next.contextSnapshot?.forceFreshSession).toBe(true);
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(source.startsWith("comment") ? 1 : 0);
    if (source.endsWith("before delivery")) expect(next.contextSnapshot?.wakeReason).toBe(source.startsWith("comment") ? "issue_commented" : "task_retry");
    expect(await t.answerCount()).toBe(2);
    const notices = await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.metadata}->>'sourceRunId' = ${next.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`);
    expect(notices.map(row => row.body)).toEqual([expect.stringContaining("saved conversation couldn't be opened")]);
    expect(await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.runId, first.id))).toContainEqual({ status: "current" });
  }, 180_000);

  /** A pass gives the server a later clock. The file worker keeps the real one, so wait for its save and for its own next
   * try. Otherwise all the passes of a case can be used up while one save still runs. */
  async function filesSaved() {
    const { environmentRuntimeService } = await import("../environment-runtime.js");
    const { reconcileRetainedWorkspaces } = await import("../workspace-recovery.js");
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await expect.poll(async () => {
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      return (await t.holds()).map(h => (h.evidence.systemRecovery as { state?: string } | undefined)?.state)
        .filter(state => state === "scheduled" || state === "running" || state === "awaiting_evidence");
    }, { timeout: 90_000, interval: 500 }).toEqual([]);
  }

  boxIt("keeps the conversation when the download that puts the warm session away is refused, and its next try hangs", async () => {
    const first = await firstTurn();
    let answer!: () => void, hanging = false, savesAfterFailure = 0;
    const answered = new Promise<void>(resolve => { answer = resolve; });
    // Refuse every save in this start, and again as the box is let go. The idle owner's own retry then hangs.
    warmIdleCloseRetryTiming.retryMs = 50;
    t.provider.retryAfterMs = 93_000;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "out" || !to.includes("/failover-backups/")) return false;
      if ((await t.runs())[1]!.status === "failed" && ++savesAfterFailure > 1) { hanging = true; await answered; }
      return true;
    };
    try {
      await t.say(WORDS, { refreshTools: true });
      await t.drain();
      // The retry is recorded once the failed start has let its box go.
      await expect.poll(async () => (await t.runs()).length, { timeout: 20_000 }).toBe(3);
      const [, refused, retry] = await t.runs();
      expect(refused).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
        resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
      expect(refused!.error).toContain("Boat signed download failed: the transfer was refused");
      expect(retry).toMatchObject({ status: "scheduled_retry", retryOfRunId: refused!.id });
      expect.soft(retry!.scheduledRetryAt!.getTime() - refused!.finishedAt!.getTime()).toBeGreaterThanOrEqual(93_000);
      await expect.poll(() => hanging, { timeout: 20_000 }).toBe(true);
      // The box is held for that save at most this long. Then it is stopped with its files kept, and the retry gets another.
      const since = new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString();
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{warmCloseOwed,since}', to_jsonb(${since}::text))` })
        .where(sql`${environmentLeases.issueId} = ${t.issueId} and ${environmentLeases.metadata} ? 'warmCloseOwed'`);
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      expect(await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 })).toMatchObject({ destroyed: 1 });
      await t.heartbeat.promoteDueScheduledRetries(new Date(retry!.scheduledRetryAt!.getTime() + 1));
      const retried = t.drain();
      await expect.poll(async () => (await t.runs())[2]!.runtimeMode, { timeout: 20_000 }).toBe("native");
      answer();
      await retried;
    } finally { answer(); }
    expect(t.boxes.size).toBe(2);
    await expectSameConversation(first);
  }, 240_000);

  boxIt.each([undefined, 93_000, "recovered folder"] as const)("keeps the conversation when the upload at the start is refused twice in a row, delay: %s", async mode => {
    const first = await firstTurn();
    t.provider.reopenRecordedFolder = mode === "recovered folder";
    const hint = typeof mode === "number" ? mode : undefined;
    t.provider.retryAfterMs = hint;
    let refusals = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && ++refusals <= 2;
    await t.say(WORDS, { refreshTools: true });
    let last = (await t.drain()).at(-1)!;
    expect(last).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId, sessionIdAfter: null });
    expect(last.error).toContain("Boat signed upload failed: the transfer was refused");
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    const due = new Map<string, number>();
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass(mode === undefined ? due : undefined);
    expect.soft(refusals).toBeGreaterThanOrEqual(2);
    if (mode === "recovered folder") expect([2, 3]).toContain(t.boxes.size);
    const [, failed, again] = await t.runs();
    for (const source of [failed!, again!]) {
      // File recovery can still own this hold. Even its first check must not race the second refusal.
      if (mode === undefined) expect.soft(due.get(source.id)! - source.finishedAt!.getTime(), "earliest stored check")
        .toBeGreaterThanOrEqual(source.id === failed!.id ? 30_000 : 60_000);
      const [record] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, source.id));
      expect.soft(record?.failureDetail?.transferRetryAfterMs, source.errorCode ?? "upload").toBe(hint ?? 0);
    }
    await expectSameConversation(first);
  }, 180_000);

  boxIt.each([1, 3])("a new pack is unpacked again within the same start when tar fails: %s time(s)", async times => {
    const first = await firstTurn();
    const box = [...t.boxes.keys()][0];
    await t.upgradePack();
    let failures = 0;
    t.provider.refusePack = phase => phase === "extract" && failures < times && ++failures > 0 ? 2 : false;
    await t.say(WORDS);
    let last = (await t.drain()).at(-1)!;
    expect(failures).toBe(times);
    const due = new Map<string, number>();
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass(due);
    // The third failed try of one start ends its run, and the next run goes on in the same conversation.
    expect((await t.runs()).filter(run => run.status === "failed")).toHaveLength(times === 3 ? 1 : 0);
    expect([...t.boxes.keys()]).toEqual([box]);
    await expectSameConversation(first);
    expect(await t.answerCount()).toBe(2);
  }, 180_000);

  boxIt.each(["extract monitor", "extract", "extract twice", "upload", "reuse", "extract Retry", "extract system", "extract reset"] as const)(
    "a new pack fails before launch: %s", async shape => {
    const first = await firstTurn();
    const box = [...t.boxes.keys()][0];
    await t.upgradePack();
    let failures = 0;
    const count = shape === "extract twice" ? 2 : 1;
    const refuse = () => { if (failures >= count) return false; failures++; return true; };
    // 1 as after a wrong checksum: the start does not unpack again, and the run fails.
    t.provider.refusePack = phase => shape.startsWith(phase) && refuse() && (phase === "extract" ? 1 : 2);
    t.provider.refuse = transfer => shape === "upload" && transfer.direction === "in" && transfer.to.endsWith("/selected.tar.zst") && refuse();
    const monitor = shape.endsWith("monitor"), system = shape.endsWith("system"), reset = shape.endsWith("reset");
    if (monitor || system) {
      const [issue] = await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId)).returning();
      if (monitor) {
        const { prepareIssueMonitorUpdate, setTaskMonitorSchema } = await import("../issue-monitors.js");
        const now = new Date(), at = new Date(now.getTime() + 1000);
        const check = setTaskMonitorSchema.parse({ idempotencyKey: "check-ledger",
          monitor: { nextCheckAt: at.toISOString(), notes: "Check the ledger." } });
        await t.db.update(issues).set(prepareIssueMonitorUpdate(issue!, check.monitor,
          { type: "agent", agentId: t.agentId }, now)).where(eq(issues.id, t.issueId));
        expect((await t.heartbeat.tickIssueMonitors(at)).triggered).toBe(1);
      } else await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed",
        requestedByActorType: "system", requestedByActorId: "native-status-committer", payload: { issueId: t.issueId },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_status_changed" } });
    } else await t.say(WORDS, reset ? { forceFreshSession: true } : {});
    let last = (await t.drain()).at(-1)!;
    const due = new Map<string, number>();
    const retrying = shape.endsWith("Retry");
    expect(failures).toBe(1);
    expect(last.contextSnapshot?.wakeReason).toBe(monitor ? "issue_monitor_due" : system ? "issue_status_changed" : "issue_commented");
    expect(last.error).toContain(shape === "upload" ? "transfer was refused" : `runner_remote_provider_archive_${shape.split(" ")[0]}_failed`);
    expect(await t.heard(WORDS)).toBe(0);
    if (retrying) {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId,
        actorId: t.owner, actorSource: "local_implicit", observedRunId: last.id, idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      if (retry.requestId) await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId);
    }
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass(due);
    expect(failures).toBe(count);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect(last.contextSnapshot?.wakeReason).toBe(retrying ? "task_retry" : "issue_recovery_action_restored");
    const failed = (await t.runs()).filter(run => run.status === "failed");
    expect(failed).toHaveLength(count);
    for (const [index, run] of failed.entries()) {
      const [f] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
      expect(f).toMatchObject({ phase: "terminal_failure", attempt: 1, failureCode: "native_session_interrupted",
        failureDetail: { beforeFirstTurn: true, providerEventsExist: false } });
      expect(await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
        .where(eq(nativeRunnerCheckpoints.runId, run.id))).toEqual([]);
      expect(await t.db.select({ event: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(sql`${heartbeatRunEvents.runId} = ${run.id} and ${heartbeatRunEvents.eventType} in
          ('native.process_identity_recorded', 'session.started', 'session.resumed', 'turn.started')`)).toEqual([]);
      if (retrying || reset) continue;
      expect((await t.holds()).find(h => h.evidence.runId === run.id)?.evidence.freshContinuation)
        .toMatchObject({ trigger: "recovery_refused", session: "kept" });
      expect.soft((due.get(run.id) ?? 0) - run.finishedAt!.getTime(), `pack backoff ${index + 1}`).toBeGreaterThanOrEqual(30_000 * (index + 1));
    }
    if (reset) {
      expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
      expect(last.contextSnapshot?.forceFreshSession).toBe(true);
      expect(await t.heard(WORDS)).toBe(1);
    } else await expectSameConversation(first, [0, 1], monitor || system ? 0 : 1);
    expect(await t.answerCount()).toBe(2);
  }, 180_000);

  boxIt.each(["an agent's, for the chat's person", "an agent's, for another person", "an agent's, in no run", "another person's, next to this person's"] as const)("a message in a chat whose start ended before its turn: %s", async whom => {
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    const first = await firstTurn(true);
    await t.upgradePack();
    let failures = 0;
    t.provider.refusePack = phase => phase === "extract" && failures < 1 && ++failures > 0 && 1;
    const peer = randomUUID(), review = randomUUID(), other = randomUUID(), agent = whom.startsWith("an agent's"), kept = agent && !whom.endsWith("in no run");
    await t.db.insert(authUsers).values({ id: other, name: "Second", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
    await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner" });
    const onBehalfOfUserId = whom.endsWith("for another person") ? other : t.owner;
    await t.db.insert(heartbeatRuns).values({ id: review, companyId: t.companyId, agentId: peer, status: "running", responsibleUserId: onBehalfOfUserId, startedAt: new Date() });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: WORDS,
      ...(agent ? { authorType: "agent" as const, authorAgentId: peer, createdByRunId: kept ? review : null, onBehalfOfUserId }
        : { authorType: "user" as const, authorUserId: other }) }).returning();
    // This person's start has taken in what somebody else wrote, as well as this person's own message.
    const [own] = agent ? [] : await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "And the year.",
      authorType: "user", authorUserId: t.owner }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: agent ? "agent" : "user", requestedByActorId: agent ? peer : t.owner,
      payload: { issueId: t.issueId, commentId: (own ?? comment!).id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: (own ?? comment!).id, ...(own ? { wakeCommentIds: [comment!.id, own.id] } : {}), source: "issue.comment", wakeReason: "issue_commented",
        conversationSessionGeneration: 0 } });
    let last = (await t.drain()).at(-1)!;
    const fallen = last;
    expect(fallen.responsibleUserId).toBe(t.owner);
    expect(last.error).toContain("runner_remote_provider_archive_extract_failed");
    expect(await t.heard(WORDS)).toBe(0);
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass();
    // The next start works for the same person, also when the agent wrote for somebody else.
    expect(last.responsibleUserId).toBe(fallen.responsibleUserId);
    if (kept) return expectSameConversation(first);
    // Another person's own message, or an agent's that no run stands behind, doesn't go into this person's conversation.
    expect(last.status, last.error ?? "next reply").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
  }, 180_000);

  boxIt.each(["chat", "chat, the server's own start ended too", "task"] as const)(
    "a new message brings along the one whose start ended before its turn: %s", async kind => {
    const chat = kind !== "task", own = kind.includes("own"), more = "Check the next month too.", last = "And the year.";
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    const first = await firstTurn(chat);
    await t.upgradePack();
    let failures = 0;
    t.provider.refusePack = phase => phase === "extract" && failures < 2 && ++failures > 0 && 1;
    const say = (body: string) => t.say(body, chat ? { conversationSessionGeneration: 0 } : {});
    await say(WORDS);
    expect((await t.drain()).at(-1)!.error).toContain("runner_remote_provider_archive_extract_failed");
    // The second start ends before its turn as well: that of a second message, or the server's own.
    if (own) for (let n = 0; n < 6 && failures < 2; n++) await pass();
    else { await say(more); await t.drain(); }
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed"]);
    expect(await t.heard(WORDS)).toBe(0);
    await say(last);
    const answer = (await t.drain()).at(-1)!;
    expect(answer.status, answer.error ?? "third start").toBe("succeeded");
    // Later passes add nothing.
    for (let n = 0; n < 3; n++) await pass();
    expect(await t.runs()).toHaveLength(4);
    const [, turn] = await t.turns(), words = own ? [WORDS, last] : [WORDS, more, last];
    // Each once, in the order they were written.
    expect(await Promise.all(words.map(t.heard))).toEqual(words.map(() => 1));
    const places = words.map(text => turn!.text!.indexOf(text));
    if (chat) expect(places).toEqual([...places].sort((a, b) => a - b));
    expect(await t.answerCount()).toBe(2);
    await expectSameConversation(first);
  }, 180_000);

  boxIt.each([["person", "agent"], ["agent", "person"], ["agent", "agent"], ["agent for another person", "person"], ["person", "agent for another person"]] as const)(
    "in a chat also a message that an agent wrote is brought along: %s, then %s", async (one, two) => {
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    const first = await firstTurn(true), last = "Check the next month too.";
    await t.upgradePack();
    let failures = 0;
    t.provider.refusePack = phase => phase === "extract" && failures < 1 && ++failures > 0 && 1;
    const peer = randomUUID(), other = randomUUID();
    await t.db.insert(authUsers).values({ id: other, name: "Second", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner" });
    const say = async (who: string, body: string) => {
      if (who === "person") return t.say(body, { conversationSessionGeneration: 0 });
      const review = randomUUID(), person = who.endsWith("another person") ? other : t.owner;
      await t.db.insert(heartbeatRuns).values({ id: review, companyId: t.companyId, agentId: peer, status: "succeeded", responsibleUserId: person, startedAt: new Date(), finishedAt: new Date() });
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: peer,
        createdByRunId: review, onBehalfOfUserId: person, body }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "agent", requestedByActorId: peer, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented",
          conversationSessionGeneration: 0 } });
    };
    await say(one, WORDS);
    expect((await t.drain()).at(-1)!.error).toContain("runner_remote_provider_archive_extract_failed");
    await say(two, last);
    const answer = (await t.drain()).at(-1)!;
    expect(answer.status, answer.error ?? "second start").toBe("succeeded");
    for (let n = 0; n < 3; n++) await pass();
    expect(await t.runs()).toHaveLength(3);
    const [, turn] = await t.turns();
    expect([await t.heard(WORDS), await t.heard(last)]).toEqual([1, 1]);
    expect(turn!.text!.indexOf(WORDS)).toBeLessThan(turn!.text!.indexOf(last));
    expect(answer.nativeSessionId).toBe(first.nativeSessionId);
    expect(await t.answerCount()).toBe(2);
  }, 180_000);

  boxIt.each(["upload in chat without input", "upload in chat and comment", "upload after earlier crash and comment",
    "upload with unverified folder and card", "upload and agent comment",
    "upload and Retry racing the save may begin anew", "sign-in and Retry racing the save may begin anew",
    "upload without input", "upload with unverified folder copied first, without input", "upload and comment", "upload and Retry", "upload without a copy and comment",
    "upload without a copy and without input", "sign-in and comment", "sign-in and Retry", "upload and card", "sign-in and card",
    "upload and other person", "upload and other person's card", "upload and accept", "upload and reject", "refused read and comment"] as const)(
    "file recovery runs first during the wait: %s", async shape => {
    const chat = shape.includes("in chat");
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    const file = shape === "upload and card" || chat;
    // Keep the unverified folder cases too: a Retry of that exact unchanged start still owes the same session.
    t.provider.reopenRecordedFolder = !shape.endsWith("Retry") && !shape.includes("unverified folder");
    const racing = shape.endsWith("may begin anew");
    if (file || racing) await t.writeMonthOnNextTurn();
    const first = await firstTurn(chat);
    if (file || racing) expect(await readFile(wordPath(first), "utf8")).toBe("March");
    const earlierCrash = shape.includes("earlier crash");
    // History before the failed upload: the earlier thread/resume crash did not publish a new writer.
    // It is not a proved unused start, so a full Retry-chain check would refuse the owner's plain comment.
    if (earlierCrash) await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId,
      issueId: t.issueId, nativeIssueId: t.issueId, nativeSessionId: first.nativeSessionId, driverKind: "pi_rpc",
      responsibleUserId: t.owner, runtimeMode: "native", status: "failed", nativePhase: "terminal_failure",
      errorCode: "native_provider_process_crashed", error: "Pi exited during thread/resume", finishedAt: new Date() });
    const box = [...t.boxes.keys()][0];
    const confirmation = shape.endsWith("accept") || shape.endsWith("reject");
    const [card] = shape.endsWith("card") || confirmation ? await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId,
      issueId: t.issueId, kind: confirmation ? "request_confirmation" : "ask_user_questions", status: "pending",
      sourceRunId: first.id, createdByAgentId: t.agentId, continuationPolicy: "wake_assignee",
      payload: confirmation ? { version: 1, prompt: "Check next month's ledger?" }
        : { version: 1, questions: [{ id: "ledger", prompt: "Which ledger?",
          selectionMode: "single", required: true, options: [{ id: "plum", label: "Plum ledger" }, { id: "teal", label: "Teal ledger" }] }] } }).returning() : [];
    const other = shape.includes("other person");
    const peer = shape === "upload and agent comment" ? { agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() } : null;
    if (peer) {
      await t.db.insert(agents).values({ id: peer.agentId, companyId: t.companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner" });
      await t.db.insert(issues).values({ id: peer.issueId, companyId: t.companyId, title: "Review", status: "in_progress",
        assigneeAgentId: peer.agentId, responsibleUserId: t.owner });
      await t.db.insert(heartbeatRuns).values({ id: peer.runId, companyId: t.companyId, agentId: peer.agentId, issueId: peer.issueId,
        status: "running", responsibleUserId: t.owner, startedAt: new Date() });
    }
    const actor = other ? randomUUID() : t.owner;
    if (other) {
      await t.db.insert(authUsers).values({ id: actor, name: "Second", email: `${actor}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: actor, principalType: "user", status: "active", membershipRole: "owner" });
    }
    let refused = false;
    const readFailed = shape === "refused read and comment";
    if (readFailed) {
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "warm native session idle timeout" });
      t.provider.refuse = tr => tr.direction === "out" && tr.providerLeaseId === box && tr.from.endsWith("/codex-provider-state.json");
    } else if (shape.startsWith("upload")) t.provider.refuse = ({ direction, to }) =>
      direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    else t.provider.answers = () => false;
    await t.say(WORDS, readFailed ? {} : { refreshTools: true, ...(chat ? { conversationSessionGeneration: 0 } : {}) });
    const failed = (await t.drain())[earlierCrash ? 2 : 1]!;
    expect(failed.status).toBe("failed");
    if (earlierCrash) expect(failed.error).toContain("transfer was refused");
    expect(await t.heard(WORDS)).toBe(0);
    t.provider.answers = () => true;
    const unavailable = shape.includes("without a copy");
    if (unavailable) await t.db.update(nativeHarnessBackups).set({ status: "superseded" })
      .where(eq(nativeHarnessBackups.issueId, t.issueId));
    const more = "Check the next month too.";
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = peer ? { type: "agent", source: "agent_jwt", agentId: peer.agentId, runId: peer.runId, companyId: t.companyId,
        onBehalfOfUserId: t.owner, onBehalfOfMemberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }
        : { type: "board", source: "session", userId: actor, companyIds: [t.companyId] };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const copied = shape === "upload with unverified folder copied first, without input";
    const retry = racing || shape.endsWith("Retry");
    if (readFailed) {
      expect(failed.error).toContain("provider_state_unreadable");
      await t.say(more);
    } else if (card) {
      const action = confirmation ? (shape.endsWith("accept") ? "accept" : "reject") : "respond";
      const response = await request(app).post(`/api/issues/${t.issueId}/interactions/${card.id}/${action}`)
        .send(confirmation ? {} : { answers: [{ questionId: "ledger", optionIds: ["plum"] }] });
      expect(response.status, response.body.error).toBe(200);
    } else if (!shape.endsWith("without input")) {
      const res = await request(app).post(`/api/issues/${t.issueId}/${retry ? "retry" : "comments"}`)
        .send(retry ? { observedRunId: failed.id, idempotencyKey: randomUUID() } : { body: more, ...(chat ? { clientRequestId: randomUUID() } : {}) });
      expect(res.status, res.body.error).toBeLessThan(300);
      await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
        .some(w => retry ? w.reason === "task_retry" : w.payload?.commentId === res.body.id)).toBe(true);
    }
    await t.drain();
    const { environmentRuntimeService } = await import("../environment-runtime.js");
    const { reconcileRetainedWorkspaces } = await import("../workspace-recovery.js");
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    // The watchdog hands off while the file worker still has the box open.
    // Its first check sees a running save, not yet the exhausted restore.
    let checkedDuringSave = false;
    const duringSave = shape === "upload and card" || shape === "upload with unverified folder and card";
    if (duringSave) {
      type Call = (plugin: string, method: string, ...args: unknown[]) => Promise<unknown>;
      const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
      manager.call = async (plugin, method, ...args) => {
        if (method === "environmentResumeLease" && !checkedDuringSave) {
          await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 5 * 60_000));
          const [check] = await t.db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(sql`
            ${issueRecoveryActions.companyId} = ${t.companyId} and ${issueRecoveryActions.evidence}->>'runId' = ${failed.id}
            and ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,reason}' = 'saved_work_recovery_running'`);
          checkedDuringSave = !!check;
        }
        return call.call(manager, plugin, method, ...args);
      };
    }
    if (copied) {
      // File recovery can look a moment before the interruption's own hold names this start. It then puts a copy of the
      // refused folder aside, and sees the hold only afterwards.
      const own = sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId} and ${issueRecoveryActions.cause} = 'native_session_interrupted'`;
      const hidden = await t.db.update(issueRecoveryActions).set({ kind: "not_yet_seen" }).where(own).returning();
      expect(hidden).toHaveLength(1);
      type Call = (plugin: string, method: string, ...args: unknown[]) => Promise<unknown>;
      const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
      manager.call = async (plugin, method, ...args) => {
        if ((await t.holds()).some(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "exhausted"))
          await t.db.update(issueRecoveryActions).set({ kind: "active_run_watchdog" }).where(own);
        return call.call(manager, plugin, method, ...args);
      };
    }
    // The run that answers after the failed one. A later run can follow it, so it isn't always the last.
    const answering = async () => { const runs = await t.runs(); return runs.slice(runs.findIndex(run => run.id === failed.id) + 1).find(run => run.status === "succeeded"); };
    // Let the file worker run on each side of the interruption's hand-off.
    for (const minute of readFailed ? [60, 65, 70, 75, 80, 85, 90] : [2, 5, 12, 18, 32]) {
      // A rescued folder may return on the same computer. Reads work again after the second start.
      const attempt = readFailed ? (await t.runs()).at(-1)! : failed;
      if (readFailed && attempt.id !== failed.id) t.provider.refuse = () => false;
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1000) })
        .where(sql`${nativeRunFinalizations.runId} = ${attempt.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      const now = new Date(Date.now() + minute * 60_000);
      if (readFailed) {
        await t.heartbeat.drainActiveRunExecutions();
        await settleUnrecoverableExecutions(t.db, new Date());
      }
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
        .where(sql`${agentWakeupRequests.agentId} = ${t.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      if (card) await (await import("../question-response-delivery.js")).questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).sweepPending();
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.promoteDueScheduledRetries(now);
      await t.drain();
      if (await answering()) break;
    }
    const completed = await answering() ?? (await t.runs()).at(-1)!;
    if (copied) expect(await t.db.select({ phase: workspaceOperations.phase, status: workspaceOperations.status }).from(workspaceOperations)
      .where(eq(workspaceOperations.heartbeatRunId, failed.id))).toContainEqual({ phase: "workspace_recovery_quarantine", status: "succeeded" });
    if (file) {
      const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId));
      expect(await readFile(wordPath(completed), "utf8")).toBe("March");
      expect(leases.find(l => l.heartbeatRunId === failed.id)).toMatchObject({ status: "released", leasePolicy: "retain_on_failure",
        providerLeaseId: box, cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" }, workspaceRestoreRecovery: { runId: failed.id } } });
    }
    if (duringSave) expect(checkedDuringSave).toBe(true);
    if (card) {
      const answer = completed;
      expect(answer.status, answer.error ?? "card answer").toBe("succeeded");
      expect(answer.contextSnapshot?.interactionId).toBe(card.id);
      if (!confirmation) expect(await t.heard("Plum ledger")).toBe(1);
    }
    if (other) {
      const follow = completed;
      expect(follow.status).toBe("succeeded");
      expect(follow.nativeSessionId).not.toBe(first.nativeSessionId);
      expect(follow.contextSnapshot?.forceFreshSession).toBe(true);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
      if (!card) {
        expect(follow.responsibleUserId).toBe(actor);
        expect(await t.heard(more)).toBe(1);
      }
      expect(await t.heard(WORDS)).toBe(1);
      expect(await t.answerCount()).toBe(2);
      return;
    }
    // Keeping the conversation when a person's Retry races a save is the aim for build 18.
    if (unavailable || ((racing || readFailed) && completed.nativeSessionId !== first.nativeSessionId)) {
      const last = completed;
      expect(last.status, last.error ?? "no replacement").toBe("succeeded");
      expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
      expect(await t.heard(WORDS)).toBe(1);
      const notices = await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
        and ${issueComments.metadata}->>'sourceRunId' = ${last.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`);
      expect(notices).toHaveLength(1);
      expect(notices[0]!.body).toContain(unavailable ? "last turn couldn't be saved" : "New session");
    } else await expectSameConversation(first);
    if (racing && completed.nativeSessionId === first.nativeSessionId) expect(await readFile(wordPath(completed), "utf8"), "the files of the turn before").toBe("March");
    if (!readFailed) {
      expect(t.boxes.has(box!)).toBe(true);
      // A start that is proven unused leaves the box as it was: the same one goes on. Once that start's files were read out of the box and
      // saved, the box stays put away, and the task goes on in a second one. When Retry is pressed during that, either can come first, and
      // a save can also have found nothing new and be the one before: then the same box can go on as well.
      const [saved] = await t.db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(eq(workspaceOperations.companyId, t.companyId),
        eq(workspaceOperations.heartbeatRunId, failed.id), eq(workspaceOperations.phase, "remote_workspace_snapshot"), eq(workspaceOperations.status, "succeeded"))).limit(1);
      const sameBox = shape.startsWith("sign-in") && completed.nativeSessionId === first.nativeSessionId;
      expect(sameBox && racing && saved ? [1, 2] : [sameBox ? 1 : 2], saved ? "after a save" : "without a save").toContain(t.boxes.size);
    }
    expect(await t.answerCount()).toBe(2);
    if (shape.endsWith("comment")) expect(await t.heard(more)).toBe(1);
  }, 300_000);

  boxIt.each(["before", "after"] as const)("hears an answered card once when its cut-off start is settled while the rescued box still stops, blocked %s that", async blocked => {
    const first = await firstTurn();
    const [box] = t.boxes.keys();
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId,
      kind: "ask_user_questions", status: "pending", sourceRunId: first.id, createdByAgentId: t.agentId, continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "ledger", prompt: "Which ledger?", selectionMode: "single", required: true,
        options: [{ id: "plum", label: "Plum ledger" }, { id: "teal", label: "Teal ledger" }] }] } }).returning();
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    await t.say(WORDS, { refreshTools: true });
    const failed = (await t.drain())[1]!;
    expect(failed.status).toBe("failed");
    const settled = async () => (await t.holds()).some(h =>
      (h.evidence.freshContinuation as { sourceRunId?: string } | undefined)?.sourceRunId === failed.id);
    // The rescue wakes the box, commits its files and asks for its stop. That stop answers only after the start is settled.
    let release!: () => void, asked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; }), stopping = new Promise<void>(resolve => { asked = resolve; });
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any, ...rest: unknown[]) => Promise<any> };
    const call = manager.call, workspaceId = (failed.runnerProfileJson!.remoteWorkspace as { workspaceId: string }).workspaceId;
    const committed = async () => (await t.db.select({ dirty: sql<string>`${executionWorkspaces.metadata}#>>'{remoteWorkspace,dirty}'` })
      .from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId)))[0]?.dirty !== "true";
    manager.call = async (plugin, method, params, ...rest) => {
      if (method === "environmentStopLease" && params.providerLeaseId === box && await committed() && !await settled()) {
        asked();
        await released;
      }
      const answer = await call.call(manager, plugin, method, params, ...rest);
      // A reopened box keeps the folder it is asked for.
      return method === "environmentResumeLease" && params.requestedCwd && answer.providerLeaseId
        ? { ...answer, metadata: { ...answer.metadata, remoteCwd: params.requestedCwd } } : answer;
    };
    try {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
        next();
      });
      const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
      app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
      app.use(errorHandler);
      const response = await request(app).post(`/api/issues/${t.issueId}/interactions/${card!.id}/respond`)
        .send({ answers: [{ questionId: "ledger", optionIds: ["plum"] }] });
      expect(response.status, response.body.error).toBe(200);
      await t.drain();
      const { environmentRuntimeService } = await import("../environment-runtime.js");
      const { reconcileRetainedWorkspaces } = await import("../workspace-recovery.js");
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      const status = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
      for (const minute of [2, 5, 12, 18, 32, 45]) {
        // Every wait the server recorded is over: the rescue's own next try as well.
        await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
          '{systemRecovery,nextAttemptAt}', to_jsonb(${Date.now() - 1}::bigint))` }).where(sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId}
            and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`);
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1000) })
          .where(sql`${nativeRunFinalizations.runId} = ${failed.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await Promise.race([stopping, reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true)
          .then(work => Promise.all(work ?? []))]);
        const now = new Date(Date.now() + minute * 60_000);
        await expect.poll(status, { timeout: 10_000 }).toBe("blocked");
        await settleUnrecoverableExecutions(t.db, now);
        if (!await settled()) continue;
        expect(await status()).toBe("in_progress");
        if (blocked === "after") {
          // The failure's own block can be recorded after the decision. It is lifted for the same answer.
          const [task] = await t.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date() }).where(eq(issues.id, t.issueId)).returning();
          await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
            status: "active", ownerType: "system", returnOwnerAgentId: t.agentId, cause: "native_continuation_requires_reconciliation",
            fingerprint: `late:${failed.id}`, nextAction: "Waiting for recovery.",
            evidence: { runId: failed.id, nativeFailureBlock: { runId: failed.id, statusVersion: Number(task!.statusVersion) } } });
          await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: failed.id, trigger: "held_recovery", now });
          expect(await status()).toBe("in_progress");
        }
        release();
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
          .where(sql`${agentWakeupRequests.agentId} = ${t.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
        await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
        await t.heartbeat.promoteDueScheduledRetries(now);
        if ((await t.drain()).at(-1)?.status === "succeeded") break;
      }
    } finally { release(); manager.call = call; }
    const last = (await t.runs()).at(-1)!;
    expect(last.status, last.error ?? "card answer").toBe("succeeded");
    expect(last.contextSnapshot?.interactionId).toBe(card!.id);
    expect(await t.heard("Plum ledger")).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.answerCount()).toBe(2);
  }, 120_000);
  // The box of a start whose Runner never signed in is held. A Retry that goes on in the saved conversation there may end that hold, with the
  // proof that nothing changed in it. This Retry cannot go on: an earlier start of the task crashed while it opened the conversation. Then the
  // hold stays, and the Retry begins a new conversation from the last saved files in another box.
  boxIt("keeps the hold on an unused start's box when Retry cannot go on in the saved conversation", async () => {
    await t.worksInFolder();
    const first = await firstTurn(), [box] = t.boxes.keys();
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId,
      issueId: t.issueId, nativeIssueId: t.issueId, nativeSessionId: first.nativeSessionId, driverKind: "pi_rpc",
      responsibleUserId: t.owner, runtimeMode: "native", status: "failed", nativePhase: "terminal_failure",
      errorCode: "native_provider_process_crashed", error: "Pi exited during thread/resume", finishedAt: new Date() });
    t.provider.answers = () => false;
    await t.say(WORDS, { refreshTools: true });
    const failed = (await t.drain()).at(-1)!;
    expect(failed).toMatchObject({ status: "failed", errorCode: "runner_ingress_startup_failed" });
    t.provider.answers = () => true;
    const held = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, failed.id)))
      .map(({ providerLeaseId, leasePolicy, metadata }) => ({ providerLeaseId, leasePolicy, hold: (metadata as { workspaceRestoreRecovery?: { runId?: string } }).workspaceRestoreRecovery?.runId }));
    const request = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorSource: "session", actorId: t.owner,
      observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect(request.accepted).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, request.requestId!);
    const { environmentRuntimeService } = await import("../environment-runtime.js");
    const { reconcileRetainedWorkspaces } = await import("../workspace-recovery.js");
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (const minute of [2, 5, 12, 18, 32]) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1000) })
        .where(sql`${nativeRunFinalizations.runId} = ${failed.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      const now = new Date(Date.now() + minute * 60_000);
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
        .where(sql`${agentWakeupRequests.agentId} = ${t.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(now);
      if ((await t.drain()).at(-1)?.status === "succeeded") break;
    }
    const last = (await t.runs()).at(-1)!, place = last.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    expect(last.status, last.error ?? "Retry").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await held(), "the hold stays").toEqual([{ providerLeaseId: box, leasePolicy: "retain_on_failure", hold: failed.id }]);
    expect(place.providerLeaseId).not.toBe(box);
    expect(await readFile(join(t.boxes.get(place.providerLeaseId)!.outside(place.remoteCwd), "ledger.txt"), "utf8"), "from the last saved files").toBe("turn 1\nturn 1\n");
  }, 300_000);

  function wordPath(run: Awaited<ReturnType<typeof firstTurn>>) {
    const path = run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    if (!path.remoteCwd.startsWith("/box/")) throw new Error("not in the disposable workspace");
    return join(t.boxes.get(path.providerLeaseId)!.outside(path.remoteCwd), "month.txt");
  }

  async function unsavedWarmTurn(word?: string, noBackup = false) {
    const isSave = ({ direction, to }: { direction: string; to: string }) => direction === "out" && to.includes("/failover-backups/");
    if (noBackup) t.provider.refuse = isSave;
    const first = noBackup ? (await t.wake())[0]! : await firstTurn();
    if (word) await writeFile(wordPath(first), word);
    // The second turn is the conversation's newest, and its save is refused: only its own box holds it.
    let unsaved = 0;
    t.provider.refuse = transfer => isSave(transfer) && ++unsaved > 0;
    await t.say("Check May.");
    const second = (await t.drain()).at(-1)!;
    expect(second).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    await expect.poll(() => unsaved, { timeout: 15_000 }).toBeGreaterThan(0);
    const saves = () => t.db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId));
    expect(await saves()).toEqual(noBackup ? [] : [{ runId: first.id, status: "current" }]);
    const [box] = t.boxes.keys();
    // The server's periodic pass comes before the idle owner tries to save again, as it may at any refusal.
    warmIdleCloseRetryTiming.retryMs = 10 * 60_000;
    return { first, second, box, isSave };
  }

  boxIt.each(["expired", "expired without a backup", "refused", "unknown", "mismatch"] as const)("a marked box whose resume is %s waits at most until the first mark's deadline", async failure => {
    const noBackup = failure === "expired without a backup";
    const mode = noBackup ? "expired" : failure;
    const word = `May-${randomUUID()}`;
    const { box, first, second } = await unsavedWarmTurn(word, noBackup);
    expect(await readFile(wordPath(second), "utf8")).toBe(word);
    expect(second.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "saved" });
    await t.say(WORDS, { refreshTools: true });
    const refused = (await t.drain())[2]!;
    expect(refused).toMatchObject({ status: "failed", resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    if (failure === "expired") {
      // The next run waits for the end of the hold, so the release is tried again then, not at its next longer step.
      const nearlyOver = new Date(Date.now() - WARM_CLOSE_HOLD_MS + 25_000).toISOString();
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(jsonb_set(${environmentLeases.metadata},
        '{warmCloseOwed,since}', to_jsonb(${nearlyOver}::text)), '{releaseDeferral,retryAt}', to_jsonb(now()::text))` }).where(eq(environmentLeases.heartbeatRunId, refused.id));
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      const [held] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, refused.id));
      expect(held).toMatchObject({ status: "active", metadata: { releaseDeferral: { retryAt: new Date(Date.parse(nearlyOver) + WARM_CLOSE_HOLD_MS).toISOString() } } });
    }
    // Even after the bounded warm hold, the stopped disk is the only copy.
    const since = new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString();
    const [marked] = await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{warmCloseOwed,since}', to_jsonb(${since}::text))` }).where(eq(environmentLeases.heartbeatRunId, refused.id)).returning();
    expect(marked?.metadata?.replaceBeforeReuse).toMatchObject({ predecessorRunId: second.id });
    if (noBackup) expect(marked?.metadata?.nativeHarnessBackup).toBeUndefined();
    else expect(marked?.metadata?.nativeHarnessBackup).toBeDefined();
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    let calls = 0;
    t.provider.resume = () => { calls++; return mode; };
    const promote = () => t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
    await promote();
    const before = await t.drain();
    expect(calls).toBeGreaterThan(0);
    let recordedAt = (marked!.metadata!.replaceBeforeReuse as { recordedAt: string }).recordedAt;
    // A box that fails its check and is not proven gone is waited for by the start itself, which then goes on in another box.
    // Before, this case asked for the opposite: "A sentinel mismatch stays a refusal, not an inferred timeout", failed until a person
    // pressed Retry. Its disk is still kept, so nothing that the refusal protected is lost.
    const startGoesOn = mode === "expired" || mode === "mismatch";
    if (startGoesOn) {
      if (mode === "mismatch") expect(calls, "asked again while it waits").toBeGreaterThan(1);
      expect(before.at(-1)?.status).toBe("succeeded");
    } else {
      expect([...t.boxes.keys()]).toEqual([box]);
      expect(await t.heard(WORDS)).toBe(0);
      const scheduled = before.filter(run => run.status === "scheduled_retry");
      expect(scheduled).toHaveLength(1);
      expect(scheduled[0]?.scheduledRetryAt?.getTime()).toBe(Date.parse(recordedAt) + 2 * WARM_CLOSE_HOLD_MS);
      recordedAt = new Date(Date.now() - 2 * WARM_CLOSE_HOLD_MS - 1).toISOString();
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
        '{replaceBeforeReuse,recordedAt}', to_jsonb(${recordedAt}::text))` }).where(eq(environmentLeases.id, marked!.id));
      if (mode === "refused") {
        // Replaying the failure under another writer must not renew a box's clock.
        // A later published save on this very box does start a separate interval.
        const nextWriter = randomUUID();
        const markAgain = async () => {
          await preparePredecessorRetirementFallback(t.db, refused,
            new NativePredecessorRetirementUnprovenError(nextWriter, box!, new Error("failed close")));
          const [row] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, marked!.id));
          return (row!.metadata!.replaceBeforeReuse as { recordedAt: string }).recordedAt;
        };
        expect.soft(await markAgain()).toBe(recordedAt);
        const [publication] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first.id));
        await t.db.update(nativeHarnessBackups).set({ createdAt: new Date() }).where(eq(nativeHarnessBackups.id, publication!.id));
        expect.soft(await markAgain()).not.toBe(recordedAt);
        await t.db.update(nativeHarnessBackups).set({ createdAt: publication!.createdAt }).where(eq(nativeHarnessBackups.id, publication!.id));
        await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
          '{replaceBeforeReuse,recordedAt}', to_jsonb(${recordedAt}::text))` }).where(eq(environmentLeases.id, marked!.id));
      }
      const repeated = await preparePredecessorRetirementFallback(t.db, refused,
        new NativePredecessorRetirementUnprovenError(second.id, box!, new Error("failed close")));
      expect(repeated?.predecessorRunId).toBe(second.id);
      if (mode === "unknown") {
        const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
          actorSource: "local_implicit", observedRunId: scheduled[0]!.id, idempotencyKey: randomUUID() });
        expect(retry).toMatchObject({ accepted: true, scheduledRetryRunId: scheduled[0]!.id });
        await t.heartbeat.retryScheduledRetryNow({ issueId: t.issueId, actor: { actorType: "user", actorId: t.owner } });
      } else await promote();
    }
    const runs = await t.drain();
    const last = runs.at(-1)!;
    expect(runs.filter(r => r.status === "failed")).toHaveLength(startGoesOn ? 1 : 2);
    const [old] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, marked!.id));
    expect(old!.metadata?.replaceBeforeReuse).toMatchObject({ recordedAt });
    expect.soft(old!.metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ runId: last.id });
    const recovered = await readFile(wordPath(last), "utf8").catch(() => null);
    process.stdout.write(`BOUNDED ${JSON.stringify({ mode, retry: mode === "unknown", calls, boxes: t.boxes.size,
      keptWord: recovered === word, status: last.status, heard: await t.heard(WORDS) })}\n`);
    expect.soft(recovered, "saved workspace file").toBe(word);
    expect.soft(last.nativeSessionId).not.toBe(second.nativeSessionId);
    const notices = await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.metadata}->>'sourceRunId' = ${last.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`);
    expect.soft(notices.map(n => n.body)).toEqual([expect.stringContaining("last turn couldn't be saved")]);
    expect.soft(t.boxes.has(box!)).toBe(true);
    expect.soft(t.boxes.size).toBe(2);
    expect.soft(runs.at(-1)!.status).toBe("succeeded");
    expect.soft(await t.heard(WORDS)).toBe(1);
    if (noBackup) {
      t.provider.resume = undefined;
      t.provider.refuse = () => false;
      const word = "Check June as well.";
      await t.say(word);
      expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: last.nativeSessionId });
      expect(await t.heard(word)).toBe(1);
    }
    // A refused resume can leave a scheduled retry. Close the task and
    // stop its retry before another case advances this database's clock.
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    for (const retry of runs.filter(run => run.status === "scheduled_retry")) {
      await t.heartbeat.cancelRun(retry.id, "Stopped", { expectedStatus: "scheduled_retry" });
    }
    expect((await t.runs()).some(run => run.status === "scheduled_retry")).toBe(false);
  }, 120_000);

  boxIt.each([
    ["refused at once", 1, 0], ["refused at once", 2, 0], ["refused at once", 6, 0],
    ["held for twenty seconds and then refused", 1, UNREACHABLE_MS], ["held for twenty seconds and then refused", 2, UNREACHABLE_MS],
  ])("keeps a newest turn that was never saved when the download that puts its session away is %s, %i time(s)", async (_how, times, heldMs) => {
    const { first, box, isSave } = await unsavedWarmTurn();
    let refusals = 0;
    t.provider.refuse = async transfer => {
      if (!isSave(transfer) || ++refusals > times) return false;
      await new Promise(resolve => setTimeout(resolve, heldMs));
      return true;
    };
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    const opening = (await t.runs())[2]!;
    if (opening.status !== "succeeded") {
      expect(opening).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
        resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
      const retry = (await t.runs()).find(run => run.retryOfRunId === opening.id);
      expect.soft(retry!.scheduledRetryAt!.getTime() - opening.finishedAt!.getTime()).toBeGreaterThanOrEqual(30_000);
      await expect.poll(async () => {
        // The early orphan sweep must not stop the owner's only copy. Let each
        // recorded release retry become due without waiting out its backoff.
        await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
        await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
          '{releaseDeferral,retryAt}', to_jsonb(now() - interval '1 second'))` })
          .where(sql`${environmentLeases.heartbeatRunId} = ${opening.id} and ${environmentLeases.status} = 'active'
            and ${environmentLeases.metadata} ? 'warmCloseOwed' and ${environmentLeases.metadata} ? 'releaseDeferral'`);
        return (await pass()).status;
      }, { timeout: 60_000, interval: 500 }).toBe("succeeded");
    }
    expect(refusals).toBeGreaterThanOrEqual(times);
    expect(t.boxes.has(box!), "the box with the unsaved turn is still there").toBe(true);
    await expectSameConversation(first, [0, 1, 2]);
  }, 400_000);

  boxIt("keeps the conversation when the files of the next start come late and it waits for them", async () => {
    const first = await firstTurn();
    let late = 0;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction === "in" && to.includes("/sessions/") && ++late === 1) await new Promise(resolve => setTimeout(resolve, UNREACHABLE_MS));
      return false;
    };
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    expect(late).toBeGreaterThan(0);
    await expectSameConversation(first);
  }, 120_000);

  boxIt.each([[false, "at once"], [true, "at once"], [false, "when its session is long gone"], [true, "when its session is long gone"]] as const)("leaves the box that cannot export a completed turn before asking for another answer, stop receipt delayed: %s, the next message comes %s", async (delayed, when) => {
    const first = await firstTurn();
    const [box] = t.boxes.keys();
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out";
    await t.say("The second turn, never saved.");
    await t.drain();
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    for (let i = 0; i < 3; i++) await pass();
    const second = (await t.runs())[1]!;
    expect(second.errorCode).toBe("native_workspace_sync_out_retry_exhausted");
    const extra = `Once more, please, ${randomUUID()}.`;
    // The idle close of its old session fails twice, and this server lets it go.
    if (when !== "at once") await expect.poll(async () => {
      const left = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      return left.closed + left.busy + left.failed;
    }, { timeout: 30_000, interval: 1_000 }).toBe(0);
    await t.say(extra);
    let last = (await t.drain()).at(-1)!;
    if (delayed) await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` })
      .where(sql`${environmentLeases.issueId} = ${t.issueId} and ${environmentLeases.providerLeaseId} = ${box}`);
    for (let i = 0; i < 8 && last.status !== "succeeded"; i++) last = await pass();
    expect(t.boxes.has(box!)).toBe(true);
    expect(t.boxes.size).toBe(2);
    expect(last.status, last.error ?? "replacement").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.heard(extra)).toBe(1);
    // The first message can have its answer before the second one is written, or both go in one turn. No turn runs without one of them.
    const later = (await t.turns()).slice(2);
    expect(later.filter(turn => !turn.text!.includes(WORDS) && !turn.text!.includes(extra))).toEqual([]);
    expect(await t.answerCount()).toBe(2 + later.length);
    // The person reads once that the turn before is not in the new conversation.
    const notices = await t.db.select({ body: issueComments.body }).from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.presentation}->>'kind' = 'system_notice'`);
    expect(notices.map(n => n.body)).toEqual([expect.stringContaining("last turn couldn't be saved")]);
    // It costs nothing more and keeps its disk, with the only copy of that turn.
    for (let i = 0; i < 3; i++) {
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb, '{reusableSandboxKeptAfterReplacement,recordedAt}',
        to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text), false)` }).where(eq(environmentLeases.providerLeaseId, box!));
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    }
    expect({ runs: t.running.has(box!), there: t.boxes.has(box!) }).toEqual({ runs: false, there: true });
  }, 200_000);

  boxIt.each([false, true])("leaves a silent box after two stopped openings and answers once, earlier upload refusal: %s", async earlier => {
    t.provider.reopenRecordedFolder = true;
    const first = await firstTurn();
    let box: string | undefined, refused = false;
    if (earlier) t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    t.provider.answers = id => id !== (box ??= id);
    await t.say(WORDS, { refreshTools: true });
    const opening = (await t.drain()).at(-1)!;
    if (earlier) expect(opening.error).toContain("transfer was refused");
    const start = earlier ? 2 : 1;
    for (let i = 0; i < 12 && (await t.runs()).length < start + 3; i++) {
      await filesSaved();
      await pass();
    }
    const [miss, again, resumed] = (await t.runs()).slice(start);
    expect(again?.nativeSessionId).toBe(first.nativeSessionId);
    expect(again?.runnerProfileJson?.remoteWorkspace).toMatchObject({ providerLeaseId: box });
    expect([miss?.errorCode, again?.errorCode]).toEqual(["runner_ingress_startup_failed", "runner_ingress_startup_failed"]);
    expect(miss?.id).not.toBe(again?.id);
    expect(t.boxes.has(box!)).toBe(true);
    expect(resumed?.runnerProfileJson?.remoteWorkspace).not.toMatchObject({ providerLeaseId: box });
    expect(resumed?.status, resumed?.error ?? "third start").toBe("succeeded");
    expect(resumed?.contextSnapshot?.forceFreshSession).toBe(true);
    expect(resumed?.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.answerCount()).toBe(2);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
    expect((await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.metadata}->>'sourceRunId' = ${resumed!.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`))).toHaveLength(1);
  }, 560_000);

  boxIt.each([[false, ""], [false, "true"], [502, "true"]] as const)("leaves a silent box after two missed starts of a task's first conversation and answers once, the edge says: %s, cross-process work: '%s'", async (silence, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    t.provider.reopenRecordedFolder = true;
    let box: string | undefined;
    // 502: nothing listens in the box, and the provider's edge says so.
    t.provider.answers = id => id !== (box ??= id) || silence;
    await t.say(WORDS);
    await t.drain();
    let last = await pass();
    const [missed] = await t.runs();
    expect(missed!.runnerProfileJson?.remoteWorkspace).toMatchObject({ providerLeaseId: box });
    const [record] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, missed!.id));
    expect(record!.recoveryHistory.filter(entry => entry.reason === "runner_ingress_startup_failed")).toHaveLength(2);
    expect(record, "the second missed start ends the run").toMatchObject({ phase: "terminal_failure" });
    // Its files are saved in the meantime, by the file worker's own clock.
    await expect.poll(async () => (last = await pass()).status, { timeout: 60_000, interval: 500 }).toBe("succeeded");
    expect(await t.runs()).toHaveLength(2);
    expect(last.runnerProfileJson?.remoteWorkspace).not.toMatchObject({ providerLeaseId: box });
    expect(t.boxes.has(box!)).toBe(true);
    expect(t.boxes.size).toBe(2);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.answerCount()).toBe(1);
  }, 700_000);

  boxIt.each([
    ["two dials refused for too many requests", [429, 429], ""],
    ["two dials refused for too many requests", [429, 429], "true"],
    ["one silent start, then a dial refused for too many requests", [false, 429], "true"],
    ["a dial refused for too many requests, then one silent start", [429, false], ""],
  ] as const)("keeps the box of a task's first conversation after %s %j and answers once, cross-process work: '%s'", async (_, starts, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    t.provider.reopenRecordedFolder = true;
    const missed = async () => {
      const [first] = await t.runs();
      const [record] = first ? await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id)) : [];
      return (record?.recoveryHistory ?? []).filter(entry => entry.reason === "runner_ingress_startup_failed");
    };
    // Each refusal asks for a wait longer than the start has, so one refused dial is one missed start.
    let start = 0;
    t.provider.answers = () => starts[start] ?? true;
    await t.say(WORDS);
    await t.drain();
    let last = (await t.runs()).at(-1)!;
    for (; start < starts.length; last = await pass()) {
      const history = await missed();
      expect(history).toHaveLength(++start);
      expect(history.at(-1)!.runnerIngressSignIn).toMatchObject({ outcome: "deadline", ...(starts[start - 1] ? { httpStatus: 429 } : {}) });
    }
    expect(last.status, last.error ?? "the start after the refusals").toBe("succeeded");
    expect(await t.runs()).toHaveLength(1);
    expect(t.boxes.size).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.answerCount()).toBe(1);
  }, 700_000);

  boxIt("keeps the conversation when the next start's Runner never signs in", async () => {
    const first = await firstTurn();
    let dialled = 0;
    t.provider.answers = () => { dialled++; return false; };
    await t.say(WORDS, { refreshTools: true });
    // The start gives up at the product's own sign-in deadline, two minutes.
    let last = (await t.drain()).at(-1)!;
    expect(last).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId, errorCode: "runner_ingress_startup_failed" });
    expect(dialled).toBeGreaterThan(0);
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    t.provider.answers = () => true;
    expect((await t.holds()).find(h => h.cause === last.errorCode)).toMatchObject({ status: "active", ownerType: "system",
      evidence: { piSignInWait: "await_remote_stop" } });
    const { preTurnFailure } = await import("./pre-turn-session.js");
    const binding = { companyId: t.companyId, issueId: t.issueId, runId: last.id };
    expect(await preTurnFailure(t.db, binding)).toHaveProperty("retiredLeases");
    const workspaceId = (last.runnerProfileJson!.remoteWorkspace as { workspaceId: string }).workspaceId;
    // A copy that file recovery only read is no change. Its record must say so: one that says nothing counts as a change.
    for (const [what, metadata, released] of [["read", { applied: false }, true], ["applied", { applied: true }, false],
      ["silent", {}, false], ["empty", null, false]] as const) {
      const rollback = new Error(what);
      await expect(t.db.transaction(async tx => {
        await tx.insert(workspaceOperations).values({ companyId: t.companyId, issueId: t.issueId, heartbeatRunId: binding.runId,
          executionWorkspaceId: workspaceId, phase: "workspace_recovery_quarantine", status: "succeeded", finishedAt: new Date(), metadata });
        expect(await releaseUnchangedRemoteWorkspaceWriterById(tx, { ...binding, workspaceId, retiredAttachmentOnly: true }) !== null, what).toBe(released);
        throw rollback;
      })).rejects.toBe(rollback);
    }
    for (const changed of ["files", "lease", "stop", "other task"]) {
      const rollback = new Error(changed);
      await expect(t.db.transaction(async tx => {
        if (changed === "files") {
          await tx.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata},
            '{remoteWorkspaceUnchangedBaseline,snapshotId}', to_jsonb(${randomUUID()}::text))` }).where(eq(executionWorkspaces.id, workspaceId));
        } else if (changed === "stop") {
          await tx.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user" } }).where(eq(heartbeatRuns.id, binding.runId));
        } else if (changed === "lease") {
          await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` })
            .where(eq(environmentLeases.heartbeatRunId, binding.runId));
        } else {
          const [other] = await tx.insert(issues).values({ companyId: t.companyId, title: "A different ledger" }).returning();
          await tx.update(environmentLeases).set({ issueId: other!.id }).where(eq(environmentLeases.heartbeatRunId, binding.runId));
        }
        if (changed !== "files") expect(await preTurnFailure(tx, binding)).toBeNull();
        expect(await releaseUnchangedRemoteWorkspaceWriterById(tx, { ...binding, workspaceId, retiredAttachmentOnly: true })).toBeNull();
        throw rollback;
      })).rejects.toBe(rollback);
    }
    // Exercise the archive reader on copies. Neither the stopped Runner nor
    // its predecessor may move when the live half has conflicting evidence.
    const [box] = t.boxes.keys();
    let checked = 0;
    t.provider.beforeArchive = async (source, archive, root) => {
      const original = await readFile(source, "utf8"), previous = await readFile(archive, "utf8");
      const priorIdentity = inspectDurablePrpCheckpointHeader(await loadNativeRunnerCheckpointHeader(t.db,
        { ...binding, runId: first.id }) ?? "")!;
      const archiveKey = basename(dirname(archive)).slice("epoch-".length);
      expect(createHash("sha256").update(JSON.stringify(priorIdentity)).digest("hex").slice(0, 24)).toBe(archiveKey);
      const next = (await t.runs()).at(-1)!;
      const execution = parseNativeExecutionInput(next.runnerProfileJson!.nativeExecutionInput);
      for (const mutation of [null, { lastControllerCommandSeq: 1 }, { normalizedSessionId: randomUUID() },
        { environmentLeaseId: randomUUID() }, { lifecycle: "running" }]) {
        const dir = join(root, randomUUID()), sourcePath = join(dir, "runner-state.json");
        const archivedStatePath = join(dir, "authority-epochs", `epoch-${archiveKey}`, "runner-state.json");
        await mkdir(dirname(archivedStatePath), { recursive: true });
        const conflicting = JSON.stringify({ ...JSON.parse(original), ...mutation });
        await writeFile(sourcePath, conflicting);
        await writeFile(archivedStatePath, previous);
        const decide = (db: typeof t.db) => resolveRunnerAuthorityCollision({ sourcePath, archivedStatePath, archiveKey, priorIdentity,
          current: { db, execution }, runner: { async execute({ command, args, timeoutMs }) {
            const p = spawnSync(command, args ?? [], { encoding: "utf8", timeout: timeoutMs });
            if (p.error) throw p.error;
            return { exitCode: p.status, signal: p.signal, timedOut: false, stdout: p.stdout, stderr: p.stderr, pid: p.pid, startedAt: null };
          } } });
        if (!mutation) {
          // A foreign lease on the same box forbids the move even if both files match.
          const rollback = new Error("foreign box");
          await expect(t.db.transaction(async tx => {
            const [active] = await tx.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, next.id));
            const [other] = await tx.insert(companies).values({ name: "Other office", issuePrefix: "FTX" }).returning();
            await tx.insert(environmentLeases).values({ companyId: other!.id, provider: active!.provider,
              providerLeaseId: box, status: "expired", releasedAt: new Date() });
            expect(await decide(tx as unknown as typeof t.db)).toBeNull();
            throw rollback;
          })).rejects.toBe(rollback);
        } else if (mutation.lifecycle === "running") await expect(decide(t.db)).rejects.toThrow("runner_remote_authority_archive_failed");
        else expect(await decide(t.db)).toBeNull();
        expect(await readFile(sourcePath, "utf8")).toBe(conflicting);
        expect(await readFile(archivedStatePath, "utf8")).toBe(previous);
        checked++;
      }
    };
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass();
    expect(checked).toBe(5);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect(await t.runs()).toHaveLength(3);
    await expectSameConversation(first);
  }, 300_000);
});
