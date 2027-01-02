// A timed-out provider still occupies its process group at the next attach. Real queue, PostgreSQL,
// Runner, object storage, sandbox namespaces and two server processes. Only the provider is scripted.
import { dirname, join } from "node:path";
import { readFile, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { personMessageAlarm } from "../person-message-alarm.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { hasConfirmedSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("a provider still present after a failed opening", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // The alarm scans the whole database, so run this before any other case leaves messages behind.
  const cases = [{ where: "task", next: "work at allocation" }];
  cases.push(...["task", "chat"].flatMap(where => ["alone", "message", "message before refusal"].map(next => ({ where, next }))));
  cases.push({ where: "task", next: "work recorded" }, { where: "task", next: "save withdrawn" });
  cases.push({ where: "task", next: "allocation timeout" }, { where: "task", next: "allocation timeout with message" },
    { where: "chat", next: "allocation timeout twice with message" }, { where: "task", next: "allocation timeout then work" });
  cases.push({ where: "task", next: "allocation timeout, late message" }, { where: "chat", next: "allocation timeout, late message" });
  // Through the real comment route. In a task a comment withdraws the waiting retry and starts a run of its own.
  cases.push({ where: "task", next: "comment" }, { where: "chat", next: "comment" }, { where: "task", next: "comment, then no sandbox" },
    { where: "task", next: "comment, save lost" }, { where: "task", next: "comment, work recorded" }, { where: "task", next: "comment, save lost at launch" },
    { where: "task", next: "comment, attempt for other person" }, { where: "task", next: "comment, attempt revoked" },
    { where: "task", next: "retry stopped, comment" });
  // With a check saved on the task, the withdrawn retry gets no follow-up. The comment starts its own run, without a link to it.
  cases.push({ where: "task", next: "comment, check saved" }, { where: "task", next: "comment, check saved, save lost" },
    { where: "task", next: "comment, check saved, two comments" });
  // None of these moves the saved pointer or the task's checkout. Each must still end at the board.
  cases.push({ where: "task", next: "allocation timeout then later run" }, { where: "task", next: "allocation timeout then run at launch" },
    { where: "task", next: "allocation timeout then other person" }, { where: "chat", next: "allocation timeout twice, wake cancelled" });
  const invalid = ["foreign stamp", "newer stamp", "unknown retention"];
  cases.push(...invalid.map(next => ({ where: "task", next })));
  for (const where of ["task", "chat"]) {
    for (const next of ["save lost before message", "save lost at allocation"]) cases.push({ where, next });
    if (where === "chat") cases.push({ where, next: "work at allocation" });
  }
  boxIt.each(cases)("requires a stopped source and the last good turn: $where, $next", async ({ where, next }) => {
    const t = await refusingSandboxTask(fixture, next === "unknown retention" ? { providerKey: "other" } : {});
    const { db, issueId, companyId, agentId, owner, environmentId, heartbeat } = t;
    try {
      const other = await t.otherServer();
      t.provider.reopenRecordedFolder = true;
      const chat = where === "chat";
      if (chat) await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" })
        .where(eq(issues.id, issueId));
      const say = (words: string) => t.say(words, { refreshTools: true, ...(chat ? { conversationSessionGeneration: 0 } : {}) });
      await say("Check March.");
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      if (chat) await closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" });
      await expect.poll(async () => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
        .map(row => row.status), { timeout: 30_000 }).toContain("current");

      const [old] = t.boxes.keys();
      let stoppedBeforeAllocation = false, removed = false;
      t.provider.before = async (method, id) => {
        if (method === "environmentDestroyLease" && id === old) removed = true;
        if (method !== "environmentAcquireLease") return;
        const leases = await db.select().from(environmentLeases).where(eq(environmentLeases.issueId, issueId));
        stoppedBeforeAllocation = leases.some(l => l.providerLeaseId === old && l.status === "released"
          && l.leasePolicy === "retain_on_failure" && hasConfirmedSandboxStopAndRetain(l));
      };
      await t.holdNextResume();
      await say("Check April too.");
      const fallen = (await t.drain()).at(-1)!;
      expect(fallen, fallen.error ?? "fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
      // Reproduce a failed startup whose process group is still present, without a hung disk.
      // The provider fixture retains its failed launch using a live PID in that box. Leave the
      // controller journal, Runner state, admission check and refusal completely untouched.
      const failedJournal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: fallen.id });
      const retired = [...failedJournal!.records.values()].map(value => JSON.parse(value).envelope?.payload?.payload)
        .find(payload => payload?.code === "provider_startup_retired");
      expect(retired?.startup).toMatchObject({ phase: "initialization_failed", failedStage: "thread_open", noReply: true });
      t.provider.beforeArchive = async live => {
        if (JSON.parse(await readFile(live, "utf8")).runId !== fallen.id) return;
        t.provider.beforeArchive = undefined;
        // Late evidence defeats the keep even if recovery already selected the right thread.
        if (next === "work recorded") await db.update(heartbeatRuns).set({
          resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb`,
        }).where(eq(heartbeatRuns.id, fallen.id));
        if (next === "save withdrawn") await db.update(nativeHarnessBackups).set({ status: "superseded" })
          .where(eq(nativeHarnessBackups.runId, first!.id));
        if (next === "foreign stamp" || next === "newer stamp") {
          const stamp = next === "foreign stamp" ? { sessionScopeSha256: "a".repeat(64) } : { completedAt: "2099-01-01T00:00:00.000Z" };
          const current = (await t.runs())[2]!;
          const changed = await db.update(environmentLeases).set({
            metadata: sql`jsonb_set(${environmentLeases.metadata}, '{nativeHarnessBackup}',
              (${environmentLeases.metadata}->'nativeHarnessBackup') || ${JSON.stringify({ ...stamp, manifestSha256: "sha256:" + "b".repeat(64) })}::jsonb)`,
          }).where(eq(environmentLeases.heartbeatRunId, current.id)).returning({ id: environmentLeases.id });
          expect(changed).toHaveLength(1);
        }
        const provider = join(dirname(live), "codex-provider-state.json"), pid = t.boxes.get(old!)!.pid;
        const state = JSON.parse(await readFile(provider, "utf8"));
        await writeFile(provider, JSON.stringify({ ...state, startupAttempt: { ...retired.startup, processId: pid, processGroupId: pid } }));
      };

      const files = async () => {
        await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await heartbeat.drainActiveRunExecutions();
        await Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { pluginWorkerManager: t.pluginWorkerManager }),
          heartbeat.resumeRemoteStopComments, true) ?? []);
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      };
      const recover = async (wake: typeof heartbeat.wakeup) => {
        await settleUnrecoverableExecutions(db, new Date(Date.now() + 60_000));
        await deliverReconciledExecutions(db, wake);
      };
      if (next === "message before refusal") await say("And May.");
      await expect.poll(async () => {
        await files();
        if ((await t.runs()).length < 3) await recover(other.wakeup as never);
        return (await t.runs())[2]?.finishedAt != null;
      }, { timeout: 180_000, interval: 1_000 }).toBe(true);
      const refused = (await t.runs())[2]!;
      const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: refused.id });
      expect(journal?.workCommandIds, refused.error ?? "one refused attach only").toHaveLength(1);
      expect(JSON.parse(journal!.records.get("command:1")!)).toMatchObject({ type: "run.attach", status: "failed",
        result: { result: { code: "command_execution_failed", message: "provider startup ownership remains unadmitted" } } });
      // A message that already arrived can win delivery in the same pass that observes the refusal.
      if (next !== "message before refusal") expect(await t.heard("Check April too.")).toBe(0);
      if (next === "work recorded" || next === "save withdrawn" || invalid.includes(next)) {
        expect(refused.errorCode).toBe("native_checkpoint_resume_refused");
        await files();
        await Promise.all([recover(heartbeat.wakeup), other.recover()]);
        expect(await t.drain()).toHaveLength(3);
        expect((await t.holds()).some(h => h.cause === refused.errorCode && h.status === "active" && h.ownerType === "board")).toBe(true);
        expect(t.boxes.size).toBe(1);
        return;
      }
      const lateFailure = next === "save lost before message" || next === "save lost at allocation" || next === "work at allocation";
      let changed = false;
      const invalidate = async () => {
        if (next === "work at allocation") await db.update(heartbeatRuns).set({
          resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb`,
        }).where(eq(heartbeatRuns.id, fallen.id));
        else await db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.runId, first!.id));
        changed = true;
      };
      if (next === "save lost before message") await invalidate();
      if (lateFailure && !changed) {
        const before = t.provider.before!;
        t.provider.before = async (method, id) => {
          await before(method, id);
          if (method === "environmentAcquireLease" && !changed) await invalidate();
        };
      }
      const comment = next.startsWith("comment") || next === "retry stopped, comment", timeout = comment || next.startsWith("allocation timeout");
      const failures = next.startsWith("allocation timeout twice") ? 2 : timeout ? 1 : 0;
      const withdrawn = next.startsWith("allocation timeout then") || next.endsWith("wake cancelled")
        || comment && /save lost|work recorded|attempt/.test(next);
      const loseSave = () => db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.runId, first!.id));
      const api = express().use(express.json(), (req, _res, go) => {
        req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as never;
        go();
      }).use("/api", issueRoutes(db, {} as never, { pluginWorkerManager: t.pluginWorkerManager })).use(errorHandler);
      const write = async (body: string) => expect((await request(api).post(`/api/issues/${issueId}/comments`)
        .send({ body, ...(chat ? { clientRequestId: randomUUID() } : {}) })).status).toBe(201);
      // Another run worked on the task, after the retry was made.
      const laterRun = async () => {
        const at = new Date();
        await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, responsibleUserId: owner, status: "succeeded",
          invocationSource: "automation", startedAt: at, finishedAt: at, contextSnapshot: { issueId }, resultJson: { firstTurnDispatchCommitted: true } });
      };
      if (timeout) {
        let remaining = failures;
        const before = t.provider.before!;
        t.provider.before = async (method, id) => {
          await before(method, id);
          if (method === "environmentAcquireLease") {
            if (--remaining === 0) t.provider.before = before;
            throw Object.assign(new Error("sandbox unavailable"), { code: "ETIMEDOUT" });
          }
        };
      }
      if (next === "message" || lateFailure || next.endsWith("with message") || next.endsWith("wake cancelled")) await say("And May.");

      await expect.poll(async () => {
        await files();
        if (timeout) await recover(heartbeat.wakeup);
        else await Promise.all([recover(heartbeat.wakeup), other.recover()]);
        const runs = await t.drain();
        return runs[3]?.finishedAt != null || (await t.holds()).some(h => h.status === "active" && h.ownerType === "board");
      }, { timeout: 180_000, interval: 1_000 }).toBe(true);
      await Promise.all([recover(heartbeat.wakeup), other.recover()]);
      for (let attempt = 1; attempt <= failures; attempt++) {
        const rows = await t.runs(), empty = rows[2 + attempt]!;
        expect(empty).toMatchObject({ status: "failed", errorCode: "environment_provider_unavailable" });
        expect(rows[3 + attempt]).toMatchObject({ status: "scheduled_retry", retryOfRunId: empty.id,
          scheduledRetryAttempt: attempt, contextSnapshot: { requireSameSession: true } });
        expect(t.boxes.size).toBe(1);
        if (next === "allocation timeout then work") await db.update(heartbeatRuns).set({
          resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb`,
        }).where(eq(heartbeatRuns.id, empty.id));
        if (next === "allocation timeout then later run") await laterRun();
        if (next === "allocation timeout then run at launch") {
          const before = t.provider.before!;
          t.provider.before = async (method, id) => {
            await before(method, id);
            if (method !== "environmentAcquireLease") return;
            t.provider.before = before;
            await laterRun();
          };
        }
        if (next === "allocation timeout then other person") await db.update(heartbeatRuns).set({ responsibleUserId: "someone-else" })
          .where(eq(heartbeatRuns.id, refused.id));
        if (next.endsWith("wake cancelled") && attempt === 2) await db.update(agentWakeupRequests)
          .set({ status: "cancelled", error: "scheduled_retry_superseded" }).where(eq(agentWakeupRequests.id, empty.wakeupRequestId!));
        if (next === "allocation timeout, late message") await say("And May.");
        if (comment) {
          if (next.includes("check saved")) expect((await request(api).patch(`/api/issues/${issueId}`).send({ executionPolicy: {
            monitor: { nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), notes: "Look again", scheduledBy: "board" } } })).status).toBe(200);
          if (next === "comment, save lost" || next === "comment, check saved, save lost") await loseSave();
          if (next === "comment, work recorded") await db.update(heartbeatRuns).set({
            resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb`,
          }).where(eq(heartbeatRuns.id, fallen.id));
          if (next === "comment, attempt for other person") await db.update(heartbeatRuns).set({ responsibleUserId: "someone-else" }).where(eq(heartbeatRuns.id, empty.id));
          if (next === "comment, attempt revoked") await db.update(heartbeatRuns).set({
            resultJson: sql`${heartbeatRuns.resultJson} || '{"executionCancellation":{"state":"requested"}}'::jsonb`,
          }).where(eq(heartbeatRuns.id, empty.id));
          // A Stop withdrew this retry, no comment did. What comes next owes it nothing.
          if (next === "retry stopped, comment") await heartbeat.cancelRun(rows[3 + attempt]!.id, "Stopped");
          const before = t.provider.before!;
          if (next === "comment, then no sandbox" || next.endsWith("two comments") || next.endsWith("at launch")) t.provider.before = async (method, id) => {
            await before(method, id);
            if (method !== "environmentAcquireLease") return;
            t.provider.before = before;
            if (next.endsWith("at launch")) await loseSave();
            else throw Object.assign(new Error("sandbox unavailable"), { code: "ETIMEDOUT" });
          };
          await write("And May.");
          // The route starts the run after its answer.
          if (!chat) await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBe(6);
          if (next.includes("check saved")) expect((await t.runs())[5]!.retryOfRunId).toBeNull();
          await t.drain();
          if (next.endsWith("two comments")) {
            expect((await t.runs()).at(-1)!.status).toBe("scheduled_retry");
            await write("And June.");
            await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBe(8);
            await t.drain();
          }
        }
        await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
        await t.drain();
      }
      // The run another case inserts isn't part of the chain.
      const runs = (await t.drain()).filter(run => run.wakeupRequestId);
      if (lateFailure || next === "message") expect(runs[3]?.contextSnapshot?.requireSameSession).toBe(true);
      const prefix = ["succeeded", "failed", "failed", ...Array(failures).fill("failed"), ...(comment && !chat ? ["cancelled"] : []),
        ...(next === "comment, then no sandbox" ? ["failed"] : next.endsWith("two comments") ? ["failed", "cancelled"] : [])];
      if (lateFailure || withdrawn) {
        if (lateFailure) expect(changed).toBe(true);
        expect(runs.map(r => r.status), runs.at(-1)?.error ?? "no fresh turn").toEqual([...prefix, "failed"]);
        expect(runs.at(-1)!.errorCode).toBe("native_checkpoint_resume_refused");
        if (!chat && next === "work at allocation") {
          const { startForSavedAnswer } = await import("../../routes/issues.js");
          const alarm = personMessageAlarm(db, { wakeup: heartbeat.wakeup,
            startForAnswer: input => startForSavedAnswer(db, heartbeat, input) });
          for (const seconds of [90, 360]) {
            expect((await alarm.look(new Date(Date.now() + seconds * 1000))).held).toBeGreaterThan(0);
            await heartbeat.resumeDeferredExecutionReceipts({ companyId });
            expect((await t.drain()).map(r => r.id)).toEqual(runs.map(r => r.id));
          }
        }
        expect((await t.holds()).some(h => h.status === "active" && h.ownerType === "board" && h.cause === runs.at(-1)!.errorCode)).toBe(true);
        expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status).toBe("blocked");
        expect(await t.turns()).toHaveLength(1);
        expect(await t.heard("And May.")).toBe(0);
        expect(await t.heard("Check April too.")).toBe(0);
        if (comment) {
          // The task isn't a dead end: what the person writes next is the decision. Everything is heard once.
          await write("And June.");
          await expect.poll(async () => {
            await files();
            await recover(heartbeat.wakeup);
            await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
            return (await t.drain()).at(-1)!.status;
          }, { timeout: 120_000, interval: 1_000 }).toBe("succeeded");
          const turns = await t.turns();
          expect(turns).toHaveLength(2);
          // With the save whole and no work found, their decision can still go on in the saved conversation. Otherwise a new one starts.
          const same = next.startsWith("comment, attempt");
          expect(turns[1]!.before).toBe(same ? 1 : 0);
          expect(turns[1]!.thread === turns[0]!.thread).toBe(same);
          for (const words of ["Check April too.", "And May.", "And June."]) expect(await t.heard(words)).toBe(1);
        }
        return;
      }
      const [opened] = await t.opens();
      // In a chat, a message sent while the retry waits gets its own turn after it. In a task the retry takes it along.
      const ownTurn = chat && (comment || next.endsWith("late message")) ? [[opened!.thread, 2]] : [];
      expect(runs.map(r => r.status), runs.at(-1)?.error ?? "recovery").toEqual([...prefix, "succeeded", ...ownTurn.map(() => "succeeded")]);
      expect(runs.at(-1)!.nativeSessionId).toBe(first!.nativeSessionId);
      expect((await t.turns()).map(turn => [turn.thread, turn.before])).toEqual([[opened!.thread, 0], [opened!.thread, 1], ...ownTurn]);
      expect(await t.heard("Check April too.")).toBe(1);
      expect(await t.heard("And May.")).toBe(next === "alone" || next === "allocation timeout" ? 0 : 1);
      expect(stoppedBeforeAllocation).toBe(true);
      expect(removed).toBe(false);
      expect(t.boxes.size).toBe(2);
      expect(t.boxes.has(old!)).toBe(true);
    } finally {
      await t.close();
    }
  }, 400_000);
});
