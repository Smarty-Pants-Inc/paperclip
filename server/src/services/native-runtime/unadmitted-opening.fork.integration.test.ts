// A timed-out provider still occupies its process group at the next attach. Real queue, PostgreSQL,
// Runner, object storage, sandbox namespaces and two server processes. Only the provider is scripted.
import { dirname, join } from "node:path";
import { readFile, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agentWakeupRequests, authUsers, companyMemberships, environmentLeases, heartbeatRuns, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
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
  // Through the real comment routes. In a task a comment withdraws the waiting retry, and another run takes its place.
  // Whatever that run is, it goes on in the saved conversation or leaves the task with the board.
  cases.push({ where: "task", next: "comment" }, { where: "chat", next: "comment" }, { where: "task", next: "comment, then no sandbox" },
    { where: "task", next: "comment, save lost" }, { where: "task", next: "comment, work recorded" }, { where: "task", next: "comment, save lost at launch" },
    { where: "task", next: "comment, attempt for other person" }, { where: "task", next: "comment, attempt revoked" },
    { where: "task", next: "retry stopped, comment" }, { where: "task", next: "comment by other person" },
    { where: "task", next: "comment by other person, save lost" },
    { where: "task", next: "comment with edit" }, { where: "task", next: "comment with edit, save lost" },
    { where: "task", next: "comment in long wait" }, { where: "task", next: "comment in long wait, save lost" },
    { where: "task", next: "comment, worker away" }, { where: "task", next: "comment, worker away, save lost" }, { where: "task", next: "long wait, no comment" },
    { where: "task", next: "started by hand" }, { where: "task", next: "started by hand, save lost" }, { where: "task", next: "started by hand, asked for new" },
    { where: "task", next: "person changed at allocation" });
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
      const lateFailure = next === "save lost before message" || next === "save lost at allocation" || next === "work at allocation" || next === "person changed at allocation";
      let changed = false;
      const invalidate = async () => {
        if (next === "work at allocation") await db.update(heartbeatRuns).set({
          resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb`,
        }).where(eq(heartbeatRuns.id, fallen.id));
        else if (next === "person changed at allocation") {
          const other = `other-${randomUUID()}`;
          await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
          await db.insert(companyMemberships).values({ companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
          await db.update(heartbeatRuns).set({ responsibleUserId: other }).where(inArray(heartbeatRuns.id, [first!.id, fallen.id, refused.id]));
        }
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
      const comment = next.startsWith("comment") || next === "retry stopped, comment" || next === "long wait, no comment", byHand = next.startsWith("started by hand"), timeout = comment || byHand || next.startsWith("allocation timeout");
      const failures = next.startsWith("allocation timeout twice") ? 2 : timeout ? 1 : 0;
      const withdrawn = next.startsWith("allocation timeout then") || next.endsWith("wake cancelled")
        || comment && /save lost|work recorded|attempt/.test(next);
      const onAcquire = (act: () => Promise<void>) => {
        const before = t.provider.before!;
        t.provider.before = async (method, id) => {
          await before(method, id);
          if (method !== "environmentAcquireLease") return;
          t.provider.before = before;
          await act();
        };
      };
      const noSandbox = () => onAcquire(async () => { throw Object.assign(new Error("sandbox unavailable"), { code: "ETIMEDOUT" }); });
      const loseSave = () => db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.runId, first!.id));
      let writer = owner;
      const api = express().use(express.json(), (req, _res, go) => {
        req.actor = { type: "board", source: "session", userId: writer, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as never;
        go();
      }).use("/api", issueRoutes(db, {} as never, { pluginWorkerManager: t.pluginWorkerManager })).use(errorHandler);
      const write = async (body: string) => {
        const answer = next.startsWith("comment with edit") ? await request(api).patch(`/api/issues/${issueId}`).send({ comment: body, status: "todo" })
          : await request(api).post(`/api/issues/${issueId}/comments`).send({ body, ...(chat ? { clientRequestId: randomUUID() } : {}) });
        expect(answer.status).toBeLessThan(300);
        const [saved] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, body)));
        // The route wakes the agent after its answer.
        await expect.poll(async () => (await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
          .where(sql`${agentWakeupRequests.payload}->>'commentId' = ${saved!.id}`)).length, { timeout: 30_000 }).toBeGreaterThan(0);
      };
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
      if (next === "message" || lateFailure && next !== "person changed at allocation" || next.endsWith("with message") || next.endsWith("wake cancelled")) await say("And May.");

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
        if (byHand) {
          // The retry is gone and nothing took its place. Somebody starts the agent on the task.
          await request(api).patch(`/api/issues/${issueId}`).send({ executionPolicy: {
            monitor: { nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), notes: "Look again", scheduledBy: "board" } } });
          await heartbeat.cancelRun(rows[3 + attempt]!.id, "Withdrawn", { expectedStatus: "scheduled_retry", errorCode: "scheduled_retry_superseded" });
          if (next.endsWith("save lost")) await loseSave();
          const fresh = next.endsWith("asked for new") ? { forceFreshSession: true } : {};
          await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: owner,
            payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, ...fresh } });
          const last = (await t.drain()).at(-1)!, turns = await t.turns();
          if (next.endsWith("save lost")) {
            expect(last.errorCode).toBe("native_checkpoint_resume_refused");
            expect(turns).toHaveLength(1);
          } else {
            expect(last.status, last.error ?? "by hand").toBe("succeeded");
            expect(turns.map(turn => turn.before)).toEqual([0, next.endsWith("asked for new") ? 0 : 1]);
            expect(turns[1]!.thread === turns[0]!.thread).toBe(!next.endsWith("asked for new"));
          }
          return;
        }
        if (comment) {
          if (next.includes("check saved")) expect((await request(api).patch(`/api/issues/${issueId}`).send({ executionPolicy: {
            monitor: { nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), notes: "Look again", scheduledBy: "board" } } })).status).toBe(200);
          if (next.includes("long wait")) {
            // Both quick retries find no sandbox either. The third waits in the provider's own, longer lane.
            for (let n = 0; n < 2; n++) {
              noSandbox();
              await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
              await t.drain();
            }
            expect((await t.runs()).at(-1)).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "environment_provider_wait" });
          }
          if (/^comment.*, save lost$/.test(next) && !next.includes("worker away")) await loseSave();
          if (next === "comment, work recorded") await db.update(heartbeatRuns).set({
            resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb`,
          }).where(eq(heartbeatRuns.id, fallen.id));
          if (next === "comment, attempt for other person") await db.update(heartbeatRuns).set({ responsibleUserId: "someone-else" }).where(eq(heartbeatRuns.id, empty.id));
          if (next === "comment, attempt revoked") await db.update(heartbeatRuns).set({
            resultJson: sql`${heartbeatRuns.resultJson} || '{"executionCancellation":{"state":"requested"}}'::jsonb`,
          }).where(eq(heartbeatRuns.id, empty.id));
          // A Stop withdrew this retry, no comment did. What comes next owes it nothing.
          if (next === "retry stopped, comment") await heartbeat.cancelRun(rows[3 + attempt]!.id, "Stopped");
          if (next === "comment, then no sandbox" || next.endsWith("two comments")) noSandbox();
          if (next.endsWith("at launch")) onAcquire(async () => { await loseSave(); });
          if (next.includes("worker away")) onAcquire(async () => {
            if (next.endsWith("save lost")) await loseSave();
            throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_UNAVAILABLE, message: "Worker is not running" });
          });
          if (next.startsWith("comment by other person")) {
            writer = `other-${randomUUID()}`;
            await db.insert(authUsers).values({ id: writer, name: "Other", email: `${writer}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
            await db.insert(companyMemberships).values({ companyId, principalId: writer, principalType: "user", status: "active", membershipRole: "owner" });
          }
          const waiting = next.includes("long wait") ? (await t.runs()).at(-1)! : rows[3 + attempt]!;
          if (next !== "long wait, no comment") await write("And May.");
          const now = (await t.runs()).find(run => run.id === waiting.id)!.status;
          if (next === "long wait, no comment") await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
          else if (!chat && !next.startsWith("comment with edit")) expect(now).toBe("cancelled");
          await t.drain();
          if (next.endsWith("two comments")) await write("And June.");
          if (next === "comment, worker away") await write("And June.");
          await t.drain();
          for (let n = 0; n < 3; n++) {
            await files();
            await recover(heartbeat.wakeup);
            await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
            await t.drain();
          }
        }
        await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
        await t.drain();
      }
      // The run another case inserts isn't part of the chain.
      const runs = (await t.drain()).filter(run => run.wakeupRequestId);
      if (lateFailure || next === "message") expect(runs[3]?.contextSnapshot?.requireSameSession).toBe(true);
      const prefix = ["succeeded", "failed", "failed", ...Array(failures).fill("failed")];
      if (lateFailure || withdrawn) {
        if (lateFailure) expect(changed).toBe(true);
        if (!comment) expect(runs.map(r => r.status), runs.at(-1)?.error ?? "no fresh turn").toEqual([...prefix, "failed"]);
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
          await write("And July.");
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
          for (const words of ["Check April too.", "And May.", "And July."]) expect(await t.heard(words)).toBe(1);
        }
        return;
      }
      const [opened] = await t.opens();
      const turns = (await t.turns()).map(turn => [turn.thread, turn.before]);
      if (comment) {
        // Who takes a comment along, and who gets a turn after it, is the queue's affair. It's one conversation, and nobody waits.
        expect(runs.at(-1)!.status, runs.at(-1)?.error ?? "recovery").toBe("succeeded");
        expect(turns.length).toBeGreaterThan(1);
        expect(turns).toEqual(turns.map((_, n) => [opened!.thread, n]));
      } else {
        // In a chat, a message sent while the retry waits gets its own turn after it. In a task the retry takes it along.
        const ownTurn = chat && next.endsWith("late message") ? [[opened!.thread, 2]] : [];
        expect(runs.map(r => r.status), runs.at(-1)?.error ?? "recovery").toEqual([...prefix, "succeeded", ...ownTurn.map(() => "succeeded")]);
        expect(turns).toEqual([[opened!.thread, 0], [opened!.thread, 1], ...ownTurn]);
      }
      expect(runs.at(-1)!.nativeSessionId).toBe(first!.nativeSessionId);
      expect(await t.heard("Check April too.")).toBe(1);
      expect(await t.heard("And May.")).toBe(["alone", "allocation timeout", "long wait, no comment"].includes(next) ? 0 : 1);
      expect(await t.heard("And June.")).toBe(next.endsWith("two comments") || next === "comment, worker away" ? 1 : 0);
      expect(stoppedBeforeAllocation).toBe(true);
      expect(removed).toBe(false);
      expect(t.boxes.size).toBe(2);
      expect(t.boxes.has(old!)).toBe(true);
    } finally {
      await t.close();
    }
  }, 400_000);
});
