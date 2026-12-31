import { spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { and, asc, eq, sql } from "drizzle-orm";
import { WebSocketServer } from "ws";
import express from "express";
import request from "supertest";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createAgentLifecycle, configureAgentLifecycle } from "../agent-lifecycle.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import { DurablePrpControlPlane, type DurablePrpCheckpoint, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { detachNativeSessionsForRestart, nativeSessionFailureSourceCode, REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT } from "./native-session-executor.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { assertPreTurnRetrySession } from "./pre-turn-session.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { describeEmbeddedPostgres, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { ensureFreshContinuation, nativeSessionUntouchedBySourceRun } from "../fresh-continuation-fallback.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { writeDeferredExecutionWait } from "../deferred-execution-wait.js";
import { requestTaskRetry } from "../task-retry.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { issueService } from "../issues.js";
import { retireSandboxRunnerPortHolders } from "./sandbox-runner-port-holders.js";
import { verifiedTurnSignalSequence } from "./native-tool-receipt-limit.js";
import { NATIVE_TOOL_CALL_LIMIT_NOTICE } from "./native-tool-call-limit.js";
import { runRemoteProviderVerification } from "./remote-provider-pack.js";
import { next, neverAttached, refuseRetirement, remoteWriter, saveCommentBeforeRelease, type Task } from "../../__tests__/helpers/pre-turn-retry-fixture.js";

describeEmbeddedPostgres("a failed start never spent a turn of the saved conversation", () => {
  const open = piConversationFixture();
  // Use the same disposable key from the opening turn through the last checkpoint read.
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex")); });
  afterEach(() => { vi.unstubAllEnvs(); });

  realProcessIt.each([
    ["resume", "task Retry"], ["replaced", "handed-back task Retry"], ["replaced", "task message"],
    ["resume", "task message"], ["replaced", "task reassigned"], ["replaced", "task unowned"],
    ["replaced", "HTTP owner"], ["replaced", "HTTP owner after Done"], ["replaced", "HTTP reassigned"],
    ["replaced", "HTTP owner in progress"], ["replaced", "HTTP reassigned in progress"],
    ["replaced", "HTTP discard latest"], ["replaced", "HTTP discard both"], ["replaced", "HTTP non-member"],
    ["replaced", "HTTP suspended before resume"], ["replaced", "HTTP done before resume"],
  ] as ReadonlyArray<readonly [string, string]>)("upgrade with a saved comment from the previous writer: %s via %s", async (mode, carrier) => {
    const resolvedWait = carrier.endsWith("wait");
    const http = carrier.startsWith("HTTP");
    const ordinary = http || ["task message", "task reassigned", "task unowned"].includes(carrier);
    const t = await open(ordinary ? undefined : "chat", carrier.endsWith("task Retry") || ordinary);
    const { db, issueId, companyId, agentId, heartbeat } = t;
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed?.resultJson?.failureCause).toBe("native_predecessor_retirement_unproven");
    const waiting = await saveCommentBeforeRelease(t, failed!.id, !carrier.endsWith("task Retry"));
    const decision = await ensureFreshContinuation(db, { companyId, runId: failed!.id, trigger: "recovery_refused" });
    expect(decision).toMatchObject({ kind: "continued", delivery: "saved_input" });
    if (decision.kind !== "continued") return;
    const [old] = carrier === "pinned wait"
      ? await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, decision.recoveryActionId))
      : await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,preTurnWriter}'` })
        .where(eq(issueRecoveryActions.id, decision.recoveryActionId)).returning();
    expect(old!.evidence).toMatchObject({ freshContinuation: { session: "kept", delivery: "saved_input" }, continuationDelivery: "not_requested" });
    if (resolvedWait) await writeDeferredExecutionWait(db, { companyId, requestId: waiting.id }, {
      reason: "execution_recovery", recoveryActionId: old!.id, message: "Waiting for the earlier run." });
    const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    if (mode !== "resume") expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
    if (mode === "replaced") await db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    if (ordinary) {
      const send = async (person: string, body: string) => {
        const comment = await issueService(db).addComment(issueId, body, { userId: person });
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: person, payload: { issueId, commentId: comment.id, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" } });
        return t.drain();
      };
      const boardRequest = (person: string) => {
        const app = express();
        app.use(express.json());
        app.use(async (req, _res, next) => {
          const memberships = await db.select({ companyId: companyMemberships.companyId }).from(companyMemberships).where(and(
            eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, person), eq(companyMemberships.status, "active")));
          req.actor = { type: "board", source: "session", userId: person, companyIds: memberships.map(row => row.companyId) };
          next();
        });
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(t.root, "http-storage")))));
        app.use(errorHandler);
        return request(app);
      };
      const moveStatus = async (person: string, status: string) => {
        const response = await boardRequest(person).patch(`/api/issues/${issueId}`).send({ status });
        expect(response.status, response.body.error).toBe(200);
        const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
        expect(task?.status).toBe(status);
      };
      const postReply = async (person: string, body: string, reason: string) => {
        const response = await boardRequest(person).post(`/api/issues/${issueId}/comments`).send({ body, clientRequestId: randomUUID() });
        expect(response.status, response.body.error).toBe(201);
        await waitForCondition("comment route committed its deferred receipt", async () => {
          const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'commentId' = ${response.body.id}`));
          if (!receipt) return false;
          expect(receipt).toMatchObject({ reason, requestedByActorId: person });
          return true;
        });
        return String(response.body.id);
      };
      const post = async (person: string, body: string, reason: string) => {
        await postReply(person, body, reason);
        return t.drain();
      };
      const sent = await send(t.owner, "Check May too.");
      const [original] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
      if (mode === "resume") {
        expect(sent.at(-1)?.status).toBe("succeeded");
        expect(sent.at(-1)?.nativeSessionId).toBe(t.first.nativeSessionId);
        expect(sent.at(-1)?.contextSnapshot?.preTurnRetrySession).toMatchObject({ id: pointer!.id, receivingRunId: sent.at(-1)!.id });
        expect(original?.runId).toBe(sent.at(-1)?.id);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      } else {
        expect.soft(await t.opens()).toEqual(["thread/start:-"]);
        expect(original).toMatchObject({ status: "deferred_issue_execution", runId: null });
        expect(sent).toHaveLength(2);
        const [held] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
        expect(held?.outcome).toBe("blocked");
        expect(held?.nextAction).toMatch(/responsible/i);
        if (carrier === "HTTP non-member") {
          const outsider = randomUUID();
          await db.insert(authUsers).values({ id: outsider, name: "Other", email: `${outsider}@example.test`,
            createdAt: new Date(), updatedAt: new Date() });
          const response = await boardRequest(outsider).post(`/api/issues/${issueId}/comments`).send({ body: "Not my task." });
          expect([403, 404]).toContain(response.status);
          expect(await t.drain()).toHaveLength(2);
          expect(await t.opens()).toEqual(["thread/start:-"]);
          expect(await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorUserId, outsider)))).toHaveLength(0);
          return;
        }
        const suspended = carrier === "HTTP suspended before resume";
        const done = carrier === "HTTP done before resume";
        if (carrier.startsWith("HTTP discard") || suspended || done) {
          const lifecycle = createAgentLifecycle(db);
          const manager = createPluginWorkerManager();
          const work = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
          try {
            await lifecycle.pauseAgent(agentId);
            await work.process(agentId);
            const state = async () => (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!.lifecycleState;
            expect(await state()).toBe("paused");
            const firstReply = await postReply(t.owner, "Check June too.", "issue_reopened_via_comment");
            await moveStatus(t.owner, "in_progress");
            const secondReply = await postReply(t.owner, "Check July too.", "issue_commented");
            const discard = async (commentId: string) => {
              // Cancel this comment, not the first visible queue (the earlier saved input).
              const removed = await boardRequest(t.owner).delete(`/api/issues/${issueId}/comments/${commentId}?mode=cancel`);
              expect(removed.status, removed.body.error).toBe(200);
              const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
                sql`${agentWakeupRequests.payload}->>'commentId' = ${commentId}`));
              expect(wake).toMatchObject({ status: "cancelled", runId: null });
            };
            if (done) await moveStatus(t.owner, "done");
            else if (suspended) {
              await db.update(companyMemberships).set({ status: "suspended" }).where(and(eq(companyMemberships.companyId, companyId),
                eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, t.owner)));
            } else {
              await discard(secondReply);
              if (carrier === "HTTP discard both") await discard(firstReply);
            }
            await lifecycle.resumeAgent(agentId);
            await work.process(agentId);
            expect(await state()).toBe("ready");
            await heartbeat.resumeDeferredExecutionReceipts({ companyId });
            const runs = await t.drain();
            const [originalWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
            if (done) {
              expect(runs).toHaveLength(2);
              expect(await t.opens()).toEqual(["thread/start:-"]);
            } else if (carrier === "HTTP discard both" || suspended) {
              expect(runs).toHaveLength(2);
              expect(originalWake).toMatchObject({ status: "deferred_issue_execution", runId: null });
              expect(await t.opens()).toEqual(["thread/start:-"]);
            } else {
              expect(runs[2]?.status).toBe("succeeded");
              expect(originalWake?.runId).toBe(runs[2]?.id);
              expect((await t.opens())[1]).toBe("thread/start:-");
              const inputs = runs.slice(2).flatMap(row => row.contextSnapshot?.wakeCommentIds ?? []);
              expect(inputs.filter(id => id === firstReply)).toHaveLength(1);
              expect(inputs).not.toContain(secondReply);
            }
          } finally {
            await work.stop();
            await manager.stopAll();
          }
          return;
        }
        let person = t.owner;
        if (carrier !== "task message" && !carrier.startsWith("HTTP owner")) {
          person = randomUUID();
          await db.insert(authUsers).values({ id: person, name: "Next", email: `${person}@example.test`,
            createdAt: new Date(), updatedAt: new Date() });
          await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person,
            membershipRole: "operator", status: "active" });
          await db.update(issues).set({ responsibleUserId: carrier === "task unowned" ? null : person }).where(eq(issues.id, issueId));
          // A board user moves the handed-back task blocked -> in_progress before anyone replies.
          if (carrier === "HTTP reassigned in progress") await moveStatus(t.owner, "in_progress");
          expect(await (http ? post(t.owner, "From the previous person.",
            carrier === "HTTP reassigned" ? "issue_reopened_via_comment" : "issue_commented") :
            send(t.owner, "From the previous person."))).toHaveLength(2);
          if (http) {
            const [heldAfterOutsider] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
            expect(heldAfterOutsider?.evidence).not.toHaveProperty("savedSessionReplyCommentId");
          }
          expect(await t.opens()).toEqual(["thread/start:-"]);
          if (carrier === "task unowned") return;
        } else if (carrier === "HTTP owner in progress") {
          await moveStatus(t.owner, "in_progress");
        } else if (carrier === "HTTP owner after Done") {
          await moveStatus(t.owner, "done");
          expect(await t.drain()).toHaveLength(2);
        }
        const released = http ? await post(person, "Continue on a new thread.",
          carrier === "HTTP owner" || carrier === "HTTP owner after Done" ? "issue_reopened_via_comment" : "issue_commented") : await send(person, "Continue on a new thread.");
        expect(released[2]?.status).toBe("succeeded");
        expect(released[2]?.nativeSessionId).not.toBe(t.first.nativeSessionId);
        expect((await t.opens())[1]).toBe("thread/start:-");
        const [delivered] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
        expect(delivered?.runId).toBe(released[2]?.id);
        if (http) {
          const [reply] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
            eq(issueComments.authorUserId, person), eq(issueComments.body, "Continue on a new thread.")));
          const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
          expect(action?.evidence.savedSessionReplyCommentId).toBe(reply?.id);
        }
      }
      return;
    }
    if (carrier.endsWith("task Retry")) {
      if (carrier === "handed-back task Retry") {
        expect(await t.drain()).toHaveLength(2);
        const [handback] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
        expect(handback?.evidence.continuationDelivery).toBe("exhausted");
      }
      const request = () => requestTaskRetry({ db, companyId, issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: failed!.id, idempotencyKey: randomUUID() });
      if (carrier === "handed-back task Retry") {
        await expect(request()).rejects.toMatchObject({ status: 409, details: { code: "saved_session_unverified" } });
        expect(await t.drain()).toHaveLength(2);
        expect(await t.opens()).toEqual(["thread/start:-"]);
        return;
      }
      const retry = await request();
      expect(retry.accepted, JSON.stringify(retry)).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, retry.requestId!);
      const attempts = await t.drain();
      if (mode === "resume") {
        expect(attempts.at(-1)?.status).toBe("succeeded");
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      } else {
        expect.soft(await t.opens()).toEqual(["thread/start:-"]);
        expect.soft(await readFile(t.turns, "utf8")).toBe("turn\n");
        const [pending] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
        expect(pending).toMatchObject({ status: "deferred_issue_execution", runId: null });
        const [refused] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!));
        expect(refused).toMatchObject({ status: "failed", runId: null, error: "saved_session_unverified" });
        expect(attempts).toHaveLength(2);
      }
      return;
    }
    // A resolved wait can be returned once when admission itself reopens the task.
    // The next sweep must see the original writer, not a newly created pointer.
    if (resolvedWait) await t.drain();
    const runs = carrier === "newer send" ? await next(t, failed!.id, "comment") : await t.drain();
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting!.id));
    if (mode === "resume") {
      if (carrier === "newer send") {
        expect(runs[2]).toMatchObject({ status: "succeeded", contextSnapshot: { preTurnRetrySession: { id: pointer!.id, receivingRunId: runs[2]!.id } } });
        expect(runs[2]!.id).toBe(wake?.runId);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
        return;
      }
      const resumed = runs.at(-1)!;
      expect(wake).toMatchObject({ reason: resolvedWait ? "issue_commented" : "issue_execution_promoted", runId: resumed.id });
      expect(resumed).toMatchObject({ status: "succeeded", contextSnapshot: { preTurnRetrySession: { id: pointer!.id, receivingRunId: resumed.id } } });
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    } else {
      expect(await t.opens()).toEqual(["thread/start:-"]);
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(task?.status).toBe("blocked");
      expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect(runs).toHaveLength(2);
      const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
      expect(action).toMatchObject({ outcome: "blocked", evidence: { continuationDelivery: "exhausted" } });
      expect(action?.nextAction).toMatch(/conversation/);
      expect(await t.drain()).toHaveLength(2);
      const notices = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
        eq(issueComments.authorType, "system"), eq(issueComments.body, action!.nextAction)));
      expect(notices).toHaveLength(1);
      if (carrier === "other actor") {
        const other = randomUUID();
        await db.insert(authUsers).values({ id: other, name: "Another member", email: `${other}@example.test`,
          createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other,
          membershipRole: "operator", status: "active" });
        await expect(requestTaskRetry({ db, companyId, issueId, actorId: other, actorSource: "session",
          observedRunId: failed!.id, idempotencyKey: randomUUID() })).rejects.toMatchObject({ status: 403 });
        const [wrong] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: other,
          body: "Continue the check." }).returning();
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: other, payload: { issueId, commentId: wrong!.id },
          contextSnapshot: { issueId, taskKey: issueId, commentId: wrong!.id, wakeCommentId: wrong!.id, source: "issue.comment" } });
        expect(await t.drain()).toHaveLength(2);
        expect(await t.opens()).toEqual(["thread/start:-"]);
        return;
      }
      // The owner's new message after the notice continues each waiting message
      // once in order, on a new thread, not the unverified one.
      if (carrier === "reset command") {
        const command = await issueService(db).addComment(issueId, "/new", { userId: t.owner }, { clientRequestId: randomUUID() });
        await deliverConversationComments(db, task!, heartbeat.wakeup);
        const reset = await t.drain();
        expect(await t.opens()).toEqual(["thread/start:-"]);
        expect(await readFile(t.turns, "utf8")).toBe("turn\n");
        expect(reset.at(-1)?.resultJson?.conversationReset).toBe(true);
        const [boundary] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(boundary?.conversationBoundaryCommentId).toBe(command.id);
        return;
      }
      if (carrier.startsWith("callback lost")) {
        // A pre-upgrade hand-back still has the old hold's wait reason.
        if (carrier === "callback lost on legacy wait") await writeDeferredExecutionWait(db, { companyId, requestId: waiting.id }, {
          reason: "execution_recovery", recoveryActionId: old!.id, message: "Waiting for the earlier run." });
        // Fail the new run's INSERT, not receipt admission. The wake has
        // committed before the post-commit callback tries to dispatch it.
        await db.execute(sql.raw(`create or replace function reject_new_run() returns trigger language plpgsql as $$ begin
          raise exception 'controller left after receipt commit'; end $$;
          create trigger reject_new_run before insert on heartbeat_runs for each row execute function reject_new_run()`));
        try {
          const comment = await issueService(db).addComment(issueId, "Continue after the update.", { userId: t.owner }, { clientRequestId: randomUUID() });
          await deliverConversationComments(db, task!, heartbeat.wakeup);
          const [signal] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${comment.id}`)));
          expect(signal).toMatchObject({ status: "deferred_issue_execution", runId: null });
          expect(await t.runs()).toHaveLength(2);
          if (carrier === "callback lost then withdrawn") await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id));
          if (carrier === "callback lost then discarded") await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
            .where(eq(agentWakeupRequests.id, signal!.id));
        } finally { await db.execute(sql`drop trigger reject_new_run on heartbeat_runs`); }
        if (carrier.includes("then")) {
          expect(await t.drain()).toHaveLength(2);
          expect(await t.opens()).toEqual(["thread/start:-"]);
          return;
        }
      } else await next(t, failed!.id, "comment");
      const after = (await t.drain()).slice(2);
      const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, issueId),
        eq(issueComments.authorUserId, t.owner))).orderBy(asc(issueComments.createdAt));
      expect(comments.length).toBe(carrier === "newer send" ? 3 : 2);
      expect(after.map(row => row.contextSnapshot?.wakeCommentId)).toEqual(comments.map(row => row.id));
      expect(after.every(row => row.status === "succeeded" && row.nativeSessionId === after[0]!.nativeSessionId)).toBe(true);
      expect.soft(after[0]!.nativeSessionId).not.toBe(t.first.nativeSessionId);
      expect(await t.opens()).toEqual(["thread/start:-", "thread/start:-", ...comments.slice(1).map(() => t.resume)]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\n".repeat(comments.length + 1));
    }
  }, 60_000);


  realProcessIt("an in_progress reply without a live saved-input receipt is not recorded", async () => {
    const t = await open(undefined, true);
    const { db, issueId, companyId, agentId, heartbeat } = t;
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed?.resultJson?.failureCause).toBe("native_predecessor_retirement_unproven");
    const waiting = await saveCommentBeforeRelease(t, failed!.id);
    const decision = await ensureFreshContinuation(db, { companyId, runId: failed!.id, trigger: "recovery_refused" });
    expect(decision).toMatchObject({ kind: "continued", delivery: "saved_input" });
    if (decision.kind !== "continued") return;
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,preTurnWriter}'` })
      .where(eq(issueRecoveryActions.id, decision.recoveryActionId));
    const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
    await db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    expect(await next(t, failed!.id, "comment")).toHaveLength(2);
    const [handback] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, decision.recoveryActionId));
    expect(handback).toMatchObject({ outcome: "blocked", evidence: { continuationDelivery: "exhausted" } });
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, waiting.id));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [companyId] };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(t.root, "http-storage")))));
    app.use(errorHandler);
    expect((await request(app).patch(`/api/issues/${issueId}`).send({ status: "in_progress" })).status).toBe(200);
    const reply = await request(app).post(`/api/issues/${issueId}/comments`).send({
      body: "Continue on a new thread.", clientRequestId: randomUUID() });
    expect(reply.status, reply.body.error).toBe(201);
    const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, decision.recoveryActionId));
    expect(after?.evidence).not.toHaveProperty("savedSessionReplyCommentId");
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(task?.status).toBe("in_progress");
  }, 60_000);

  realProcessIt("the kept provider thread survives an idle close and a failed attachment", async () => {
    const t = await open("chat", true, true);
    expect(t.closed).toEqual([t.first.id]);
    const id = await neverAttached(t);
    const runs = await next(t, id, "comment");
    expect(runs[2]?.status, runs[2]?.error ?? "continued").toBe("succeeded");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);


  realProcessIt("after the retried turn reaches its tool cap, its successor resumes the new writer", async () => {
    const t = await open(undefined, true);
    const id = await neverAttached(t);
    await writeFile(t.mode, "cap");
    const [, , retried, scheduled] = await next(t, id, "system");
    expect(retried?.contextSnapshot?.preTurnRetrySession).toMatchObject({ lastRunId: t.first.id, receivingRunId: retried?.id });
    const [result] = await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, retried!.id));
    expect(await verifiedTurnSignalSequence(t.db, retried!, result!.turnId, NATIVE_TOOL_CALL_LIMIT_NOTICE)).not.toBeNull();
    expect(scheduled).toMatchObject({ status: "scheduled_retry", retryOfRunId: retried!.id, scheduledRetryReason: "pi_tool_call_limit_reached" });
    const [writer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    expect(writer?.lastRunId).toBe(retried!.id);
    await writeFile(t.mode, "ok");
    await t.heartbeat.promoteDueScheduledRetries(scheduled!.scheduledRetryAt!);
    const continued = (await t.drain()).find(run => run.id === scheduled!.id);
    expect(continued?.status, continued?.error ?? "continued").toBe("succeeded");
    expect(continued?.contextSnapshot).not.toHaveProperty("preTurnRetrySession");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\nturn\n");
  }, 60_000);


  realProcessIt("a failed attach cannot erase a provider turn, result, or outstanding request", async () => {
    const t = await open("chat");
    const id = await neverAttached(t);
    const untouched = (companyId = t.companyId) => nativeSessionUntouchedBySourceRun(t.db, { companyId, runId: id });
    expect(await untouched()).toBe(true);
    expect(await untouched(randomUUID())).toBe(false);
    for (const resultJson of [{ executionRecovery: { providerWorkStarted: true } }, { firstTurnDispatchCommitted: true },
      { nativeResult: { summary: "Recorded work" } }]) {
      await t.db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, id));
      expect(await untouched()).toBe(false);
    }
    await t.db.update(heartbeatRuns).set({ resultJson: null, runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{sessionCheckpoint,pendingRuntimeRequests}', '[{"kind":"user_input"}]'::jsonb)` }).where(eq(heartbeatRuns.id, id));
    expect(await untouched()).toBe(false);
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{sessionCheckpoint,pendingRuntimeRequests}', '[]'::jsonb)` }).where(eq(heartbeatRuns.id, id));
    expect(await untouched()).toBe(true);
    for (const eventType of ["turn.submitted", "item.completed", "tool.execution.completed", "turn.completed", "run.result.proposed"]) {
      // Roll each independent contrary fact back: one must suffice without turn.accepted.
      const rollback = new Error("rollback probe");
      await expect(t.db.transaction(async tx => {
        await tx.insert(heartbeatRunEvents).values({ runId: id, companyId: t.companyId, agentId: t.agentId, seq: 1, eventType });
        expect(await nativeSessionUntouchedBySourceRun(tx, { companyId: t.companyId, runId: id })).toBe(false);
        throw rollback;
      })).rejects.toBe(rollback);
    }
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{sessionCheckpoint,providerSessionId}', '"different-thread"'::jsonb)` }).where(eq(heartbeatRuns.id, id));
    expect(await untouched()).toBe(false);
  }, 60_000);

});
