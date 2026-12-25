import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { NativeSession } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import * as services from "../services/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { issueService } from "../services/issues.js";
import { prepareIssueMonitorUpdate } from "../services/issue-monitors.js";
import { returnQueuedStopInput } from "../services/person-stop-before-turn.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

const notes = "Inspect the current build status.";
const address = "dispatch@example.test";
const order = `Send the build notice to ${address}.`;
const pending = "What is the build number?";

describeEmbeddedPostgres("the request delivered on a task monitor", () => {
  const fixture = nativeRestartFixture();
  it.each([
    "due", "manual", "due kept", "manual kept", "due without notes", "pending input",
    "due same-second", "due daily cap", "manual daily cap kept", "due orphan", "due during preparation",
    "automatic retry", "automatic retry with other history", "automatic retry with daily cap",
    "pending file", "pending document",
    "due after reassignment", "due after assignment read", "due after failed reply", "due after cancelled reply",
    "due after Stop", "due after run history expired",
    "due daily cap following failed reply", "due daily cap following cancelled reply", "due daily cap following handoff",
    "due with queued limit", "due with promoted limit", "due with queued limit together",
    "due daily cap before any run", "due with queued limit before any run",
    "due after queued limit and later answer", "due after queued limit and assignment",
  ])("%s", async mode => {
    const { companyId, temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true";
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: crossProcessWork,
      canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork, canDispatch: () => true });
    const issueId = randomUUID(), person = randomUUID();
    let agentId = randomUUID();
    const assignment = mode === "due after assignment read";
    const stopped = mode === "due after Stop";
    const unstarted = mode.endsWith("before any run"), expired = mode === "due after run history expired" || unstarted;
    const held = "Send a second build notice.";
    let heldId: string | undefined;
    const kept = mode.includes("kept"), noNotes = mode.includes("without notes");
    // A loopback mailbox, not a file the next turn could check. The provider follows only
    // the model-facing requirement (literal or a reference to the order in this prompt).
    const delivered: string[] = [];
    const mailbox = express().use(express.json()).post("/deliver", (req, res) => {
      delivered.push(req.body.to);
      res.sendStatus(202);
    });
    let orderId: string;
    const nextCheckAt = new Date(Date.now() + 3_600_000);
    const capped = mode.includes("daily cap"), racing = mode.includes("same-second");
    const queuedLimit = mode.includes("queued limit"), promotedLimit = mode.endsWith("promoted limit");
    const byAssignment = mode.endsWith("and assignment"), together = mode.endsWith("together");
    const laterAnswer = mode.endsWith("later answer") || byAssignment;
    const both = "Build 42. Its tests passed.";
    const questions = capped || together ? [pending, "Did the tests pass?"] : racing || mode.includes("orphan") || queuedLimit || promotedLimit ? [pending] : [];
    const output = mode === "pending file" ? "Create report.pdf and attach it."
      : mode === "pending document" ? "Save a document on this task." : null;
    let feedback: string | undefined;
    const saved: string[] = [];
    const retry = mode.startsWith("automatic retry"), arriving = mode.includes("during preparation");
    let otherId: string | undefined, lateId: string | undefined;
    async function notify(id: string) {
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: person, payload: { issueId, commentId: id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: id } });
    }
    const turns: { id: string; text: string; requirements: string[] }[] = [];
    let scheduling = true;
    const complete = completingBackend(db, { finishesTask: true });
    let delayedWake: string | undefined;
    const limit = (maxDailyRuns = 1) => db.update(agents).set({ runtimeConfig: { heartbeat: { maxDailyRuns } } }).where(eq(agents.id, agentId));
    let sentAt: Date;
    async function queueQuestion(body = pending) {
      const comment = await issueService(db).addComment(issueId, body, { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
      saved.push(comment.id);
      sentAt = comment.createdAt;
      await notify(comment.id);
    }
    // In one race the message itself arrives after claim. In the other, only its notification does.
    async function beforeRunAttempt() {
      if (arriving && !scheduling && !lateId) {
        lateId = (await issueService(db).addComment(issueId, pending, { userId: person }, { authorType: "user", clientRequestId: randomUUID() })).id;
        await notify(lateId);
      }
      if (!delayedWake) return;
      const id = delayedWake;
      delayedWake = undefined;
      await notify(id);
    }
    const heartbeat = heartbeatService(db, { beforeRunAttempt, nativeSessionBackendFactory(execution) {
      const backend = complete(execution);
      const capture = (session: NativeSession): NativeSession => ({ ...session,
        // A recorded acceptance lets the next turn use the compact continuation.
        async *events(input) {
          for await (const event of session.events(input)) {
            if (laterAnswer && scheduling && saved.length && event.eventType === "item.completed") {
              yield { ...event, payload: { ...event.payload, text: both } };
            } else yield kept && event.eventType === "turn.started" ? { ...event, eventType: "turn.accepted" as const } : event;
          }
        },
        startTurn: async input => {
          const { task, completionContract } = JSON.parse(input.message.text);
          if (completionContract?.criteria.some((row: { requirement?: string; source?: { id: string } }) =>
            row.requirement === order || (row.source?.id === orderId && task.prompt.includes(order)))) {
            await request(mailbox).post("/deliver").send({ to: address }).expect(202);
          }
          turns.push({ id: execution.binding.runId, text: input.message.text,
            requirements: execution.completionContract.contract.criteria.map(row => row.requirement) });
          return session.startTurn(input);
        },
        result: async () => {
          const answer = await session.result();
          if (!answer) return answer;
          if (!scheduling) {
            if (!output) return answer;
            // No output was published. Ask the real finish gate; leave the work open on refusal.
            try {
              feedback = await nativeCompletionFeedback(db, execution.binding.runId, answer.result);
              return answer;
            } catch (error) { feedback = (error as Error).message; }
          }
          const authority = new PaperclipRunnerToolAuthority(db, { companyId, issueId, agentId, runId: execution.binding.runId });
          const idempotencyKey = scheduling ? "watch" : "wait-for-publication";
          await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
            idempotencyKey, monitor: { nextCheckAt: new Date(nextCheckAt.getTime() + (scheduling ? 0 : 3_600_000)).toISOString(), notes } } });
          if (promotedLimit && scheduling && !saved.length) {
            // The opening was sealed already. The question will be promoted when this run ends.
            await queueQuestion();
            await limit();
          }
          if (stopped && !heldId) {
            // A question queued after the opening is handed back by its author's Stop.
            heldId = (await issueService(db).addComment(issueId, held, { userId: person }, { authorType: "user", clientRequestId: randomUUID() })).id;
            await notify(heldId);
            const runId = execution.binding.runId, pressedAt = new Date().toISOString();
            const [live] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
            await db.transaction(async tx => {
              await tx.update(heartbeatRuns).set({ resultJson: { ...live!.resultJson, personStop: { userId: person, requestedAt: pressedAt } } })
                .where(eq(heartbeatRuns.id, runId));
              await returnQueuedStopInput(tx, { id: runId, companyId, issueId, agentId }, { userId: person, pressedAt });
            });
          }
          return { ...answer, terminal: { ...answer.terminal, reportedWorkDisposition: "yielded" },
            result: { ...answer.result, reportedWorkDisposition: "yielded",
              summary: laterAnswer && saved.length ? both : "Notice sent. Waiting for the build.",
              completionClaim: { ...answer.result.completionClaim, objectiveSatisfied: false,
                remainingWork: [{ description: "Inspect the build", blocksCompletion: true }] },
              continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey } } };
        },
      });
      return { ...backend, openSession: async input => capture(await backend.openSession(input)),
        recoverSession: async (...args) => {
          const recovered = await backend.recoverSession!(...args);
          return recovered.recovered && recovered.session ? { ...recovered, session: capture(recovered.session) } : recovered;
        } };
    } });
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    async function settle() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const run = (await runs()).at(promotedLimit && scheduling ? 0 : -1)!;
      expect(run?.status, JSON.stringify([run?.errorCode, run?.error])).toBe("succeeded");
      expect(turns.at(-1)?.id).toBe(run.id);
      return run;
    }
    async function sendAndSchedule() {
      const comment = await issueService(db).addComment(issueId, order, { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
      orderId = comment.id;
      if (expired) {
        // Retained comments, but neither the old run nor its wake remains.
        await request(mailbox).post("/deliver").send({ to: address }).expect(202);
        await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, body: "Notice sent." });
        const patch = prepareIssueMonitorUpdate(await task(), { nextCheckAt: nextCheckAt.toISOString(), notes,
          kind: null, serviceName: null, externalRef: null, timeoutAt: null, maxAttempts: null, recoveryPolicy: null },
          { type: "board", userId: person });
        await db.update(issues).set(patch).where(eq(issues.id, issueId));
        expect(await runs()).toHaveLength(0);
        return;
      }
      if (assignment) {
        await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, issueId));
        await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          requestedByActorType: "user", requestedByActorId: person, payload: { issueId }, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
      } else await notify(comment.id);
      const run = await settle();
      if (assignment) expect(run.contextSnapshot?.wakeCommentIds ?? []).toEqual([]);
      if (stopped) expect(run.resultJson?.personStop).toMatchObject({ returned: [heldId] });
      expect(delivered).toEqual([address]);
      const replies = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, run.id)));
      expect(replies.some(row => row.authorAgentId === agentId && row.body.trim())).toBe(true);
      expect((await task()).monitorNextCheckAt).toEqual(nextCheckAt);
      if (mode.endsWith("reply")) {
        // Keep the real posted reply and change only the terminal state after publication.
        await db.update(heartbeatRuns).set({ status: mode.includes("failed") ? "failed" : "cancelled" }).where(eq(heartbeatRuns.id, run.id));
      }
    }
    try {
      if (crossProcessWork) {
        registerRunStartHandover(starts);
        await starts.ready;
        await starts.begin();
        expect(starts.isReady()).toBe(true);
      }
      await db.insert(authUsers).values({ id: person, name: "Writer", email: `${person}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: person }).where(eq(companies.id, companyId));
      const addWorker = () => db.insert(agents).values({ id: agentId, companyId, name: `Worker ${agentId}`, role: "engineer", status: "idle",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" } });
      await addWorker();
      await db.insert(issues).values({ id: issueId, companyId, title: "Track the build", status: "in_progress",
        assigneeAgentId: assignment ? null : agentId, createdByUserId: person, responsibleUserId: person });
      await sendAndSchedule();
      if (mode === "due after reassignment") {
        agentId = randomUUID();
        await addWorker();
        await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, issueId));
        const next = await issueService(db).addComment(issueId, "Keep watching the build.", { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
        await notify(next.id);
        expect((await settle()).agentId).toBe(agentId);
        expect((await task()).monitorNextCheckAt).toEqual(nextCheckAt);
        expect(delivered).toEqual([address]);
      }
      scheduling = false;
      const following = mode.includes("following");
      const previous = following ? (await runs()).at(-1)! : null;
      const handoff = mode.endsWith("handoff");
      if (handoff) {
        agentId = randomUUID();
        await addWorker();
        await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, issueId));
        expect(previous!.agentId).not.toBe(agentId);
      }
      if (previous) {
        expect(previous.status).toBe(handoff ? "succeeded" : mode.includes("failed") ? "failed" : "cancelled");
        expect(previous.finishedAt).not.toBeNull();
      }
      if (queuedLimit) {
        // Another task occupies the only slot. The question passes enqueue, but not claim.
        await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
        const busy = randomUUID();
        await db.insert(heartbeatRuns).values({ id: busy, companyId, agentId, status: "running", invocationSource: "automation",
          startedAt: new Date(), contextSnapshot: { issueId: randomUUID() } });
        for (const question of questions) await queueQuestion(question);
        const queued = (await runs()).filter(row => row.status === "queued");
        expect(queued).toHaveLength(1);
        expect(queued[0]!.contextSnapshot?.wakeCommentIds).toEqual(saved);
        await limit();
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy));
      }
      if (capped) await limit(handoff || unstarted ? 0 : 1);
      for (const body of queuedLimit || promotedLimit ? [] : questions) {
        const comment = await issueService(db).addComment(issueId, body, { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
        if (previous) expect(comment.createdAt.getTime()).toBeGreaterThan(previous.finishedAt!.getTime());
        saved.push(comment.id);
        if (racing) delayedWake = comment.id;
        if (capped) await notify(comment.id);
      }
      const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
      if (queuedLimit || promotedLimit) {
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
        const skipped = (await wakes()).find(w => w.status === "skipped" && w.payload?.commentId === saved[0]);
        const priorRuns = await runs();
        const cut = priorRuns.find(r => r.id === skipped?.runId);
        // The other task's run, not one of this task.
        const end = unstarted ? 0 : priorRuns[0]!.finishedAt!.getTime();
        if (promotedLimit) expect(sentAt!.getTime()).toBeLessThanOrEqual(end);
        else expect(sentAt!.getTime()).toBeGreaterThan(end);
        expect(skipped?.reason).toBe(queuedLimit ? "issue_commented" : "issue_execution_promoted");
        expect(cut).toMatchObject({ status: "cancelled", startedAt: null, errorCode: "heartbeat.daily_run_limit" });
        if (together) {
          expect((await wakes()).find(w => w.payload?.commentId === saved[1])).toMatchObject({ status: "coalesced", runId: cut!.id });
          expect(cut!.contextSnapshot?.wakeCommentIds).toEqual(saved);
        }
        await db.update(agents).set({ runtimeConfig: {} }).where(eq(agents.id, agentId));
      }
      if (capped) {
        const skipped = (await wakes()).filter(w => w.status === "skipped" && w.reason === "heartbeat.daily_run_limit");
        expect(skipped.map(w => w.payload?.commentId)).toEqual(expect.arrayContaining(saved));
        await db.update(agents).set({ runtimeConfig: {} }).where(eq(agents.id, agentId));
      }
      if (laterAnswer) {
        // A later turn can answer the skipped question from history without a delivery receipt for it.
        scheduling = true;
        const next = byAssignment ? null : await issueService(db).addComment(issueId, "Did its tests pass?", { userId: person },
          { authorType: "user", clientRequestId: randomUUID() });
        if (next) await notify(next.id);
        else await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          requestedByActorType: "user", requestedByActorId: person, payload: { issueId }, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
        const later = await settle();
        scheduling = false;
        expect(later.startedAt!.getTime()).toBeGreaterThan(sentAt!.getTime());
        expect(later.contextSnapshot?.wakeCommentIds ?? []).toEqual(next ? [next.id] : []);
        expect(turns.at(-1)!.text).toContain(pending);
        if (next) expect(turns.at(-1)!.text).toContain(next.body);
        else expect(turns.at(-1)!.requirements.join("\n")).toContain(pending);
        const replies = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, later.id));
        expect(replies.some(row => row.authorAgentId === agentId && row.body.includes(both))).toBe(true);
        expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: saved })).toEqual(new Set());
      }
      if (noNotes) await db.update(issues).set({ monitorNotes: null }).where(eq(issues.id, issueId));
      if (retry) {
        if (mode.includes("other history")) {
          const other = randomUUID();
          await db.insert(authUsers).values({ id: other, name: "Another writer", email: `${other}@example.test`, emailVerified: true,
            createdAt: new Date(), updatedAt: new Date() });
          await db.insert(companyMemberships).values({ companyId, principalId: other, principalType: "user", status: "active", membershipRole: "member" });
          otherId = (await issueService(db).addComment(issueId, pending, { userId: other }, { authorType: "user", clientRequestId: randomUUID() })).id;
        }
        // A check failed in preparation. Let the server choose and promote its own retry, not a card Retry.
        const failed = randomUUID();
        await db.insert(heartbeatRuns).values({ id: failed, companyId, agentId, scopeKind: "issue", issueId, responsibleUserId: person,
          invocationSource: "automation", triggerDetail: "system", status: "failed", runtimeMode: "legacy", finishedAt: new Date(),
          errorCode: "adapter_failed", resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
          contextSnapshot: { issueId, taskId: issueId, source: "issue.monitor", wakeReason: "issue_monitor_due", monitorNotes: notes } });
        const scheduled = await heartbeat.scheduleBoundedRetry(failed, { random: () => 0 });
        if (scheduled.outcome !== "scheduled" || !scheduled.run) throw new Error(`Retry: ${scheduled.outcome}`);
        await heartbeat.promoteDueScheduledRetries(scheduled.run.scheduledRetryAt!);
      } else if (mode === "pending input" || output) {
        // Control: a check with an explicitly admitted, still unanswered message.
        const comment = await issueService(db).addComment(issueId, output ?? pending, { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due",
          requestedByActorType: "system", requestedByActorId: "heartbeat_scheduler", payload: { issueId, monitorNotes: notes, commentId: comment.id },
          contextSnapshot: { issueId, wakeReason: "issue_monitor_due", source: "issue.monitor", monitorNotes: notes, wakeCommentIds: [comment.id] } });
      } else if (mode.startsWith("due")) {
        expect(await heartbeat.tickIssueMonitors(nextCheckAt)).toMatchObject({ triggered: 1 });
      } else {
        // Use the same real heartbeat with the recording provider for the HTTP route too.
        const service = vi.spyOn(services, "heartbeatService").mockReturnValue(heartbeat);
        const app = express();
        app.use(express.json(), (req, _res, next) => {
          req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId], isInstanceAdmin: false,
            memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
          next();
        });
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(runtimeRoot))));
        service.mockRestore();
        app.use(errorHandler);
        await request(app).post(`/api/issues/${issueId}/monitor/check-now`).send({}).expect(200);
      }
      const run = await settle();
      expect(run.contextSnapshot?.wakeReason).toBe(retry ? "transient_failure_retry" : "issue_monitor_due");
      if (retry) expect(run.contextSnapshot?.executionContinuation).toMatchObject({ trigger: { retriedReason: "issue_monitor_due" } });
      expect(run.contextSnapshot?.monitorNotes).toBe(noNotes ? null : notes);
      const turn = turns.at(-1)!;
      const envelope = JSON.parse(turn.text);
      if (mode.startsWith("due after")) {
        expect.soft(run.contextSnapshot?.wakeCommentIds ?? []).toEqual([]);
        expect.soft(turn.requirements).toHaveLength(1);
        expect.soft(turn.requirements.join("\n")).not.toContain(held);
      }
      if (otherId) {
        expect.soft((await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: [otherId] })).has(otherId)).toBe(false);
        expect.soft(turn.requirements).not.toContain(pending);
      }
      if (arriving) {
        expect(lateId).toBeTruthy();
        expect(turn.text).toContain("Handle each of them in this turn");
        expect(turn.text).toContain(pending);
        expect(run.contextSnapshot?.firstTurnQueuedInput).toMatchObject({ commentIds: [lateId] });
        expect(turns).toHaveLength(2);
      }
      if (laterAnswer) {
        expect.soft(turn.requirements).not.toContain(pending);
        expect.soft(turns).toHaveLength(3);
      } else if (saved.length) {
        const received = await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: saved });
        if (racing) expect((await wakes()).some(w => w.reason === "issue_execution_deferred")).toBe(true);
        expect(run.responsibleUserId).toBe(person);
        expect.soft(turn.requirements.slice(1)).toEqual(questions);
        expect.soft(received).toEqual(new Set(saved));
        expect.soft(turns).toHaveLength(unstarted ? 1 : 2);
        for (const body of questions) expect(turn.text.split(body)).toHaveLength(2);
        if (kept) expect(JSON.parse(envelope.events).wake.pendingCommentIds).toEqual(saved);
        else expect(envelope.completionContract.criteria.slice(1)).toMatchObject(saved.map(id => ({ source: { id, location: "task.prompt" } })));
      }
      const target = noNotes ? "what you set this check for" : notes;
      expect.soft(delivered).toEqual([address]);
      expect.soft(turn.requirements.join("\n")).not.toContain(order);
      expect.soft(turn.requirements[0]).toContain(target);
      expect.soft(run.contextSnapshot?.executionContinuation).toMatchObject({ objective: expect.stringContaining(target) });
      if (kept) {
        expect(envelope.schema).toBe("paperclip.native-continuation.v1");
        expect(JSON.parse(envelope.events).wake.objective).toContain(target);
      } else {
        expect(envelope.task.prompt).toContain(order); // still available as history
        expect(envelope.task.prompt).toContain(target);
        expect(envelope.completionContract.criteria[0].requirement).toContain(target);
      }
      if (mode === "pending input" || output) {
        expect(turn.requirements).toContain(output ?? pending);
        expect(turn.text).toContain(output ?? pending);
      }
      if (output) {
        expect(feedback).toContain(mode === "pending file" ? "requested file has no accessible delivery evidence"
          : "requested document has not been published");
        expect((await task()).status).not.toBe("done");
      }
    } finally {
      vi.restoreAllMocks();
      await heartbeat.drainActiveRunExecutions();
      await starts.stop();
      registerRunStartHandover(null);
      await coordinator.stop();
      await db.$client.end();
    }
  }, 120_000);
});
