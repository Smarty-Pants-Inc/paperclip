import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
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
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

const notes = "Inspect the current build status.";
const address = "dispatch@example.test";
const order = `Send the build notice to ${address}.`;
const pending = "What is the build number?";

describeEmbeddedPostgres("the request delivered on a task monitor", () => {
  const fixture = nativeRestartFixture();
  it.each(["due", "manual", "due kept", "manual kept", "due without notes", "pending input"])("%s", async mode => {
    const { companyId, temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true";
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: crossProcessWork,
      canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork, canDispatch: () => true });
    const issueId = randomUUID(), agentId = randomUUID(), person = randomUUID();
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
    const turns: { id: string; text: string; requirements: string[] }[] = [];
    let scheduling = true;
    const complete = completingBackend(db, { finishesTask: true });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory(execution) {
      const backend = complete(execution);
      const capture = (session: NativeSession): NativeSession => ({ ...session,
        // A recorded acceptance lets the next turn use the compact continuation.
        async *events(input) {
          for await (const event of session.events(input)) {
            yield kept && event.eventType === "turn.started" ? { ...event, eventType: "turn.accepted" as const } : event;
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
          if (!scheduling || !answer) return answer;
          const authority = new PaperclipRunnerToolAuthority(db, { companyId, issueId, agentId, runId: execution.binding.runId });
          await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
            idempotencyKey: "watch", monitor: { nextCheckAt: nextCheckAt.toISOString(), notes } } });
          return { ...answer, terminal: { ...answer.terminal, reportedWorkDisposition: "yielded" },
            result: { ...answer.result, reportedWorkDisposition: "yielded", summary: "Notice sent. Waiting for the build.",
              completionClaim: { ...answer.result.completionClaim, objectiveSatisfied: false,
                remainingWork: [{ description: "Inspect the build", blocksCompletion: true }] },
              continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey: "watch" } } };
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
      const run = (await runs()).at(-1)!;
      expect(run?.status, JSON.stringify([run?.errorCode, run?.error])).toBe("succeeded");
      expect(turns.at(-1)?.id).toBe(run.id);
      return run;
    }
    async function sendAndSchedule() {
      const comment = await issueService(db).addComment(issueId, order, { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
      orderId = comment.id;
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: person, payload: { issueId, commentId: comment.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment.id } });
      const run = await settle();
      expect(delivered).toEqual([address]);
      const replies = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, run.id)));
      expect(replies.some(row => row.authorAgentId === agentId && row.body.trim())).toBe(true);
      expect((await task()).monitorNextCheckAt).toEqual(nextCheckAt);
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
      await db.insert(agents).values({ id: agentId, companyId, name: `Worker ${agentId}`, role: "engineer", status: "idle",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" } });
      await db.insert(issues).values({ id: issueId, companyId, title: "Track the build", status: "in_progress",
        assigneeAgentId: agentId, createdByUserId: person, responsibleUserId: person });
      await sendAndSchedule();
      scheduling = false;
      if (noNotes) await db.update(issues).set({ monitorNotes: null }).where(eq(issues.id, issueId));
      if (mode === "pending input") {
        // Control: a check with an explicitly admitted, still unanswered message.
        const comment = await issueService(db).addComment(issueId, pending, { userId: person }, { authorType: "user", clientRequestId: randomUUID() });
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
      expect(run.contextSnapshot?.wakeReason).toBe("issue_monitor_due");
      expect(run.contextSnapshot?.monitorNotes).toBe(noNotes ? null : notes);
      const turn = turns.at(-1)!;
      const envelope = JSON.parse(turn.text);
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
      if (mode === "pending input") {
        expect(turn.requirements).toContain(pending);
        expect(turn.text).toContain(pending);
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
