import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companyMemberships, companies, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { issueService } from "../services/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a blocked chat keeps a peer comment until its first unblocked turn", () => {
  const h = createAttentionServiceHarness();
  const HOLD = { owner: "board", action: "Wait for sign-off" };

  async function fixture() {
    const { companyId } = await h.seedCompany("CHTP");
    const db = h.db;
    const userA = randomUUID(), userB = randomUUID();
    const now = new Date();
    await db.insert(authUsers).values([
      { id: userA, name: "Sender Person", email: `${userA}@example.test`, createdAt: now, updatedAt: now },
      { id: userB, name: "Chat Person", email: `${userB}@example.test`, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalId: userA, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: userB, principalType: "user", status: "active", membershipRole: "owner" },
    ]);
    await db.update(companies).set({ defaultResponsibleUserId: userB, defaultDecisionOwnerUserId: userB })
      .where(eq(companies.id, companyId));
    const lifecycle = createAgentLifecycle(db);
    const ann = await lifecycle.requestHire(companyId, { name: "Ann Main", adapterType: "process", status: "idle" },
      { createdByUserId: userA });
    const bea = await lifecycle.requestHire(companyId, { name: "Bea Main", adapterType: "process", status: "idle" },
      { createdByUserId: userB });
    await db.update(agents).set({
      adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('continued')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true } },
    }).where(eq(agents.id, bea.id));
    const senderTask = await issueService(db).create(companyId, {
      title: "Sender work", assigneeAgentId: ann.id, status: "in_progress", createdByUserId: userA,
    });
    const senderRun = (await db.insert(heartbeatRuns).values({
      companyId, agentId: ann.id, status: "running", responsibleUserId: userA,
      contextSnapshot: { issueId: senderTask.id, taskKey: senderTask.id },
    }).returning())[0]!;
    const chat = await issueService(db).create(companyId, {
      title: "Chat with Bea Main", assigneeAgentId: bea.id, conversationAgentId: bea.id,
      conversationUserId: userB, conversationState: "active", status: "todo", createdByUserId: userB,
      responsibleUserId: userB,
    });
    const boardActor: Express.Request["actor"] = {
      type: "board", source: "session", userId: userB, companyIds: [companyId], isInstanceAdmin: false,
      memberships: [{ companyId, membershipRole: "owner", status: "active" }],
    };
    const peerActor: Express.Request["actor"] = {
      type: "agent", agentId: ann.id, companyId, runId: senderRun.id, source: "agent_jwt",
      onBehalfOfUserId: userA,
      onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }],
    } as Express.Request["actor"];
    const app = (actor: Express.Request["actor"]) => {
      const a = express();
      a.use(express.json());
      a.use((req, _res, next) => { req.actor = actor; next(); });
      a.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      a.use("/api", primaryAgentRoutes(db));
      a.use(errorHandler);
      return request(a);
    };
    const wakes = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, bea.id)));
    const runsFor = (issueId: string) => db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, bea.id),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const chatRuns = () => runsFor(chat.id);
    async function dispatchQueued() {
      const worker = heartbeatService(db);
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, bea.id);
      await worker.drainActiveRunExecutions();
      closeProcessRunAdmission();
    }
    async function productSweep() {
      const worker = heartbeatService(db);
      await worker.resumeDeferredExecutionReceipts({ companyId });
      await worker.drainActiveRunExecutions();
    }
    return { companyId, userA, userB, ann, bea, senderRun, chat, board: app(boardActor), peer: app(peerActor),
      wakes, runsFor, chatRuns, dispatchQueued, productSweep };
  }

  it("delivers the exact peer comment and its actor once on the first chat turn after Unblock", async () => {
    const f = await fixture();
    const path = `/api/issues/${f.chat.id}`;
    const peerId = `/api/companies/${f.companyId}/primary-agents/${f.userB}/messages`;
    const body = `Peer note ${randomUUID()}`;
    const key = `peer-blocked-${randomUUID()}`;
    try {
      await f.board.patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const sent = await f.peer.post(peerId).send({ body, idempotencyKey: key }).expect(201);
      expect(sent.body).toEqual({ userId: f.userB, commentId: expect.any(String), replayed: false });
      const commentId = sent.body.commentId as string;
      // Same-key retry while blocked: same saved comment, no second comment or wake.
      const replay = await f.peer.post(peerId).send({ body, idempotencyKey: key }).expect(200);
      expect(replay.body).toEqual({ userId: f.userB, commentId, replayed: true });
      const comments = await h.db.select().from(issueComments).where(and(
        eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id)));
      expect(comments).toEqual([expect.objectContaining({ id: commentId, body, authorAgentId: f.ann.id,
        authorUserId: null, authorType: "agent", createdByRunId: f.senderRun.id })]);
      expect(await f.chatRuns()).toEqual([]);
      expect(await f.wakes()).toEqual([expect.objectContaining({
        requestedByActorType: "agent", requestedByActorId: f.ann.id,
      })]);
      const [blocked] = await h.db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor })
        .from(issues).where(eq(issues.id, f.chat.id));
      expect(blocked).toMatchObject({ status: "blocked", unblockDescriptor: HOLD });
      // Periodic deferred-receipt recovery and dispatch do not promote the parked turn while Block holds.
      await f.productSweep();
      await f.dispatchQueued();
      expect(await f.chatRuns()).toEqual([]);

      // Person Unblocks. The first chat turn must carry the parked peer comment and its actor.
      await f.board.patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(wake => wake.reason === "issue_status_changed")) throw new Error("unblock wake missing");
      }, { timeout: 10_000 });
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.chatRuns();
        if (runs.length === 0) throw new Error("first unblocked chat turn not queued");
      }, { timeout: 10_000 });
      const runs = await f.chatRuns();
      expect(runs, `chat runs: ${JSON.stringify(runs.map(run => ({ status: run.status, context: run.contextSnapshot })))}`)
        .toHaveLength(1);
      const run = runs[0]!;
      const wakeCommentIds = (run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [];
      expect(wakeCommentIds.filter(id => id === commentId)).toHaveLength(1);
      const wakePayload = await buildPaperclipWakePayload({
        db: h.db, companyId: f.companyId, agentId: f.bea.id, runId: run.id,
        contextSnapshot: { ...run.contextSnapshot, conversationMode: true },
      });
      const delivered = (wakePayload?.comments ?? []).filter(comment => comment.id === commentId);
      expect(delivered, `wake payload comments: ${JSON.stringify(wakePayload?.comments ?? [])}`).toHaveLength(1);
      expect(delivered[0]).toMatchObject({
        id: commentId, issueId: f.chat.id, body, authorType: "agent", author: { type: "agent", id: f.ann.id },
      });

      // The parked receipt still names the peer actor, and was consumed by this run, not run again.
      const peerReceipts = (await f.wakes()).filter(wake => {
        const payload = (wake.payload ?? {}) as Record<string, unknown>;
        const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
        return wake.requestedByActorType === "agent" &&
          (payload.commentId === commentId || (Array.isArray(context.wakeCommentIds) && context.wakeCommentIds.includes(commentId)));
      });
      expect(peerReceipts).toHaveLength(1);
      expect(peerReceipts[0]).toMatchObject({
        requestedByActorType: "agent", requestedByActorId: f.ann.id, runId: run.id,
      });

      // A post-Unblock same-key retry, a product sweep and another dispatch deliver nothing twice.
      const replayAfter = await f.peer.post(peerId).send({ body, idempotencyKey: key }).expect(200);
      expect(replayAfter.body).toEqual({ userId: f.userB, commentId, replayed: true });
      await f.productSweep();
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      const after = await f.chatRuns();
      expect(after).toHaveLength(1);
      const afterWake = await buildPaperclipWakePayload({
        db: h.db, companyId: f.companyId, agentId: f.bea.id, runId: after[0]!.id,
        contextSnapshot: { ...after[0]!.contextSnapshot, conversationMode: true },
      });
      expect((afterWake?.comments ?? []).filter(comment => comment.id === commentId)).toHaveLength(1);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  it("control: an ordinary blocked task still skips a peer comment with no run", async () => {
    const f = await fixture();
    try {
      const task = await issueService(h.db).create(f.companyId, {
        title: "Ordinary task", assigneeAgentId: f.bea.id, status: "todo", createdByUserId: f.userB,
        responsibleUserId: f.userB,
      });
      await f.board.patch(`/api/issues/${task.id}`).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const note = await f.peer.post(`/api/issues/${task.id}/comments`).send({ body: "Peer update after Block." }).expect(201);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(wake => wake.payload?.commentId === note.body.id)) throw new Error("peer wake missing");
      }, { timeout: 10_000 });
      const peerWakes = (await f.wakes()).filter(wake => wake.payload?.commentId === note.body.id);
      expect(peerWakes).toMatchObject([{ status: "skipped", reason: "issue_blocked",
        requestedByActorType: "agent", requestedByActorId: f.ann.id, runId: null }]);
      await f.dispatchQueued();
      expect(await f.runsFor(task.id)).toEqual([]);
      const [issue] = await h.db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.id));
      expect(issue?.status).toBe("blocked");
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  it("control: a person's message during Block keeps today's handling", async () => {
    const f = await fixture();
    try {
      const task = await issueService(h.db).create(f.companyId, {
        title: "Task with a person during Block", assigneeAgentId: f.bea.id, status: "todo",
        createdByUserId: f.userB, responsibleUserId: f.userB,
      });
      const path = `/api/issues/${task.id}`;
      await f.board.patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const note = await f.board.post(`${path}/comments`).send({ body: "Person message during Block." }).expect(201);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(wake => wake.payload?.commentId === note.body.id)) throw new Error("person wake missing");
      }, { timeout: 10_000 });
      await f.dispatchQueued();
      await waitForReal(async () => {
        if ((await f.runsFor(task.id)).length === 0) throw new Error("person turn not queued");
      }, { timeout: 10_000 });
      const runs = await f.runsFor(task.id);
      expect(runs).toHaveLength(1);
      const ids = (runs[0]!.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [];
      expect(ids.filter(id => id === note.body.id)).toHaveLength(1);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);
});
