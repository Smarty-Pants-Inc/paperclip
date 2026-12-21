import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companyMemberships, companies, heartbeatRuns, heartbeatRunEvents,
  issueComments, issues, nativeRunFinalizations,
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
import { resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { stopQueuedRun } from "../services/person-stop-before-turn.js";
import { steerCommittedQueuedComment } from "../modules/wake-queue/adapters/automatic-comment-steering.js";
import { PARKED_BLOCKED_CHAT_PEER_COMMENT_KEY } from "../lib/queued-comment-context.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { admitPersonStop, deliverOwnedPersonStops } from "../services/native-runtime/native-person-stop-delivery.js";
import { setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a blocked chat keeps a peer comment until its first unblocked turn", () => {
  const h = createAttentionServiceHarness();
  const HOLD = { owner: "board", action: "Wait for sign-off" };

  async function fixture() {
    resetBacklogContinuationPacingForTests(h.db);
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
    async function queueOnly() {
      const worker = heartbeatService(db);
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, bea.id);
      closeProcessRunAdmission();
    }
    return { companyId, userA, userB, ann, bea, senderRun, chat, board: app(boardActor), peer: app(peerActor),
      wakes, runsFor, chatRuns, dispatchQueued, productSweep, queueOnly, lifecycle };
  }

  async function makeBeaReady(f: Awaited<ReturnType<typeof fixture>>) {
    await h.db.update(agents).set({ status: "idle", lifecycleState: "ready" }).where(eq(agents.id, f.bea.id));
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

  async function blockedParkedPeer(f: Awaited<ReturnType<typeof fixture>>) {
    const path = `/api/issues/${f.chat.id}`;
    const peerId = `/api/companies/${f.companyId}/primary-agents/${f.userB}/messages`;
    const body = `Peer note ${randomUUID()}`;
    await f.board.patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
    const sent = await f.peer.post(peerId).send({ body, idempotencyKey: `peer-blocked-${randomUUID()}` }).expect(201);
    return { path, commentId: sent.body.commentId as string, body };
  }

  it("never starts a blocked chat after a completed chat turn while a parked peer note waits for Unblock", async () => {
    const f = await fixture();
    const priorRun = (await h.db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.bea.id, status: "succeeded", responsibleUserId: f.userB,
      issueId: f.chat.id, finishedAt: new Date(),
      contextSnapshot: { issueId: f.chat.id, taskKey: f.chat.id, conversationMode: true, wakeReason: "issue_commented" },
    }).returning())[0]!;
    const { path, commentId } = await blockedParkedPeer(f);
    await f.productSweep();
    await f.dispatchQueued();
    const before = await f.chatRuns();
    expect(before.filter(run => run.id !== priorRun.id), JSON.stringify(before.map(run => ({ id: run.id, status: run.status })))).toEqual([]);
    const parked = (await f.wakes()).find(wake => {
      const payload = (wake.payload ?? {}) as Record<string, unknown>;
      return payload.commentId === commentId;
    });
    expect(parked).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await f.board.patch(path).send({ status: "todo" }).expect(200);
    await waitForReal(async () => {
      if (!(await f.wakes()).some(wake => wake.reason === "issue_status_changed")) throw new Error("unblock wake missing");
    }, { timeout: 10_000 });
    await f.dispatchQueued();
    await waitForReal(async () => {
      if ((await f.chatRuns()).filter(run => run.id !== priorRun.id).length === 0) throw new Error("unblocked chat turn missing");
    }, { timeout: 10_000 });
    const run = (await f.chatRuns()).filter(run => run.id !== priorRun.id)[0]!;
    expect(((run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? []).filter(id => id === commentId)).toHaveLength(1);
    const wakePayload = await buildPaperclipWakePayload({
      db: h.db, companyId: f.companyId, agentId: f.bea.id, runId: run.id,
      contextSnapshot: { ...run.contextSnapshot, conversationMode: true },
    });
    expect((wakePayload?.comments ?? []).filter(comment => comment.id === commentId)).toHaveLength(1);
    const peerTrace = (await f.wakes()).find(wake => {
      const payload = (wake.payload ?? {}) as Record<string, unknown>;
      const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
      return wake.requestedByActorType === "agent" && wake.requestedByActorId === f.ann.id &&
        (payload.commentId === commentId ||
          (Array.isArray(context.wakeCommentIds) && context.wakeCommentIds.includes(commentId)));
    });
    expect(peerTrace).toMatchObject({ status: "coalesced", runId: run.id });
  }, 60_000);

  it("does not steer a parked peer note into a live turn while Block holds", async () => {
    const previousSteer = process.env.PAPERCLIP_AGENT_CHAT_STEERING;
    const previousSplit = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_AGENT_CHAT_STEERING = "true";
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    try {
      const f = await fixture();
      await f.board.patch(`/api/issues/${f.chat.id}`).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const liveRun = (await h.db.insert(heartbeatRuns).values({
        companyId: f.companyId, agentId: f.bea.id, status: "running", responsibleUserId: f.userB,
        runtimeMode: "native", nativeIssueId: f.chat.id, startedAt: new Date(),
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
        contextSnapshot: { issueId: f.chat.id, taskKey: f.chat.id, conversationMode: true },
        resultJson: {},
      }).returning())[0]!;
      await h.db.update(issues).set({ executionRunId: liveRun.id }).where(eq(issues.id, f.chat.id));
      await h.db.insert(nativeRunFinalizations).values({
        runId: liveRun.id, companyId: f.companyId, issueId: f.chat.id, phase: "executing",
        controllerBootId: currentControllerBootId(), controllerGeneration: 0,
        leaseExpiresAt: new Date(Date.now() + 600_000),
      });
      await h.db.insert(heartbeatRunEvents).values({
        companyId: f.companyId, runId: liveRun.id, agentId: f.bea.id, seq: 1, eventType: "turn.started",
        payload: { prpEvent: { turnId: "turn-1" } },
      });
      const peerId = `/api/companies/${f.companyId}/primary-agents/${f.userB}/messages`;
      const sentPeer = await f.peer.post(peerId).send({ body: `Peer note ${randomUUID()}`, idempotencyKey: `peer-blocked-${randomUUID()}` }).expect(201);
      const commentId = sentPeer.body.commentId as string;
      await steerCommittedQueuedComment(h.db, { companyId: f.companyId, issueId: f.chat.id, agentId: f.bea.id });
      const [wake] = await f.wakes();
      expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect((wake!.payload as Record<string, unknown>)?.executionWait).toMatchObject({
        reason: "issue_blocked", [PARKED_BLOCKED_CHAT_PEER_COMMENT_KEY]: true,
      });
      const [run] = await f.runsFor(f.chat.id).then(rows => rows.filter(row => row.id === liveRun.id));
      expect(run?.resultJson?.automaticSteeringSends).toBeUndefined();
      const comments = await h.db.select().from(issueComments).where(and(
        eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id)));
      expect(comments.map(comment => comment.id)).toContain(commentId);
      expect(run?.resultJson?.queuedSteeringAcknowledgements).toBeUndefined();
    } finally {
      if (previousSteer === undefined) delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
      else process.env.PAPERCLIP_AGENT_CHAT_STEERING = previousSteer;
      if (previousSplit === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previousSplit;
    }
  }, 60_000);

  it("Owner Retry carries the parked peer note or leaves the receipt parked, never consumes it silently", async () => {
    const f = await fixture();
    const { commentId } = await blockedParkedPeer(f);
    const priorRun = (await h.db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.bea.id, status: "done", responsibleUserId: f.userB,
      finishedAt: new Date(), contextSnapshot: { issueId: f.chat.id, taskKey: f.chat.id, conversationMode: true },
    }).returning())[0]!;
    await f.board.post(`/api/issues/${f.chat.id}/retry`).send({
      idempotencyKey: randomUUID(), observedRunId: priorRun.id,
    }).expect(202);
    await f.productSweep();
    await f.dispatchQueued();
    await f.dispatchQueued();
    const wakes = await f.wakes();
    const receipt = wakes.find(wake => {
      const payload = (wake.payload ?? {}) as Record<string, unknown>;
      const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
      return payload.commentId === commentId ||
        (Array.isArray(context.wakeCommentIds) && context.wakeCommentIds.includes(commentId));
    });
    expect(receipt).toBeDefined();
    if (receipt!.status === "coalesced") {
      expect(receipt!.runId).toBeTruthy();
      const boundRun = await f.runsFor(f.chat.id).then(rows => rows.find(row => row.id === receipt!.runId));
      const carried = [
        ...(((boundRun?.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [])),
      ];
      expect(carried, `bound run context: ${JSON.stringify(boundRun?.contextSnapshot ?? null)}`).toContain(commentId);
    } else {
      expect(receipt!.status).toBe("deferred_issue_execution");
    }
  }, 60_000);

  it("restores an adopted parked peer receipt when a queued unblocked chat turn is stopped before it starts", async () => {
    const f = await fixture();
    const { path, commentId, body } = await blockedParkedPeer(f);
    await f.board.patch(path).send({ status: "todo" }).expect(200);
    await waitForReal(async () => {
      if (!(await f.wakes()).some(wake => wake.reason === "issue_status_changed")) throw new Error("unblock wake missing");
    }, { timeout: 10_000 });
    await f.queueOnly();
    await waitForReal(async () => {
      if ((await f.chatRuns()).length === 0) throw new Error("queued run missing");
    }, { timeout: 10_000 });
    const queuedRun = (await f.chatRuns())[0]!;
    expect(["queued", "running"]).toContain(queuedRun.status);
    await stopQueuedRun(h.db, queuedRun, { pressedAt: new Date().toISOString(), userId: f.userB });
    const receipt = (await f.wakes()).find(wake => {
      const payload = (wake.payload ?? {}) as Record<string, unknown>;
      const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
      return wake.requestedByActorType === "agent" && wake.requestedByActorId === f.ann.id &&
        (payload.commentId === commentId ||
          (Array.isArray(context.wakeCommentIds) && context.wakeCommentIds.includes(commentId)));
    });
    expect(receipt, "parked peer receipt").toBeDefined();
    expect(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((receipt!.payload as Record<string, unknown>)?.executionWait).toMatchObject({
      reason: "issue_blocked", [PARKED_BLOCKED_CHAT_PEER_COMMENT_KEY]: true,
    });
    const comments = await h.db.select().from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id)));
    expect(comments.find(comment => comment.id === commentId)?.body).toBe(body);
  }, 60_000);

  it("keeps a parked peer receipt through Pause and Resume does not start it while Block holds", async () => {
    const f = await fixture();
    const { commentId } = await blockedParkedPeer(f);
    const before = (await f.wakes()).find(wake => {
      const payload = (wake.payload ?? {}) as Record<string, unknown>;
      return payload.commentId === commentId;
    })!;
    await f.lifecycle.pauseAgent(f.bea.id);
    await heartbeatService(h.db).agentInvocationStopBlocker(
      [f.bea.id], "Agent lifecycle stop requested", { preservePauseDeferred: true });
    const paused = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, before.id));
    expect(paused[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((paused[0]!.payload as Record<string, unknown>)?.executionWait).toMatchObject({
      reason: "issue_blocked", [PARKED_BLOCKED_CHAT_PEER_COMMENT_KEY]: true,
    });
    await f.lifecycle.resumeAgent(f.bea.id);
    await f.productSweep();
    await f.dispatchQueued();
    const after = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, before.id));
    expect(after[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await f.chatRuns()).toEqual([]);
  }, 60_000);

  it("never adopts a parked peer note across the owner's /new", async () => {
    const f = await fixture();
    await makeBeaReady(f);
    const { path, commentId } = await blockedParkedPeer(f);
    try {
      await f.board.post(`${path}/comments`).send({ body: "/new", clientRequestId: randomUUID() }).expect(201);
      const [afterNew] = await h.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.chat.id));
      if (afterNew?.status === "blocked") await f.board.patch(path).send({ status: "todo" }).expect(200);
      await f.dispatchQueued();
      await f.dispatchQueued();
      await waitForReal(async () => {
        const [issue] = await h.db.select({ generation: issues.conversationSessionGeneration,
          boundary: issues.conversationBoundaryCommentId }).from(issues).where(eq(issues.id, f.chat.id));
        if (!issue?.boundary || (issue.generation ?? 0) < 1) throw new Error("owner /new boundary missing");
      }, { timeout: 10_000 });
      await f.board.post(`${path}/comments`).send({ body: "A fresh session message", clientRequestId: randomUUID() }).expect(201);
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      for (const run of await f.chatRuns()) {
        const ids = (run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [];
        expect(ids, `run ${run.id} adopted the pre-/new peer note: ${JSON.stringify(run.contextSnapshot)}`)
          .not.toContain(commentId);
        const wake = await buildPaperclipWakePayload({ db: h.db, companyId: f.companyId, agentId: f.bea.id,
          runId: run.id, contextSnapshot: { ...run.contextSnapshot, conversationMode: true } });
        expect((wake?.comments ?? []).map(comment => comment.id)).not.toContain(commentId);
      }
      const parked = (await f.wakes()).find(wake => {
        const payload = (wake.payload ?? {}) as Record<string, unknown>;
        return payload.commentId === commentId;
      });
      expect(parked).toMatchObject({ status: "deferred_issue_execution", runId: null });
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  it("a busy Unblock promotes the successor with the parked peer note", async () => {
    const f = await fixture();
    await makeBeaReady(f);
    const path = `/api/issues/${f.chat.id}`;
    try {
      closeProcessRunAdmission();
      await f.board.post(`${path}/comments`).send({ body: "Please look at this first",
        clientRequestId: randomUUID() }).expect(201);
      await waitForReal(async () => {
        if ((await f.chatRuns()).length === 0) throw new Error("earlier queued chat run missing");
      }, { timeout: 10_000 });
      const earlier = (await f.chatRuns())[0]!;
      expect(earlier.status).toBe("queued");
      await f.board.patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const peerId = `/api/companies/${f.companyId}/primary-agents/${f.userB}/messages`;
      const body = `Peer note ${randomUUID()}`;
      const sent = await f.peer.post(peerId).send({ body, idempotencyKey: `peer-blocked-${randomUUID()}` }).expect(201);
      const commentId = sent.body.commentId as string;
      await f.board.patch(path).send({ status: "todo" }).expect(200);
      const unblockOf = (wake: Awaited<ReturnType<typeof f.wakes>>[number]) => {
        const payload = (wake.payload ?? {}) as Record<string, unknown>;
        const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
        return wake.reason === "issue_status_changed" || context.wakeReason === "issue_status_changed";
      };
      await waitForReal(async () => {
        if (!(await f.wakes()).some(unblockOf)) throw new Error("unblock wake missing");
      }, { timeout: 10_000 });
      const unblock = (await f.wakes()).find(unblockOf)!;
      expect(unblock).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await f.dispatchQueued();
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      const allRuns = await f.chatRuns();
      const successors = allRuns.filter(run => run.id !== earlier.id);
      const carriers = successors.filter(run =>
        (((run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? []).includes(commentId)));
      expect(carriers.length, `successors: ${JSON.stringify(successors.map(run => ({ id: run.id, status: run.status,
        context: run.contextSnapshot })))}`).toBeGreaterThanOrEqual(1);
      const parked = (await f.wakes()).find(wake => {
        const payload = (wake.payload ?? {}) as Record<string, unknown>;
        const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
        return wake.requestedByActorType === "agent" && (payload.commentId === commentId ||
          (Array.isArray(context.wakeCommentIds) && context.wakeCommentIds.includes(commentId)));
      });
      expect(parked).toMatchObject({ status: "coalesced" });
      expect(successors.map(run => run.id)).toContain(parked!.runId);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  it("an acknowledged live Pi Stop does not restore an adopted parked peer opening input", async () => {
    const f = await fixture();
    const { commentId } = await blockedParkedPeer(f);
    const parked = (await f.wakes()).find(wake => {
      const payload = (wake.payload ?? {}) as Record<string, unknown>;
      return payload.commentId === commentId;
    })!;
    const runId = randomUUID();
    const boot = currentControllerBootId();
    try {
      await h.db.insert(heartbeatRuns).values({
        id: runId, companyId: f.companyId, agentId: f.bea.id, issueId: f.chat.id, nativeIssueId: f.chat.id,
        scopeKind: "issue", status: "running", startedAt: new Date(), runtimeMode: "native",
        runtimeModeResolvedAt: new Date(), invocationSource: "automation", responsibleUserId: f.userB,
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
        contextSnapshot: { issueId: f.chat.id, taskKey: f.chat.id, conversationMode: true,
          wakeCommentIds: [commentId], wakeCommentId: commentId, commentId },
      });
      await h.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.chat.id));
      await h.db.update(agentWakeupRequests).set({ status: "coalesced", runId, finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, parked.id));
      await h.db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.chat.id, runId,
        controllerBootId: boot, controllerGeneration: 1, leaseExpiresAt: new Date(Date.now() + 120_000),
        leaseOwner: "owner", phase: "observed" });
      await h.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId, agentId: f.bea.id, seq: 1,
        eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
      const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const admitted = await admitPersonStop(h.db, run!, { userId: f.userB,
        pressedAt: new Date().toISOString(), requestId: null });
      expect(admitted.kind).toBe("turn");
      await h.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId, agentId: f.bea.id, seq: 2,
        eventType: "turn.interrupted", payload: { prpEvent: { turnId: "turn-1" } } });
      setNativeExecutionActive(runId, true);
      try {
        await deliverOwnedPersonStops(h.db, [runId], boot, new AbortController().signal);
      } finally {
        setNativeExecutionActive(runId, false);
      }
      const [after] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked.id));
      expect(after).toMatchObject({ status: "coalesced", runId });
      expect((await h.db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId),
        eq(issueComments.issueId, f.chat.id)))).map(comment => comment.id)).toContain(commentId);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  it("Pause after adoption before dispatch restores the coalesced parked peer receipt", async () => {
    const f = await fixture();
    const { path, commentId } = await blockedParkedPeer(f);
    try {
      await f.board.patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(wake => wake.reason === "issue_status_changed")) throw new Error("unblock wake missing");
      }, { timeout: 10_000 });
      await f.queueOnly();
      await waitForReal(async () => {
        if ((await f.chatRuns()).length === 0) throw new Error("queued chat run missing");
      }, { timeout: 10_000 });
      const queued = (await f.chatRuns())[0]!;
      expect((queued.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? []).toContain(commentId);
      const parked = (await f.wakes()).find(wake => {
        const payload = (wake.payload ?? {}) as Record<string, unknown>;
        const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
        return wake.requestedByActorType === "agent" && (payload.commentId === commentId ||
          (Array.isArray(context.wakeCommentIds) && context.wakeCommentIds.includes(commentId)));
      })!;
      expect(parked).toMatchObject({ status: "coalesced", runId: queued.id });
      await h.db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "fixture/model" } })
        .where(eq(agents.id, f.bea.id));
      await f.lifecycle.pauseAgent(f.bea.id);
      await heartbeatService(h.db).agentInvocationStopBlocker([f.bea.id], "Cancelled due to agent pause",
        { preservePauseDeferred: true });
      await f.productSweep();
      const [after] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked.id));
      expect(after).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect((after!.payload as Record<string, unknown>)?.executionWait).toMatchObject({
        reason: "issue_blocked", [PARKED_BLOCKED_CHAT_PEER_COMMENT_KEY]: true,
      });
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  it("Compact now does not consume a restored parked peer receipt without sending it", async () => {
    const f = await fixture();
    await makeBeaReady(f);
    const { commentId } = await blockedParkedPeer(f);
    try {
      await h.db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.chat.id));
      await h.db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } })
        .where(eq(agents.id, f.bea.id));
      resetProcessRunAdmissionForTests();
      closeProcessRunAdmission();
      const accepted = await f.board.post(`/api/issues/${f.chat.id}/context/compact`).send({}).expect(202);
      const parked = (await f.wakes()).find(wake => {
        const payload = (wake.payload ?? {}) as Record<string, unknown>;
        return payload.commentId === commentId;
      })!;
      expect(parked).toMatchObject({ status: "deferred_issue_execution", runId: null });
      const [compactRun] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, accepted.body.runId));
      expect(compactRun?.contextSnapshot?.contextCompactionRequestId).toBe(accepted.body.requestId);
      expect(((compactRun?.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [])).not.toContain(commentId);
      expect(parked.runId).not.toBe(compactRun?.id);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);
});
