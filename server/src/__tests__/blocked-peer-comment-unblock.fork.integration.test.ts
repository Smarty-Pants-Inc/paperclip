import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships,
  heartbeatRuns, issueApprovals, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

// This suite writes only fixture rows for the failed source run, its recovery
// action, the board's approval wait, and the peer reviewer's own active run.
// Comments, Blocks, comments after the Block, queued-comment Reorder, sweeps
// and queue dispatch all run through the real routes/services and embedded
// Postgres; no test writes a wake/receipt or queued-comment row directly.
describeAttentionEmbeddedPostgres("a peer comment skipped during a Block reaches the Unblock run", () => {
  const h = createAttentionServiceHarness();
  const HOLD = { owner: "board", action: "Wait for sign-off" };

  async function fixture() {
    resetBacklogContinuationPacingForTests(h.db);
    const { companyId, workerId: agentId, reviewerId: sender } = await h.seedCompany("SOB");
    const db = h.db, userId = randomUUID(), sourceRunId = randomUUID();
    const ago = (hours: number) => new Date(Date.now() - hours * 3_600_000);
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: ago(5), updatedAt: ago(5) });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued')"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, agentId));
    const issueId = await h.insertIssue({ companyId, identifier: "SOB-1", title: "Finish from saved work", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, createdAt: ago(5), updatedAt: ago(4) });
    // A pending approval keeps the automatic continuation from starting before
    // the person's comment has been saved as the opening. The test approves it
    // through the fixture once the opening is saved; no run starts from that
    // approval alone.
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    // Source run lost its controller lease before any provider turn.
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, issueId, nativeIssueId: issueId, agentId, responsibleUserId: userId,
      runtimeMode: "native", nativePhase: "terminal_failure", status: "failed", errorCode: "controller_lease_lost", invocationSource: "assignment",
      contextSnapshot: { issueId }, createdAt: ago(4), startedAt: ago(4), finishedAt: ago(3) });
    const cause = "native_continuation_requires_reconciliation";
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: sourceRunId, phase: "terminal_failure", recoveryState: "blocked", failureCode: cause });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause, fingerprint: `native-continuation:${sourceRunId}`, status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      nextAction: "Preserve the last save", createdAt: ago(3), evidence: { runId: sourceRunId, originalFailureCode: "controller_lease_lost",
        systemRecovery: { ...createSystemRecovery(sourceRunId), state: "complete", phase: "reconcile_effects" } } });
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const actionId = action!.id;
    const readAction = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;
    await settleUnrecoverableExecutions(db, ago(2));
    await db.update(issues).set({ status: "in_progress", blockedTransitionAt: null, updatedAt: ago(1) }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    const scope = { companyId, issueId };
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const taskRuns = () => db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId),
      ne(heartbeatRuns.id, sourceRunId),
      sql`coalesce(${heartbeatRuns.contextSnapshot}->>'wakeReason', '') <> 'issue_disposition_repair'`,
    ));
    const startedRuns = async () => (await taskRuns()).filter(run => run.status !== "cancelled");
    async function reviewRun() {
      const taskId = await h.insertIssue({ companyId, identifier: `SOB-${randomUUID().slice(0, 8)}`, title: "Review this task", status: "in_progress",
        assigneeAgentId: sender, responsibleUserId: userId });
      const [run] = await db.insert(heartbeatRuns).values({ companyId, issueId: taskId, agentId: sender,
        status: "running", startedAt: new Date(), contextSnapshot: { issueId: taskId }, responsibleUserId: userId }).returning();
      return run!.id;
    }
    function app(actor?: "peer", peerRunId?: string) {
      const a = express();
      a.use(express.json());
      a.use((req, _res, next) => {
        req.actor = actor === "peer"
          ? { type: "agent", source: "agent_key", agentId: sender, companyId, runId: peerRunId }
          : { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
            memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      a.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      a.use(errorHandler);
      return request(a);
    }
    async function productSweep() {
      const worker = heartbeatService(db);
      // The same periodic checks the server registers: assigned-work invariant,
      // execution disposition (which calls continueHeldExecutions with its own
      // clock), execution continuation delivery, deferred receipts, and drain.
      await worker.checkAssignedWorkInvariant(scope);
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, worker.wakeup);
      await worker.resumeDeferredExecutionReceipts({ companyId });
      await worker.drainActiveRunExecutions();
    }
    async function dispatchQueued() {
      const worker = heartbeatService(db);
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      closeProcessRunAdmission();
    }
    async function describeStarts() {
      const rows = await taskRuns();
      const receipts = await wakes();
      return Promise.all(rows.map(async run => {
        const primary = run.wakeupRequestId ? receipts.find(wake => wake.id === run.wakeupRequestId) : null;
        return {
          status: run.status,
          wakeReason: run.contextSnapshot?.wakeReason ?? null,
          wakeCommentIds: run.contextSnapshot?.wakeCommentIds ?? [],
          primaryWake: primary ? { reason: primary.reason, actorType: primary.requestedByActorType, actorId: primary.requestedByActorId } : null,
          receipts: receipts.filter(wake => wake.runId === run.id).map(wake => ({
            reason: wake.reason, status: wake.status, actorType: wake.requestedByActorType,
            actorId: wake.requestedByActorId, commentId: wake.payload?.commentId ?? null,
          })),
        };
      }));
    }
    return { ...scope, actionId, agentId, userId, sender, sourceRunId, readAction, heartbeat, wakes, taskRuns, startedRuns,
      reviewRun, app, productSweep, dispatchQueued, describeStarts };
  }

  async function savedOpeningThenBlock(f: Awaited<ReturnType<typeof fixture>>, openings = 1) {
    const board = f.app(), path = `/api/issues/${f.issueId}`;
    const openingIds: string[] = [];
    closeProcessRunAdmission();
    for (let index = 0; index < openings; index++) {
      const note = await board.post(`${path}/comments`).send({ body: `Saved opening ${index + 1}.` }).expect(201);
      openingIds.push(note.body.id);
      await waitForReal(async () => {
        const wake = (await f.wakes()).find(row => row.payload?.commentId === note.body.id);
        if (!wake || wake.requestedByActorType !== "user" || wake.status !== "deferred_issue_execution" || wake.runId !== null) {
          throw new Error(`saved opening ${note.body.id} is not a deferred person receipt`);
        }
      }, { timeout: 10_000 });
    }
    expect(await f.startedRuns(), "saved opening admitted a run before Block").toEqual([]);
    // The fixture's approval wait is lifted; the held-execution pass records
    // the person's saved comment as the saved-input continuation. It starts no
    // run until a real trigger arrives.
    await h.db.update(approvals).set({ status: "approved" }).where(eq(approvals.companyId, f.companyId));
    await continueHeldExecutions(h.db);
    await waitForReal(async () => {
      const action = await f.readAction();
      const fresh = action.evidence?.freshContinuation as { delivery?: string } | undefined;
      if (fresh?.delivery !== "saved_input") throw new Error("saved-input continuation was not recorded");
    }, { timeout: 10_000 });
    expect(await f.startedRuns(), "saved-input continuation admitted a run before Block").toEqual([]);
    await board.patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
    const [issue] = await h.db.select({ status: issues.status, blockedTransitionAt: issues.blockedTransitionAt, unblockDescriptor: issues.unblockDescriptor })
      .from(issues).where(eq(issues.id, f.issueId));
    expect(issue).toMatchObject({ status: "blocked", unblockDescriptor: HOLD });
    expect(issue?.blockedTransitionAt).toBeTruthy();
    expect(await f.startedRuns(), "Block itself admitted a run").toEqual([]);
    for (const id of openingIds) {
      expect((await f.wakes()).find(row => row.payload?.commentId === id)).toMatchObject({
        requestedByActorType: "user", status: "deferred_issue_execution", runId: null });
    }
    return openingIds;
  }

  async function waitForWake(f: Awaited<ReturnType<typeof fixture>>, predicate: (w: any) => boolean, label: string) {
    await waitForReal(async () => {
      if (!(await f.wakes()).some(predicate)) throw new Error(`${label} missing`);
    }, { timeout: 10_000 });
  }

  async function skippedPeerWake(f: Awaited<ReturnType<typeof fixture>>, commentId: string) {
    await waitForWake(f, w => w.payload?.commentId === commentId && w.status === "skipped", `skipped peer wake ${commentId}`);
    return (await f.wakes()).find(w => w.payload?.commentId === commentId && w.status === "skipped")!;
  }

  async function skippedPeerWakes(f: Awaited<ReturnType<typeof fixture>>, commentId: string) {
    return (await f.wakes()).filter(w => w.payload?.commentId === commentId && w.status === "skipped" &&
      (w.reason === "issue_blocked" || w.reason === "issue_dependencies_blocked"));
  }

  async function waitForSkippedPeerWakeCount(f: Awaited<ReturnType<typeof fixture>>, commentId: string, count: number) {
    await waitForReal(async () => {
      if ((await skippedPeerWakes(f, commentId)).length < count) {
        throw new Error(`skipped peer wakes for ${commentId} reached ${(await skippedPeerWakes(f, commentId)).length}, not ${count}`);
      }
    }, { timeout: 10_000 });
    return skippedPeerWakes(f, commentId);
  }

  it("RED: the first Unblock run carries the skipped peer comment once after the person's saved opening", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Peer update after Block." }).expect(201);
      const skipped = await skippedPeerWake(f, peer.body.id);
      expect(skipped).toMatchObject({ reason: "issue_blocked", requestedByActorType: "agent", runId: null });
      await f.dispatchQueued();
      expect(await f.startedRuns(), "peer comment started a run while blocked").toEqual([]);
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => w.reason === "issue_status_changed", "unblock wake");
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      const runs = await f.startedRuns();
      expect(runs, `unblock run report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      const comments = runs[0]!.contextSnapshot?.wakeCommentIds as string[] | undefined;
      expect(comments).toEqual([openingId, peer.body.id]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("RED: a status-plus-comment PATCH delivers the skipped peer comment on the winning wake", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Peer update before the combined Unblock." }).expect(201);
      const skipped = await skippedPeerWake(f, peer.body.id);
      const combined = await f.app("peer", await f.reviewRun()).patch(path)
        .send({ status: "todo", comment: "Unblock and report the peer note." }).expect(200);
      const combinedCommentId = combined.body.comment.id as string;
      await waitForWake(f, w => w.reason === "issue_commented" &&
        queuedCommentIdsFromWakePayload(w.payload).includes(combinedCommentId), "combined unblock wake");
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (!runs.some(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id) &&
          queuedCommentIdsFromRunContext(run.contextSnapshot).includes(combinedCommentId))) {
          throw new Error(`combined unblock run has not carried both peer comments: ${JSON.stringify(await f.describeStarts())}`);
        }
      }, { timeout: 15_000 });
      const runs = await f.startedRuns();
      const carrying = runs.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id));
      expect(carrying, `combined unblock report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      expect(queuedCommentIdsFromRunContext(carrying[0]!.contextSnapshot)).toEqual(
        expect.arrayContaining([openingId, peer.body.id, combinedCommentId]),
      );
      expect((await f.wakes()).find(w => w.id === skipped.id)?.payload?.carriedOnUnblock).toBe(true);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 90_000);

  it("RED: a daily-cap refusal on Unblock leaves the skipped peer comment for the next Unblock", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Peer update before the capped Unblock." }).expect(201);
      const skipped = await skippedPeerWake(f, peer.body.id);
      await h.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxDailyRuns: 0 } } })
        .where(eq(agents.id, f.agentId));
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => w.reason === "heartbeat.daily_run_limit" && w.status === "skipped", "daily cap wake");
      await f.dispatchQueued();
      expect(await f.startedRuns(), "daily-cap refusal admitted a run").toEqual([]);
      expect((await f.wakes()).find(w => w.id === skipped.id)?.payload?.carriedOnUnblock,
        "daily-cap refusal consumed the skipped peer receipt").not.toBe(true);
      await h.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
        .where(eq(agents.id, f.agentId));
      await f.app().patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => w.reason === "issue_status_changed" && w.status !== "skipped" &&
        queuedCommentIdsFromWakePayload(w.payload).includes(peer.body.id), "recovery unblock wake");
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (!runs.some(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id))) {
          throw new Error(`peer comment not delivered after cap was lifted: ${JSON.stringify(await f.describeStarts())}`);
        }
      }, { timeout: 15_000 });
      const delivering = (await f.startedRuns()).filter(run =>
        queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id));
      expect(delivering).toHaveLength(1);
      expect(queuedCommentIdsFromRunContext(delivering[0]!.contextSnapshot)).toContain(openingId);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("RED: an identical peer comment repeated in a second Block cycle is not delivered again", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peerRunId = await f.reviewRun();
      const peer = await f.app("peer", peerRunId).post(`${path}/comments`)
        .send({ body: "Repeated identical peer update." }).expect(201);
      await skippedPeerWake(f, peer.body.id);
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => w.reason === "issue_status_changed" && w.status !== "skipped", "first unblock wake");
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (!runs.some(run => run.status === "succeeded" &&
          queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id))) {
          throw new Error("first Unblock did not deliver the peer comment");
        }
      }, { timeout: 15_000 });
      const firstDeliveries = (await f.startedRuns()).filter(run =>
        queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id));
      expect(firstDeliveries).toHaveLength(1);
      expect(queuedCommentIdsFromRunContext(firstDeliveries[0]!.contextSnapshot)).toEqual([openingId, peer.body.id]);
      await f.productSweep();
      await f.dispatchQueued();

      await f.app().patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const repeated = await f.app("peer", peerRunId).post(`${path}/comments`)
        .send({ body: "Repeated identical peer update." }).expect(201);
      expect(repeated.body.id).toBe(peer.body.id);
      await waitForSkippedPeerWakeCount(f, peer.body.id, 2);
      const wakesBeforeSecondUnblock = new Set((await f.wakes()).map(w => w.id));
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => !wakesBeforeSecondUnblock.has(w.id) &&
        w.payload?._paperclipWakeContext?.source === "issue.status_change", "second unblock wake");
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (runs.length < 2) throw new Error(`second Unblock did not start a run: ${JSON.stringify(await f.describeStarts())}`);
      }, { timeout: 15_000 });
      const runs = await f.startedRuns();
      const afterSecond = runs.filter(run => run.id !== firstDeliveries[0]!.id);
      expect(afterSecond.length).toBeGreaterThanOrEqual(1);
      for (const run of afterSecond) {
        expect(queuedCommentIdsFromRunContext(run.contextSnapshot), "the repeated peer comment was delivered again")
          .not.toContain(peer.body.id);
      }
      const deliveries = runs.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id));
      expect(deliveries).toHaveLength(1);
      await waitForReal(async () => {
        const consumed = (await skippedPeerWakes(f, peer.body.id)).filter(w => w.payload?.carriedOnUnblock === true);
        if (consumed.length !== 2) throw new Error(`skipped peer receipts consumed=${consumed.length}`);
      }, { timeout: 10_000 });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("control: a peer comment during Block still starts no run", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Peer update while blocked." }).expect(201);
      await skippedPeerWake(f, peer.body.id);
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      expect(await f.startedRuns()).toEqual([]);
      expect((await f.wakes()).find(w => w.payload?.commentId === openingId)).toMatchObject({
        requestedByActorType: "user", status: "deferred_issue_execution", runId: null });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("control: a person's comment during Block keeps today's handling", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Peer update before the person's comment." }).expect(201);
      await skippedPeerWake(f, peer.body.id);
      const note = await f.app().post(`${path}/comments`).send({ body: "New person message after Block." }).expect(201);
      await waitForWake(f, w => w.payload?.commentId === note.body.id, "person comment wake");
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      const runs = await f.startedRuns();
      expect(runs, `person comment run report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      const comments = (runs[0]!.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [];
      expect(comments.filter(id => id === openingId)).toHaveLength(1);
      expect(comments.filter(id => id === note.body.id)).toHaveLength(1);
      expect(comments).not.toContain(peer.body.id);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("control: nothing is delivered twice across a second Block", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peer1 = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "First skipped peer update." }).expect(201);
      await skippedPeerWake(f, peer1.body.id);
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => w.reason === "issue_status_changed", "first unblock wake");
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (runs.length < 1 || runs[0]!.status !== "succeeded") throw new Error("first unblock run did not finish");
      }, { timeout: 10_000 });
      const first = await f.startedRuns();
      expect(first, `first unblock report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      expect(first[0]!.contextSnapshot?.wakeCommentIds).toEqual([openingId, peer1.body.id]);
      await f.productSweep();
      await f.dispatchQueued();

      await f.app().patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const peer2 = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Second skipped peer update." }).expect(201);
      await skippedPeerWake(f, peer2.body.id);
      const wakesBeforeSecondUnblock = new Set((await f.wakes()).map(w => w.id));
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => !wakesBeforeSecondUnblock.has(w.id) &&
        w.payload?._paperclipWakeContext?.source === "issue.status_change", "second unblock wake");
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (!runs.some(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer2.body.id))) {
          throw new Error(`peer2 was not delivered: ${JSON.stringify(await f.describeStarts())}`);
        }
      }, { timeout: 15_000 });
      const runs = await f.startedRuns();
      const deliveries = (id: string) => runs.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(id));
      expect(deliveries(peer1.body.id), "first skipped peer comment was delivered twice").toHaveLength(1);
      expect(deliveries(peer1.body.id)[0]!.id).toBe(first[0]!.id);
      expect(deliveries(peer2.body.id), "second skipped peer comment delivery count").toHaveLength(1);
      const statusWakes = (await f.wakes()).filter(w => w.reason === "issue_status_changed");
      const peer1Status = statusWakes.filter(w => queuedCommentIdsFromWakePayload(w.payload).includes(peer1.body.id));
      expect(peer1Status, "a later unblock wake carried the first skipped peer comment again").toHaveLength(1);
      await waitForReal(async () => {
        const peer2Wake = (await f.wakes()).find(w => w.payload?.commentId === peer2.body.id && w.reason === "issue_blocked");
        if (peer2Wake?.payload?.carriedOnUnblock !== true) throw new Error("second unblock did not consume the new skipped comment receipt");
      }, { timeout: 10_000 });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 90_000);

  it("RED: deleting the only skipped peer note keeps a status-only Unblock start", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      closeProcessRunAdmission();
      await h.db.update(approvals).set({ status: "approved" }).where(eq(approvals.companyId, f.companyId));
      await continueHeldExecutions(h.db);
      await f.app().patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const peerRunId = await f.reviewRun();
      const peer = await f.app("peer", peerRunId).post(`${path}/comments`)
        .send({ body: "Only skipped peer note." }).expect(201);
      await skippedPeerWake(f, peer.body.id);
      const wakesBeforeUnblock = new Set((await f.wakes()).map(w => w.id));
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForWake(f, w => !wakesBeforeUnblock.has(w.id) &&
        w.reason === "issue_status_changed" && w.status !== "skipped", "unblock wake");
      await issueService(h.db).tombstoneComment(peer.body.id, { actorType: "agent", agentId: f.sender, runId: peerRunId });
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (runs.length < 1) throw new Error(`status-only Unblock did not start: ${JSON.stringify(await f.describeStarts())}`);
      }, { timeout: 15_000 });
      const runs = await f.startedRuns();
      expect(runs, `status-only Unblock report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      expect(queuedCommentIdsFromRunContext(runs[0]!.contextSnapshot), "deleted peer note stayed on the status-only run")
        .not.toContain(peer.body.id);
      expect(queuedCommentIdsFromRunContext(runs[0]!.contextSnapshot)).toEqual([]);
      expect(runs[0]!.status).toBe("succeeded");
    } finally { resetProcessRunAdmissionForTests(); }
  }, 90_000);

  it("RED: concurrent Unblocks carry one skipped peer comment once", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      await savedOpeningThenBlock(f, 1);
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`)
        .send({ body: "Peer update before concurrent Unblocks." }).expect(201);
      const skipped = await skippedPeerWake(f, peer.body.id);
      const wakesBefore = new Set((await f.wakes()).map(w => w.id));
      let signalIssueLocked!: () => void;
      const issueLocked = new Promise<void>(resolve => { signalIssueLocked = resolve; });
      let releaseIssue!: () => void;
      const issueMayRelease = new Promise<void>(resolve => { releaseIssue = resolve; });
      const locker = h.db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
        signalIssueLocked();
        await issueMayRelease;
      });
      await issueLocked;
      const pending = Promise.all([
        f.app().patch(path).send({ status: "todo" }),
        f.app().patch(path).send({ status: "todo" }),
      ]);
      await waitForReal(async () => {
        const rows = await h.db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
          where wait_event_type = 'Lock'`);
        if (Number(rows[0]?.waiting ?? 0) < 2) throw new Error(`only ${rows[0]?.waiting ?? 0} issue updates wait on the row lock`);
      }, { timeout: 10_000 });
      // Hold the issue row again while both route wakeups are submitted. Both
      // routes already read the skipped receipt before either admission can
      // consume it, which is the concurrent-Unblock race.
      let signalAdmissionLocked!: () => void;
      const admissionLocked = new Promise<void>(resolve => { signalAdmissionLocked = resolve; });
      let releaseAdmission!: () => void;
      const admissionMayRelease = new Promise<void>(resolve => { releaseAdmission = resolve; });
      const admissionLocker = h.db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
        signalAdmissionLocked();
        await admissionMayRelease;
      });
      releaseIssue();
      await admissionLocked;
      await waitForReal(async () => {
        const rows = await h.db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
          where wait_event_type = 'Lock'`);
        if (Number(rows[0]?.waiting ?? 0) < 2) throw new Error(`only ${rows[0]?.waiting ?? 0} wake admissions wait on the row lock`);
      }, { timeout: 10_000 });
      releaseAdmission();
      await admissionLocker;
      const responses = await pending;
      expect(responses.map(r => r.status)).toEqual([200, 200]);
      await waitForReal(async () => {
        const statusWakes = (await f.wakes()).filter(w => !wakesBefore.has(w.id) &&
          (w.payload?._paperclipWakeContext as { source?: string } | undefined)?.source === "issue.status_change");
        if (statusWakes.length < 2) throw new Error(`concurrent Unblock wakes=${statusWakes.length}`);
      }, { timeout: 10_000 });
      const statusWakes = (await f.wakes()).filter(w => !wakesBefore.has(w.id) &&
        (w.payload?._paperclipWakeContext as { source?: string } | undefined)?.source === "issue.status_change");
      const carryingWakes = statusWakes.filter(w => queuedCommentIdsFromWakePayload(w.payload).includes(peer.body.id));
      expect(carryingWakes.length, `stale pre-lock wake ids: ${JSON.stringify(statusWakes.map(w => ({ reason: w.reason,
        status: w.status, ids: queuedCommentIdsFromWakePayload(w.payload) })))}`).toBe(1);
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      await waitForReal(async () => {
        const runs = await f.startedRuns();
        if (!runs.some(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id))) {
          throw new Error(`no Unblock run carried the peer comment: ${JSON.stringify(await f.describeStarts())}`);
        }
      }, { timeout: 15_000 });
      const runs = await f.startedRuns();
      const carrying = runs.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(peer.body.id));
      expect(carrying, `concurrent Unblock report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      expect((await f.wakes()).find(w => w.id === skipped.id)?.payload?.carriedOnUnblock).toBe(true);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);
});
