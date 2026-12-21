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
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

// This suite writes only fixture rows for the failed source run, its recovery
// action, the board's approval wait, and the peer reviewer's own active run.
// Comments, Blocks, comments after the Block, queued-comment Reorder, sweeps
// and queue dispatch all run through the real routes/services and embedded
// Postgres; no test writes a wake/receipt or queued-comment row directly.
describeAttentionEmbeddedPostgres("a saved opening cannot start a blocked task", () => {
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
      const taskId = await h.insertIssue({ companyId, identifier: "SOB-9", title: "Review this task", status: "in_progress",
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

  it("(a) a peer agent comment after Block starts no run", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const peerRunId = await f.reviewRun();
      const peer = await f.app("peer", peerRunId).post(`${path}/comments`).send({ body: "Peer update after Block." }).expect(201);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(row => row.payload?.commentId === peer.body.id)) throw new Error("peer wake missing");
      }, { timeout: 10_000 });
      const beforeDispatch = await f.describeStarts();
      await f.dispatchQueued();
      const starts = await f.describeStarts();
      const [issue] = await h.db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor })
        .from(issues).where(eq(issues.id, f.issueId));
      expect(starts, `peer comment after Block started a run: ${JSON.stringify({ openingId, peerId: peer.body.id, beforeDispatch, starts, issue })}`)
        .toEqual([]);
      expect(issue).toMatchObject({ status: "blocked", unblockDescriptor: HOLD });
      expect((await f.wakes()).filter(row => row.payload?.commentId === peer.body.id)).toMatchObject([{
        status: "skipped", reason: "issue_blocked", requestedByActorType: "agent", requestedByActorId: f.sender,
        runId: null, payload: { executionWait: { reason: "issue_blocked" } },
      }]);
      await f.productSweep();
      expect(await f.taskRuns()).toHaveLength(0);
      expect((await f.wakes()).find(row => row.payload?.commentId === openingId)).toMatchObject({
        requestedByActorType: "user", status: "deferred_issue_execution", runId: null });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("(b) reordering saved openings after Block starts no run", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const openingIds = await savedOpeningThenBlock(f, 2);
      const before = await f.app().get(`${path}/queued-comments`).expect(200);
      expect(before.body.state).toBe("deferred");
      expect(before.body.entries.length).toBeGreaterThan(0);
      // The real Reorder route exists. With two deferred receipts the projection
      // exposes only the head; ordering both is rejected as a mismatch, while
      // ordering the visible queue is accepted. Neither starts a run.
      const full = await f.app().put(`${path}/queued-comments/order`).send({
        queueId: before.body.queueId, revision: before.body.revision, orderedCommentIds: [...openingIds].reverse(),
      });
      expect([200, 409]).toContain(full.status);
      if (full.status === 409) expect(full.body.code).toBe("queued_comment_order_mismatch");
      const current = await f.app().get(`${path}/queued-comments`).expect(200);
      const visibleIds = current.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id);
      const reordered = await f.app().put(`${path}/queued-comments/order`).send({
        queueId: current.body.queueId, revision: current.body.revision, orderedCommentIds: [...visibleIds].reverse(),
      }).expect(200);
      expect(reordered.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual([...visibleIds].reverse());
      expect(await f.describeStarts(), "Reorder route after Block started a run").toEqual([]);
      await f.productSweep();
      await f.dispatchQueued();
      const starts = await f.describeStarts();
      const [issue] = await h.db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor })
        .from(issues).where(eq(issues.id, f.issueId));
      expect(starts, `Reorder after Block started a run: ${JSON.stringify({ openingIds, fullStatus: full.status, starts, issue })}`)
        .toEqual([]);
      expect(issue).toMatchObject({ status: "blocked", unblockDescriptor: HOLD });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("(c) the product periodic sweep after Block starts no run", async () => {
    const f = await fixture();
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      // No faked clock or timestamp edits: the product sweep uses its own clock.
      await f.productSweep();
      await f.dispatchQueued();
      const starts = await f.describeStarts();
      const [issue] = await h.db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor })
        .from(issues).where(eq(issues.id, f.issueId));
      expect(starts, `periodic sweep after Block started a run: ${JSON.stringify({ openingId, starts, issue })}`).toEqual([]);
      expect(issue).toMatchObject({ status: "blocked", unblockDescriptor: HOLD });
      expect((await f.wakes()).find(row => row.payload?.commentId === openingId)).toMatchObject({
        requestedByActorType: "user", status: "deferred_issue_execution", runId: null });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("control: a NEW person message after Block starts exactly one run", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      const note = await f.app().post(`${path}/comments`).send({ body: "New person message after Block." }).expect(201);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(row => row.payload?.commentId === note.body.id)) throw new Error("new person wake missing");
      }, { timeout: 10_000 });
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      const runs = await f.startedRuns();
      expect(runs, `new person message run report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      const comments = runs[0]!.contextSnapshot?.wakeCommentIds as string[] | undefined;
      expect(comments?.filter(id => id === openingId)).toHaveLength(1);
      expect(comments?.filter(id => id === note.body.id)).toHaveLength(1);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("control: an authorized peer can still request an explicit resume", async () => {
    const f = await fixture();
    try {
      const [openingId] = await savedOpeningThenBlock(f);
      const note = await f.app("peer", await f.reviewRun()).post(`/api/issues/${f.issueId}/comments`)
        .send({ body: "Resume with the agreed next step.", resume: true }).expect(201);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(row => row.payload?.commentId === note.body.id)) throw new Error("resume wake missing");
      }, { timeout: 10_000 });
      await f.dispatchQueued();
      const runs = await f.startedRuns();
      expect(runs).toHaveLength(1);
      expect(runs[0]).toMatchObject({ status: "succeeded", contextSnapshot: {
        resumeIntent: true, wakeCommentIds: [openingId, note.body.id],
      } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("does not give a peer comment the run queued before a second Block", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f);
      const note = await f.app().post(`${path}/comments`).send({ body: "Please continue." }).expect(201);
      await waitForReal(async () => {
        if (!(await f.taskRuns()).some(row => row.status === "queued")) throw new Error("person run not queued");
      }, { timeout: 10_000 });
      await f.app().patch(path).send({ status: "blocked", unblockDescriptor: HOLD }).expect(200);
      const [queued] = await f.taskRuns();
      expect(queued).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [openingId, note.body.id] } });
      const peer = await f.app("peer", await f.reviewRun()).post(`${path}/comments`).send({ body: "Peer progress." }).expect(201);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(row => row.payload?.commentId === peer.body.id)) throw new Error("peer wake missing");
      }, { timeout: 10_000 });
      expect((await f.wakes()).find(row => row.payload?.commentId === peer.body.id)).toMatchObject({ status: "skipped", runId: null });
      expect(await f.taskRuns()).toMatchObject([{ id: queued!.id, status: "queued", contextSnapshot: { wakeCommentIds: [openingId, note.body.id] } }]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  it("control: unblocking starts exactly one run carrying the saved opening once", async () => {
    const f = await fixture(), path = `/api/issues/${f.issueId}`;
    try {
      const [openingId] = await savedOpeningThenBlock(f, 1);
      await f.app().patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => {
        if (!(await f.wakes()).some(row => row.reason === "issue_status_changed")) throw new Error("unblock wake missing");
      }, { timeout: 10_000 });
      await f.dispatchQueued();
      await f.productSweep();
      await f.dispatchQueued();
      const runs = await f.startedRuns();
      expect(runs, `unblock run report: ${JSON.stringify(await f.describeStarts())}`).toHaveLength(1);
      const comments = runs[0]!.contextSnapshot?.wakeCommentIds as string[] | undefined;
      expect(comments?.filter(id => id === openingId)).toHaveLength(1);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);
});
