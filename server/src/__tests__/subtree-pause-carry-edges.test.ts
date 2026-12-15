import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues, issueTreeHoldMembers,
  issueTreeHolds, workspaceOperations,
} from "@paperclipai/db";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { deliverPendingPauseResumes, hasPendingPauseResume, HOLD_CARRY_HORIZON_MS, resumePauseInterruptedWork }
  from "../services/issue-tree-resume.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The edges of carrying a person's message across a subtree pause: the pause's start cancels the person's
// waiting wake and records the message on the hold; the release sends it once as the system's resume wake.
// Real database, the production tree control, resume pass and heartbeat wake admission; the service calls
// follow the hold routes' order (routes/issue-tree-control.ts). Process run admission is closed, so an
// admitted wake stays a queued run that is read from its row.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a person's message across a subtree pause: edges", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("subtree-pause-carry-edges-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => { resetProcessRunAdmissionForTests(); await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const actor = { actorType: "user" as const, actorId: "board-user", userId: "board-user" };
  const nativeAgent = { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } };
  /** A worker pass 30 s later: every saved receipt of the company is due again. */
  async function workerPass(companyId: string) {
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
  }
  const wakeup = (agentId: string, opts: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1]) => heartbeat.wakeup(agentId, opts);

  async function seedTask() {
    const companyId = randomUUID(), agentId = randomUUID(), rootId = randomUUID(), taskId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: rootId, companyId, title: "Root", status: "todo", priority: "medium" });
    await db.insert(issues).values({ id: taskId, companyId, parentId: rootId, title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId });
    return { companyId, agentId, rootId, taskId };
  }

  /** A person's comment and its verified waiting wake (saved, no run). */
  async function personMessage(f: { companyId: string; agentId: string }, issueId: string,
    options: { chatInbound?: boolean; conversation?: boolean } = {}) {
    const commentId = randomUUID(), requestedAt = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId, authorType: "user",
      authorUserId: "board-user", body: "Please also check the second file.", createdAt: requestedAt });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "board-user", requestedAt,
      idempotencyKey: options.chatInbound ? `chat-inbound:${commentId}`
        : options.conversation ? `conversation-comment:${commentId}` : `issue-comment:${commentId}`,
      payload: { issueId, commentId, _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    return commentId;
  }

  async function pause(f: { companyId: string; rootId: string }, beforeSweep?: () => Promise<void>) {
    const tree = issueTreeControlService(db);
    const created = await tree.createHold(f.companyId, f.rootId, { mode: "pause", reason: "operator pause", actor });
    await beforeSweep?.();
    // The route's options: this fix's carry hold, and the keep-in-sweep candidate's flag (each build ignores the other's).
    await (tree.cancelUnclaimedWakeupsForTree as (...args: unknown[]) => Promise<unknown>)(f.companyId, f.rootId,
      "Cancelled because an active subtree pause hold was created", { carryForPauseHoldId: created.hold.id, keepInteractionWakes: true });
    return created.hold.id;
  }

  async function release(f: { companyId: string; rootId: string }, holdId: string, wake = wakeup) {
    const tree = issueTreeControlService(db);
    const released = await tree.releaseHold(f.companyId, f.rootId, holdId, { reason: "operator resumed", actor });
    const currentTree = await tree.listTreeIssues(f.companyId, f.rootId);
    return resumePauseInterruptedWork(db, { companyId: f.companyId,
      issueIds: [...(released.members ?? []).map(member => member.issueId), ...currentTree.map(issue => issue.id)],
      suppressedByHoldId: released.id, rootIssueId: f.rootId, actor: { actorType: "user", actorId: "board-user" }, wakeup: wake });
  }

  /** Runs that carry the comment, and live wakes that carry it with no run (a deferred receipt still waiting). */
  async function carried(companyId: string, commentId: string) {
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`coalesce(${heartbeatRuns.contextSnapshot}->'wakeCommentIds', '[]'::jsonb) ? ${commentId}`));
    const wakes = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));
    const waiting = wakes.filter(wake => !wake.runId && !["cancelled", "skipped", "failed", "completed"].includes(wake.status));
    return { runs, wakes, waiting };
  }

  async function expectOneSystemRun(companyId: string, commentId: string) {
    const { runs, waiting, wakes } = await carried(companyId, commentId);
    expect(runs, JSON.stringify(wakes.map(wake => [wake.status, wake.reason, wake.runId]))).toHaveLength(1);
    expect(waiting).toEqual([]);
    const [wake] = wakes.filter(candidate => candidate.runId === runs[0]!.id);
    expect(wake).toMatchObject({ reason: "issue_tree_resumed", requestedByActorType: "system" });
  }

  // First in the file: the sweep's arming (hasPendingPauseResume) is read across the whole database.
  it("abandons, once, a carry still owed past the horizon behind a standing blocker, and disarms the sweep", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId);
    const holdId = await pause(f);
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "failed", finishedAt: new Date(Date.now() - 90_000), createdAt: new Date(Date.now() - 90_000),
      contextSnapshot: { issueId: f.taskId } }).returning();
    // A blocker that never clears.
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: source!.id, evidence: { runId: source!.id },
      nextAction: "Verify execution outcome" });
    await release(f, holdId);
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    const member = async () => (await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, f.taskId)))[0]!
      .returnedCommentIds;
    // Within the horizon the blocker keeps it owed, and the sweep stays armed for it.
    expect(await member()).toEqual({ commentIds: [commentId] });
    expect(await hasPendingPauseResume(db)).toBe(true);
    // The pause started past the horizon.
    await db.update(issueTreeHolds).set({ createdAt: new Date(Date.now() - HOLD_CARRY_HORIZON_MS - 60_000) })
      .where(eq(issueTreeHolds.id, holdId));
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 240_000));
    const abandoned = await member();
    expect(abandoned).toMatchObject({ commentIds: [commentId], settled: "abandoned", reason: "expired" });
    expect(await hasPendingPauseResume(db)).toBe(false);
    // A later sweep settles nothing again, and nothing ran or waits for the message.
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 360_000));
    expect(await member()).toEqual(abandoned);
    const { runs, waiting } = await carried(f.companyId, commentId);
    expect(runs).toEqual([]);
    expect(waiting).toEqual([]);
  }, 60_000);

  it("abandons the carry when the task is assigned to a person during the pause", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId);
    const holdId = await pause(f);
    await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: "board-user" }).where(eq(issues.id, f.taskId));
    await release(f, holdId);
    const [member] = await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, f.taskId));
    expect(member!.returnedCommentIds).toMatchObject({ commentIds: [commentId], settled: "abandoned", reason: "task_user_assigned" });
    expect((await carried(f.companyId, commentId)).runs).toEqual([]);
  }, 60_000);

  it("does not carry an Agent Chat conversation's message under the tree (its own delivery sends it)", async () => {
    const f = await seedTask();
    const chatId = randomUUID();
    await db.insert(issues).values({ id: chatId, companyId: f.companyId, parentId: f.rootId, title: "Chat", status: "todo",
      priority: "medium", assigneeAgentId: f.agentId, conversationAgentId: f.agentId, conversationUserId: "board-user",
      conversationState: "active" });
    // The conversation's own wake key, and a plain comment wake on the same conversation task.
    const keyed = await personMessage(f, chatId, { conversation: true });
    const plain = await personMessage(f, chatId);
    const holdId = await pause(f);
    const [member] = await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, chatId));
    // The conversation task is in the pause's snapshot, so only the exclusion keeps the messages off it.
    expect(member).toMatchObject({ skipped: false, assigneeAgentId: f.agentId });
    expect(member!.returnedCommentIds ?? null).toBeNull();
    await release(f, holdId);
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    for (const commentId of [keyed, plain]) {
      expect((await carried(f.companyId, commentId)).wakes.filter(wake => wake.reason === "issue_tree_resumed")).toEqual([]);
    }
  }, 60_000);

  it("delivers once across two pause and release cycles", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId);
    await release(f, await pause(f));
    await expectOneSystemRun(f.companyId, commentId);
    await release(f, await pause(f));
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    await expectOneSystemRun(f.companyId, commentId);
  }, 60_000);

  it("does not carry a message the person deleted during the pause", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId);
    const holdId = await pause(f);
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, commentId));
    await release(f, holdId);
    const { runs, waiting } = await carried(f.companyId, commentId);
    expect(runs).toEqual([]);
    expect(waiting).toEqual([]);
    const [member] = await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, f.taskId));
    expect(member!.returnedCommentIds).toMatchObject({ settled: "abandoned", reason: "comments_deleted" });
  }, 60_000);

  it("does not carry a message a person's Stop handed back during the pause", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId);
    const holdId = await pause(f);
    // The Stop's record of what went back to the person's input box (person-stop-before-turn.ts).
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "cancelled", finishedAt: new Date(),
      contextSnapshot: { issueId: f.taskId }, resultJson: { personStop: { requestedAt: new Date().toISOString(), returned: [commentId] } } });
    await release(f, holdId);
    const { runs, waiting } = await carried(f.companyId, commentId);
    expect(runs).toEqual([]);
    expect(waiting).toEqual([]);
  }, 60_000);

  it("does not carry an Agent Chat message; its own resume sends it", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId, { chatInbound: true });
    await release(f, await pause(f));
    const [member] = await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, f.taskId));
    expect(member!.returnedCommentIds ?? null).toBeNull();
    expect((await carried(f.companyId, commentId)).wakes.filter(wake => wake.reason === "issue_tree_resumed")).toEqual([]);
  }, 60_000);

  it("does not carry a message on a task created under the tree after the pause's snapshot", async () => {
    const f = await seedTask();
    const lateId = randomUUID();
    let commentId = "";
    const holdId = await pause(f, async () => {
      await db.insert(issues).values({ id: lateId, companyId: f.companyId, parentId: f.rootId, title: "Late task", status: "todo",
        priority: "medium", assigneeAgentId: f.agentId });
      commentId = await personMessage(f, lateId);
    });
    await release(f, holdId);
    expect((await carried(f.companyId, commentId)).wakes.filter(wake => wake.reason === "issue_tree_resumed")).toEqual([]);
  }, 60_000);

  it("keeps the message owed when a blocker appears between the check and admission, then sends it once", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f, f.taskId);
    const holdId = await pause(f);
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "failed", finishedAt: new Date(Date.now() - 90_000), createdAt: new Date(Date.now() - 90_000),
      contextSnapshot: { issueId: f.taskId } }).returning();
    let actionId = "";
    // The release's blocker check passes; the blocker lands before the wake reaches admission.
    await release(f, holdId, async (agentId, opts) => {
      const [action] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
        kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
        cause: "legacy_execution_requires_reconciliation", fingerprint: source!.id, evidence: { runId: source!.id },
        nextAction: "Verify execution outcome" }).returning();
      actionId = action!.id;
      return wakeup(agentId, opts);
    });
    const held = await carried(f.companyId, commentId);
    expect.soft(held.runs).toEqual([]);
    // No system wake is left stranded behind the blocker's wait; the message stays owed on the hold.
    expect(held.waiting).toEqual([]);
    const [member] = await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, f.taskId));
    expect.soft(member!.returnedCommentIds).toEqual({ commentIds: [commentId] });
    // The blocker clears; the next sweep sends it once, and a later sweep sends nothing more.
    await db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, actionId));
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    await expectOneSystemRun(f.companyId, commentId);
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 240_000));
    await expectOneSystemRun(f.companyId, commentId);
  }, 60_000);
  // The reassign shape: the task's previous holder (a native agent) had its run cancelled by the reassign, and that
  // run left a resolved no-replay hold; the person's wake belongs to the new assignee. A person's wake for the new
  // assignee meets the hold's source run, which belongs to the old one (explicit-native-continuation.ts, "its owner
  // changed": source_unavailable). The carry is the system's resume wake instead. While the hold stands nothing
  // runs and the message stays owed on the pause; once the restore settles the hold, exactly one run answers the
  // comment in total: the restore's own run (the carry then sends nothing) or the carry.
  for (const restoreAnswers of [false, true]) {
    it(`gives the person's message exactly one run after a reassign and a pause (${restoreAnswers ? "the restore's run" : "the carry"} answers)`, async () => {
      const companyId = randomUUID(), oldAgentId = randomUUID(), newAgentId = randomUUID(), rootId = randomUUID(), taskId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Reassign", issuePrefix: companyId.slice(0, 8) });
      await db.insert(agents).values([{ id: oldAgentId, companyId, name: "Holder", status: "idle", ...nativeAgent },
        { id: newAgentId, companyId, name: "Successor", status: "idle", ...nativeAgent }]);
      await db.insert(issues).values({ id: rootId, companyId, title: "Root", status: "todo", priority: "medium" });
      await db.insert(issues).values({ id: taskId, companyId, parentId: rootId, title: "Task", status: "todo",
        priority: "medium", assigneeAgentId: newAgentId });
      const f = { companyId, agentId: newAgentId, rootId, taskId };
      const stoppedAt = new Date(Date.now() - 90_000);
      const [old] = await db.insert(heartbeatRuns).values({ companyId, agentId: oldAgentId, status: "cancelled",
        runtimeMode: "native", invocationSource: "assignment", nativeIssueId: taskId, errorCode: "issue_reassigned",
        startedAt: new Date(stoppedAt.getTime() - 30_000), finishedAt: stoppedAt, createdAt: new Date(stoppedAt.getTime() - 40_000),
        contextSnapshot: { issueId: taskId, taskId } }).returning();
      const evidence = { runId: old!.id, automaticRecovery: { policy: "preserve_without_replay_v1", runId: old!.id, replay: "blocked",
        actionOutcome: "unknown", recordedAt: stoppedAt.toISOString() } };
      const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: taskId, kind: "active_run_watchdog",
        cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${old!.id}`, status: "resolved",
        outcome: "blocked", ownerType: "system", resolvedAt: stoppedAt, createdAt: stoppedAt, updatedAt: stoppedAt, attemptCount: 1,
        nextAction: "Press Retry to continue from the last saved version in a new workspace.", evidence }).returning();
      const commentId = await personMessage(f, taskId);
      const holdId = await pause(f);
      await release(f, holdId);
      for (let pass = 0; pass < 3; pass += 1) await workerPass(companyId);
      const waits = async () => (await carried(companyId, commentId)).waiting
        .map(wake => (wake.payload as { executionWait?: { reason?: string } } | null)?.executionWait?.reason ?? "none");
      expect(await getExecutionBlocker(db, companyId, taskId)).toMatchObject({ recoveryActionId: hold!.id, canContinue: false });
      // While the hold stands: nothing runs and nothing waits; the message is owed on the pause.
      expect.soft((await carried(companyId, commentId)).runs).toEqual([]);
      expect.soft(await waits()).toEqual([]);
      const member = async () => (await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, taskId)))[0]!
        .returnedCommentIds;
      expect.soft(await member()).toEqual({ commentIds: [commentId] });

      // The restore saves the stopped run's files back into the task workspace; the hold releases for the new owner.
      const recoveryOp = randomUUID(), finishedAt = new Date();
      await db.insert(workspaceOperations).values([
        { id: recoveryOp, companyId, issueId: taskId, heartbeatRunId: old!.id, phase: "workspace_recovery", status: "succeeded",
          metadata: { recoveryActionId: hold!.id }, finishedAt },
        { companyId, issueId: taskId, heartbeatRunId: old!.id, phase: "workspace_finalize", status: "succeeded",
          metadata: { owningService: "workspace_recovery", preservationOperationIds: [recoveryOp] }, finishedAt },
      ]);
      await db.update(issueRecoveryActions).set({ updatedAt: finishedAt, evidence: { ...evidence,
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" },
        systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, sourceRunId: old!.id, state: "complete",
          preservationOperationIds: [recoveryOp] },
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: old!.id, status: "recovered" } } })
        .where(eq(issueRecoveryActions.id, hold!.id));
      expect(await getExecutionBlocker(db, companyId, taskId)).toBeNull();
      if (restoreAnswers) {
        // The restore's continuation run answered the comment.
        const started = new Date();
        await db.insert(heartbeatRuns).values({ companyId, agentId: newAgentId, status: "succeeded", runtimeMode: "native",
          invocationSource: "automation", nativeIssueId: taskId, startedAt: started, finishedAt: new Date(started.getTime() + 1_000),
          contextSnapshot: { issueId: taskId, taskId, wakeCommentIds: [commentId] } });
      }
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
      for (let pass = 0; pass < 3; pass += 1) await workerPass(companyId);
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 240_000));

      // Exactly one run answers the comment across the whole sequence, and nothing waits for it.
      const { runs } = await carried(companyId, commentId);
      const trace = JSON.stringify((await carried(companyId, commentId)).wakes.map(wake => [wake.status, wake.reason,
        wake.requestedByActorType, wake.runId, (wake.payload as { executionWait?: { reason?: string } } | null)?.executionWait?.reason ?? null]));
      expect(await waits(), trace).not.toContain("source_unavailable");
      expect(runs, trace).toHaveLength(1);
      expect(await waits(), trace).toEqual([]);
      if (restoreAnswers) {
        expect(runs[0]!.status).toBe("succeeded");
        expect((await carried(companyId, commentId)).wakes.filter(wake => wake.reason === "issue_tree_resumed")).toEqual([]);
      } else {
        await expectOneSystemRun(companyId, commentId);
      }
      // The carry's record is closed.
      expect(await member()).toMatchObject({ commentIds: [commentId], settled: "delivered" });
    }, 60_000);
  }

  // Seen on a live build: the person's comment waits behind the task's live run, the pause lands
  // ~200 ms later and cancels the waiting wake, and the run ends having answered only an earlier comment. The
  // pause either stopped that run (its restart carries the comment) or the run finished on its own (the carry
  // sends it). Either way exactly one later run carries the comment.
  for (const runEnd of ["stopped by the pause", "finished on its own"] as const) {
    it(`gives a message deferred behind a live run exactly one later run (the run ${runEnd})`, async () => {
      const f = await seedTask();
      const earlierId = randomUUID();
      await db.insert(issueComments).values({ id: earlierId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
        authorUserId: "board-user", body: "First request.", createdAt: new Date(Date.now() - 120_000) });
      const [live] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
        invocationSource: "on_demand", startedAt: new Date(Date.now() - 90_000), createdAt: new Date(Date.now() - 90_000),
        contextSnapshot: { issueId: f.taskId, taskId: f.taskId, wakeCommentIds: [earlierId] } }).returning();
      await db.update(issues).set({ executionRunId: live!.id }).where(eq(issues.id, f.taskId));
      const commentId = await personMessage(f, f.taskId);
      const holdId = await pause(f);
      const [member] = await db.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.issueId, f.taskId));
      expect(member!.activeRunId).toBe(live!.id);
      if (runEnd === "stopped by the pause") {
        // The route's Stop of the run the pause snapshot named.
        await heartbeat.cancelRun(live!.id, "Cancelled by a user's subtree pause",
          { resultJson: { cancelledByActorType: "user", cancelledByUserId: "board-user" } });
      } else {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, live!.id));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
      }
      // The pause's member row is the one carry: the stopped run keeps only its own turn's returns.
      const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, live!.id));
      expect(ended!.resultJson?.treeHoldReturned).toBeUndefined();
      const [carrying] = await db.select().from(issueTreeHoldMembers).where(and(eq(issueTreeHoldMembers.holdId, holdId),
        eq(issueTreeHoldMembers.issueId, f.taskId)));
      expect(carrying!.returnedCommentIds).toEqual({ commentIds: [commentId] });
      await release(f, holdId);
      if (runEnd === "stopped by the pause") {
        // A stopped legacy run waits for its reconciliation; the executor's settlement then resumes the task
        // (heartbeat.ts, settleCancelledLegacyPreparation then resumePauseInterruptedWork).
        expect((await carried(f.companyId, commentId)).runs.filter(run => run.id !== live!.id)).toEqual([]);
        await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
          .where(eq(issueRecoveryActions.sourceIssueId, f.taskId));
        expect(await getExecutionBlocker(db, f.companyId, f.taskId)).toBeNull();
        await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.taskId],
          actor: { actorType: "system", actorId: "system" }, wakeup });
      }
      for (let pass = 0; pass < 3; pass += 1) await workerPass(f.companyId);
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
      const { runs, waiting } = await carried(f.companyId, commentId);
      expect(runs.filter(run => run.id !== live!.id), JSON.stringify(runs.map(run => [run.status, run.id === live!.id]))).toHaveLength(1);
      expect(waiting).toEqual([]);
      await expectOneSystemRun(f.companyId, commentId);
    }, 60_000);
  }
});
