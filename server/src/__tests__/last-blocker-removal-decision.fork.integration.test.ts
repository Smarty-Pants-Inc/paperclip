import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, completionContracts, heartbeatRuns,
  documents, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issueRequirementLinks, issues, nativeRunFinalizations,
  nativeRunResults, recordDatabases, recordRequirements, records, requirements, workAssessments, type Db,
} from "@paperclipai/db";
import { runningProcesses } from "../adapters/index.js";
import { errorHandler } from "../middleware/index.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { decisionService } from "../services/decisions.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { confirmOnIssue } from "../services/headless-events-schedules-interactions.js";
import { issueApprovalService } from "../services/issue-approvals.js";
import { mutateTaskDependencies } from "../services/headless-task-dependencies.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey, ISSUE_BLOCKERS_RESOLVED_WAKE_REASON } from "../services/issue-dependency-wakeups.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { recoveryService } from "../services/recovery/service.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { commitNativeStatusDecision, enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { arbitrateNativeStatus } from "../services/native-runtime/status-arbiter.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeLastBlockerRemoval } from "./last-blocker-removal-fixture.js";

describeLastBlockerRemoval(({ h, userId, reason, childReport, fixture, nativeDecision, waitForRowWaiter, queuedRemoval }) => {
  async function boardHold({ companyId, issueId, reviewerId, heartbeat }: Awaited<ReturnType<typeof fixture>>) {
    const originIssueId = await h.insertIssue({ companyId, title: "Propose decision", status: "in_progress",
      identifier: "DEP-3", assigneeAgentId: reviewerId });
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: reviewerId, status: "running",
      responsibleUserId: userId, contextSnapshot: { issueId: originIssueId } }).returning();
    const service = decisionService(h.db, { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeat.wakeup) });
    const memberships = [{ companyId, membershipRole: "owner", status: "active" }];
    const proposal = await service.create({ companyId, agentId: reviewerId, runId: run!.id,
      actor: { type: "agent", source: "agent_jwt", companyId, agentId: reviewerId, runId: run!.id,
        onBehalfOfUserId: userId, onBehalfOfMemberships: memberships },
      title: "Keep the release on hold?", body: "Wait for the review.", options: [{ id: "hold", label: "Hold",
        effects: [{ type: "update_issue_status", targetIssueId: issueId, status: "blocked", staleness: "lenient" }] }] });
    return () => service.decide({ id: proposal.id, optionId: "hold", decidedByUserId: userId,
      userActor: { type: "board", source: "session", userId, companyIds: [companyId], memberships } });
  }

  it("commits the original REST block and its authority together before a competing board decision", async () => {
    const task = await fixture("manual");
    const { issueId, blockerId, patch, wakes } = task;
    const decide = await boardHold(task);
    // Pause only the original REST activity INSERT. The board decision can
    // overtake it only if the route already committed its status write.
    await h.db.execute(sql`create function hold_block_activity() returns trigger language plpgsql as $$begin
      perform pg_advisory_xact_lock(27465702); return new; end$$`);
    await h.db.execute(sql`create trigger hold_block_activity before insert on activity_log for each row
      when (new.action = 'issue.updated' and new.details->>'status' = 'blocked' and new.details ? 'blockedByIssueIds')
      execute function hold_block_activity()`);
    let edit: Promise<unknown> | undefined;
    let decided = false;
    try {
      await h.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(27465702)`);
        edit = patch({ status: "blocked", blockedByIssueIds: [blockerId] });
        const deadline = Date.now() + 5000;
        do {
          const [waiting] = await tx.execute(sql`select 1 from pg_locks where locktype = 'advisory'
            and objid = 27465702 and not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`);
          if (!waiting) continue;
          const [visible] = await tx.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
          expect.soft(visible?.status).toBe("todo");
          if (visible?.status === "blocked") {
            expect((await decide()).executions).toMatchObject([{ status: "executed" }]);
            decided = true;
          }
          return;
        } while (Date.now() < deadline);
        throw new Error("REST block never reached its activity insert");
      });
    } finally {
      await edit;
      await h.db.execute(sql`drop trigger hold_block_activity on activity_log`);
      await h.db.execute(sql`drop function hold_block_activity()`);
    }
    if (!decided) expect((await decide()).executions).toMatchObject([{ status: "executed" }]);
    expect.soft((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    expect(await wakes()).toEqual([]);
  });

  it.each(["rest", "native"] as const)("keeps a later board decision to block again after a %s dependency block", async origin => {
    const task = await fixture(origin);
    const { issueId, patch, wakes } = task;
    const decide = await boardHold(task);
    const blockedSince = async () => (await h.db.select({ at: issues.blockedTransitionAt }).from(issues)
      .where(eq(issues.id, issueId)))[0]!.at;
    const before = await blockedSince();
    const result = await decide();
    expect(result.executions).toMatchObject([{ status: "executed" }]);
    expect(await blockedSince()).toEqual(before);
    const markers = await h.db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "kept_task_blocked")));
    expect(markers).toMatchObject([{ actorType: "user", actorId: userId, details: { blockActivityId: expect.any(String) } }]);
    expect.soft((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    expect(await wakes()).toEqual([]);
  });

  it("invalidates the earlier dependency wait before a plain block's route activity is published", async () => {
    const { issueId, patch, wakes } = await fixture();
    await issueService(h.db).update(issueId, { status: "blocked", actorUserId: userId });
    await issueService(h.db).update(issueId, { status: "blocked", actorUserId: userId });
    expect(await h.db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "kept_task_blocked")))).toHaveLength(1);
    expect.soft((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    expect(await wakes()).toEqual([]);
  });

  it("keeps the original dependency decision through relation-only edits and releases on the last one", async () => {
    const { companyId, blockerId, patch, wakes } = await fixture();
    const other = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Another requirement", status: "todo" });
    await patch({ blockedByIssueIds: [blockerId, other] });
    await patch({ blockedByIssueIds: [other] });
    expect(await wakes()).toEqual([]);
    expect((await patch({ blockedByIssueIds: [] })).status).toBe("todo");
    expect(await wakes()).toHaveLength(1);
  });

  async function linkRequirement(companyId: string, issueId: string, cachedOutcome: "unmet" | "met") {
    const [database] = await h.db.insert(recordDatabases).values({ companyId, path: "releases", name: "Releases",
      singularName: "Release", accessMode: "company_open", createdByUserId: userId }).returning();
    const [doc] = await h.db.insert(documents).values({ companyId, title: "Delivery", format: "markdown", latestBody: "" }).returning();
    const [record] = await h.db.insert(records).values({ companyId, databaseId: database!.id, documentId: doc!.id,
      title: "Delivery", position: 0, values: {} }).returning();
    const [requirement] = await h.db.insert(requirements).values({ companyId, key: "approved", title: "Approved",
      kind: "state", ownerDatabaseId: database!.id, predicate: { kind: "record", recordId: "self", cel: 'title == "Approved"' } }).returning();
    const [binding] = await h.db.insert(recordRequirements).values({ companyId, recordId: record!.id,
      requirementId: requirement!.id, cachedOutcome }).returning();
    await h.db.insert(issueRequirementLinks).values({ companyId, issueId, recordRequirementId: binding!.id, role: "blocked_by" });
  }

  it.each(["unmet", "met"] as const)("keeps record requirements in the release decision: %s", async cachedOutcome => {
    const { companyId, issueId, patch, wakes } = await fixture();
    await linkRequirement(companyId, issueId, cachedOutcome);
    const edited = await patch({ blockedByIssueIds: [] });
    const ready = (await issueService(h.db).listDependencyReadiness(companyId, [issueId])).get(issueId);
    expect(ready?.isDependencyReady).toBe(cachedOutcome === "met");
    expect.soft(edited.status).toBe(cachedOutcome === "met" ? "todo" : "blocked");
    expect(await wakes()).toHaveLength(cachedOutcome === "met" ? 1 : 0);
  });

  it.each(["prerequisite", "prerequisite removed again", "manual unblock", "approval", "confirmation", "confirmation with wake", "requirement"])(
    "withholds provider work when a new %s arrives after checkout", async kind => {
    const { companyId, issueId, agentId, blockerId, patch, boardApp } = await fixture();
    await patch({ blockedByIssueIds: [] });
    let checkedOut: string | undefined;
    let cardId: string | undefined;
    const heartbeat = heartbeatService(h.db, { beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
      if (stage !== "dispatch" || checkedOut) return;
      const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
      expect(task).toMatchObject({ status: "in_progress", checkoutRunId: runId, executionRunId: runId });
      if (kind === "requirement") await linkRequirement(companyId, issueId, "unmet");
      else if (kind.startsWith("confirmation")) {
        const card = await issueThreadInteractionService(h.db).create({ id: issueId, companyId }, {
          kind: "request_confirmation", continuationPolicy: kind === "confirmation" ? "none" : "wake_assignee_on_accept",
          payload: { version: 1, prompt: "Release?" },
        }, { agentId });
        cardId = card.id;
      } else if (kind === "approval") {
        const [approval] = await h.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
          requestedByAgentId: agentId, payload: { title: "Release?" } }).returning();
        cardId = approval!.id;
        await issueApprovalService(h.db).link(issueId, cardId, { userId });
      } else await patch({ blockedByIssueIds: [blockerId] });
      checkedOut = runId;
    } });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(checkedOut).toBeDefined();
    const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, checkedOut!));
    expect.soft(run?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
    expect(run?.status).toBe("cancelled");
    expect.soft(run?.resultJson?.cancellation).toMatchObject({ expected: true, initiator: { type: "system" } });
    const [waiting] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(waiting).toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: null });
    const presentation = await taskInterruptionPresentation(h.db, waiting!);
    expect.soft(presentation?.state).not.toBe("failed");
    expect.soft(presentation?.canRetry).not.toBe(true);
    const sweep = await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    expect.soft(sweep.escalated).toBe(0);
    expect.soft(await h.db.select({ status: issueRecoveryActions.status }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
    expect.soft(await h.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, issueId))).toEqual([]);
    expect(await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "kept_task_blocked")))).toEqual([]);
    if (kind === "requirement") return;
    if (kind === "prerequisite") {
      await issueService(h.db).update(blockerId, { status: "done" });
      await heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: blockerId });
    } else if (kind === "prerequisite removed again") {
      await patch({ blockedByIssueIds: [] });
    } else if (kind === "manual unblock") {
      await patch({ status: "todo", blockedByIssueIds: [] });
    } else {
      const path = kind === "approval" ? `/api/approvals/${cardId}/approve` : `/api/issues/${issueId}/interactions/${cardId}/accept`;
      const response = await request(boardApp()).post(path).send({});
      expect(response.status, response.body.error).toBe(200);
    }
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    const starts = runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    const expected = kind === "approval" ? "approval_approved" : kind === "confirmation with wake" ? "issue_commented"
      : kind === "manual unblock" ? "issue_status_changed" : reason;
    expect(starts.map(r => r.contextSnapshot?.wakeReason)).toEqual(kind === "confirmation" ? [] : [expected]);
    if (kind === "confirmation with wake") expect(starts[0]?.contextSnapshot?.interactionId).toBe(cardId);
    if (kind === "approval") expect(starts[0]?.contextSnapshot?.approvalId).toBe(cardId);
  });

  it.each(["backlog", "replacement human block"])("does not restart work after a later %s", async change => {
    const { companyId, issueId, patch, heartbeat, wakes } = await fixture();
    await patch({ blockedByIssueIds: [] });
    expect(await wakes()).toMatchObject([{ status: "queued" }]);
    const parked = change === "backlog" ? { status: "backlog" } : {
      status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for signature" },
    };
    await patch(parked);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect.soft((await wakes()).map(wake => wake.status)).toEqual(["skipped"]);
    expect.soft(await h.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))).toEqual([]);
    expect(await issueService(h.db).getById(issueId)).toMatchObject(parked);
  });

  it("dispatches only the current removal when the same task blocks on the same edge in a new cycle", async () => {
    const { companyId, blockerId, patch, heartbeat, wakes } = await fixture();
    await patch({ blockedByIssueIds: [] });
    const [first] = await wakes();
    await patch({ status: "backlog" });
    await patch({ status: "blocked", blockedByIssueIds: [blockerId] });
    await patch({ blockedByIssueIds: [] });
    const [second] = (await wakes()).filter(row => row.id !== first!.id);
    expect(second!.idempotencyKey).not.toBe(first!.idempotencyKey);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const rows = await wakes();
    expect(rows.find(row => row.id === first!.id)?.status).toBe("skipped");
    expect(rows.find(row => row.id === second!.id)?.runId).toBeTruthy();
  });

  it("preserves a replacement human unblock request in the removal itself", async () => {
    const { companyId, issueId, patch, heartbeat, wakes } = await fixture();
    const unblockDescriptor = { owner: "board", action: "Wait for signature" };
    await patch({ blockedByIssueIds: [], unblockDescriptor });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(await wakes()).toEqual([]);
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
  });

  it("does not wake after removing just one of two open blockers", async () => {
    const { companyId, issueId, patch, wakes, completeBlocker } = await fixture();
    const other = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Remaining work", status: "todo" });
    await h.db.insert(issueRelations).values({ companyId, issueId: other, relatedIssueId: issueId, type: "blocks" });
    await patch({ blockedByIssueIds: [other] });
    await completeBlocker();
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy.map(row => row.id)).toEqual([other]);
    expect(await wakes()).toEqual([]);
  });

  it.each(["bare", "unknown", "native", "rest"] as const)("does not infer dependency ownership after a bare or unrecorded block (%s)", async origin => {
    const { issueId, patch, wakes } = await fixture(origin === "bare" ? "manual" : origin);
    if (origin !== "unknown") await patch({ status: "blocked" });
    await patch({ blockedByIssueIds: [] });
    expect(await wakes()).toEqual([]);
    expect((await issueService(h.db).getById(issueId))?.status).toBe("blocked");
  });

  it("does not wake across a malformed cross-company edge or change the foreign task", async () => {
    const { companyId, issueId, blockerId, wakes } = await fixture();
    const other = await h.seedCompany("OTHER");
    const foreignId = await h.insertIssue({ companyId: other.companyId, identifier: "OTHER-1", title: "Foreign task",
      status: "blocked", assigneeAgentId: other.workerId });
    const foreign = () => h.db.select().from(issues).where(eq(issues.id, foreignId));
    const before = await foreign();
    // The relation table has single-column task references; a bad legacy row is representable.
    await h.db.update(issueRelations).set({ issueId: foreignId }).where(and(
      eq(issueRelations.companyId, companyId), eq(issueRelations.issueId, blockerId), eq(issueRelations.relatedIssueId, issueId),
    ));
    await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId });
    expect(await foreign()).toEqual(before);
    expect(await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, other.companyId))).toEqual([]);
    expect(await wakes()).toEqual([]);
  });

  it.each(["board", "agent"])("keeps an independent %s block when its last dependency is removed", async actor => {
    const { companyId, issueId, agentId, patch, heartbeat, wakes } = await fixture("manual");
    const unblockDescriptor = { owner: actor === "board" ? "board" as const : { agentId }, action: "Wait for a signed release" };
    if (actor === "board") await patch({ status: "blocked", unblockDescriptor });
    else await issueService(h.db).update(issueId, { status: "blocked", unblockDescriptor, actorAgentId: agentId });
    expect(await wakes()).toEqual([]);
    await patch({ blockedByIssueIds: [] });
    expect.soft(await wakes()).toEqual([]);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
  });

  it("does not add a dependency wake to an explicit manual unblock", async () => {
    const { companyId, patch, heartbeat, wakes } = await fixture();
    const queued = Promise.withResolvers<void>();
    const unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "heartbeat.run.queued") queued.resolve();
    });
    try {
      expect((await patch({ status: "todo", blockedByIssueIds: [] })).status).toBe("todo");
      await queued.promise;
      await heartbeat.drainActiveRunExecutions();
      expect(await wakes()).toEqual([]);
      const rows = await h.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_status_changed"),
      ));
      expect(rows).toHaveLength(1);
    } finally {
      unsubscribe();
    }
  });

  it("does not duplicate the completion wake when the relation is removed afterward", async () => {
    const { issueId, heartbeat, completeBlocker, wakes } = await fixture();
    expect((await completeBlocker()).healed).toBe(1);
    await heartbeat.drainActiveRunExecutions();
    const delivered = await wakes();
    expect(delivered).toHaveLength(1);
    await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId });
    expect((await wakes()).map(row => row.id)).toEqual([delivered[0]!.id]);
  });

  it("keeps the native completion's in-flight edge wake when removal follows its commit", async () => {
    const { companyId, issueId, blockerId, agentId, patch, wakes } = await fixture();
    const wakeId = await h.db.transaction(async tx => {
      await issueService(h.db).update(blockerId, { status: "done" }, tx);
      return enqueueWake({ tx: tx as unknown as Db, companyId, issueId, agentId, reason,
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blockerId }),
        payload: { resolvedBlockerIssueId: blockerId, blockerIssueIds: [blockerId] } });
    });
    await patch({ blockedByIssueIds: [] });
    expect((await wakes()).map(row => row.id)).toEqual([wakeId]);
  });

  it("rolls back the wake with the removed relation", async () => {
    const { issueId, blockerId, wakes } = await fixture();
    await expect(h.db.transaction(async tx => {
      await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId }, tx);
      throw new Error("abort edit");
    })).rejects.toThrow("abort edit");
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy.map(row => row.id)).toEqual([blockerId]);
    expect(await wakes()).toEqual([]);
  });

  it.each([false, true])("delivers once when removal wins admission; racing empty PATCH: %s", async replay => {
    const { companyId, issueId, blockerId, heartbeat, patch, wakes } = await fixture();
    await issueService(h.db).update(blockerId, { status: "done" });
    const recovery = recoveryService(h.db, {
      enqueueWakeup: async (agentId, options) => {
        // Completion read the edge. The edit commits before the heartbeat takes the task lock.
        await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId });
        return heartbeat.wakeup(agentId, options);
      },
    });
    await recovery.reconcileResolvedDependencyWakeBackstop({ companyId, blockerIssueId: blockerId });
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    await heartbeat.drainActiveRunExecutions();
    expect((await wakes()).map(w => w.status)).toEqual(["queued"]);
    if (replay) {
      // A todo replay is a no-op. Commit the real empty PATCH only once
      // admission is waiting on its row lock.
      let dispatch: Promise<unknown> | undefined;
      await h.db.transaction(async tx => {
        const before = await issueService(h.db).getById(issueId);
        const after = await patch({ blockedByIssueIds: [] }, tx as unknown as Db);
        expect.soft(after.statusVersion).toBe(before!.statusVersion);
        dispatch = heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
        const deadline = Date.now() + 5000;
        do {
          const [blocked] = await tx.execute(sql`select 1 from pg_stat_activity
            where datname = current_database() and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`);
          if (blocked) return;
        } while (Date.now() < deadline);
        throw new Error("dispatch did not reach the locked issue");
      });
      await dispatch;
    } else {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    }
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(runs.filter(run => run.contextSnapshot?.wakeReason === reason).map(run => run.status)).toEqual(["succeeded"]);
  });

  it.each([false, true])("a recent failed run does not hide a real change; partial removal: %s", async (partial) => {
    const { companyId, agentId, issueId, blockerId, patch, wakes } = await fixture();
    if (partial) {
      const extra = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Extra prerequisite", status: "todo" });
      await h.db.insert(issueRelations).values({ companyId, issueId: extra, relatedIssueId: issueId, type: "blocks" });
    }
    const finishedAt = new Date();
    await h.db.update(issueRelations).set({ createdAt: new Date(finishedAt.getTime() - 120_000) })
      .where(eq(issueRelations.relatedIssueId, issueId));
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", finishedAt,
      contextSnapshot: { issueId, wakeReason: reason } });
    await patch({ blockedByIssueIds: partial ? [blockerId] : [] });
    expect((await wakes()).map(wake => wake.status)).toEqual(partial ? [] : ["queued"]);
  });

  it("still backs off on failures with an unchanged, already completed blocker", async () => {
    const { companyId, agentId, issueId, blockerId, heartbeat, wakes } = await fixture();
    const earlier = new Date(Date.now() - 120_000);
    await h.db.update(issues).set({ status: "done", completedAt: earlier }).where(eq(issues.id, blockerId));
    await h.db.update(issueRelations).set({ createdAt: earlier }).where(eq(issueRelations.relatedIssueId, issueId));
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", finishedAt: new Date(),
      contextSnapshot: { issueId, wakeReason: reason } });
    const result = await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    expect(result.failedWakeBackoffSkipped).toBe(1);
    expect(await wakes()).toEqual([]);
  });

  it.each([false, true])("counts overlapping headless add/remove only for a pre-existing edge: %s", async existed => {
    const { companyId, issueId, blockerId, patch, wakes } = await fixture();
    const actor = { companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
      scopes: null, isInstanceAdmin: false, responsibleUserId: userId } as const;
    const card = await confirmOnIssue(h.db, issueId, actor, { prompt: "Release?", humanOnly: true, continuationPolicy: "wake_assignee" });
    if (!existed) expect((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    await issueThreadInteractionService(h.db).dismissInteraction({ id: issueId, companyId }, card.id, { userId });
    const edited = await mutateTaskDependencies(h.db, issueId, actor, { add: [blockerId], remove: [blockerId] });
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    expect.soft(edited.status).toBe(existed ? "todo" : "blocked");
    expect(await wakes()).toHaveLength(existed ? 1 : 0);
  });

  it("queues on the headless dependency writer only when it really removes the final edge", async () => {
    const { companyId, issueId, blockerId, wakes } = await fixture();
    const remove = () => mutateTaskDependencies(h.db, issueId, {
      companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
      scopes: null, isInstanceAdmin: false, responsibleUserId: userId,
    }, { remove: [blockerId] });
    expect.soft((await remove()).status).toBe("todo");
    expect.soft((await remove()).status).toBe("todo");
    expect(await wakes()).toMatchObject([{ status: "queued", payload: { issueId } }]);
  });

  it.each(["rest", "native", "manual", "omitted"] as const)("treats a null descriptor as a clear, not a new action: %s", async origin => {
    const { issueId, companyId, patch, heartbeat, wakes } = await fixture(origin === "omitted" ? "rest" : origin);
    if (origin === "manual") await patch({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for sign-off." } });
    const edited = await patch({ blockedByIssueIds: [], ...(origin === "omitted" ? {} : { unblockDescriptor: null }) });
    expect.soft(edited.status).toBe(origin === "manual" ? "blocked" : "todo");
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    if (origin === "manual") expect(await wakes()).toHaveLength(0);
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    // The process stub prints output without a disposition, so the normal
    // disposition repair is separate from the dependency delivery.
    const started = runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    expect(started.map(r => r.contextSnapshot?.wakeReason)).toEqual(origin === "manual" ? [] : [reason]);
  });

  it("queues once on a board PATCH, not on a repeated empty edit or later completion", async () => {
    const { patch, wakes, blockerCards, issueId, completeBlocker } = await fixture();
    const first = await patch({ blockedByIssueIds: [] });
    expect.soft(first.status).toBe("todo");
    expect.soft(await patch({ blockedByIssueIds: [] })).toMatchObject({ status: "todo", statusVersion: first.statusVersion });
    await completeBlocker();
    expect.soft(await wakes()).toMatchObject([{ status: "queued", payload: { issueId } }]);
    expect((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
  });
});
