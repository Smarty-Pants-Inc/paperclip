import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME } from "@paperclipai/shared";
import { agents, agentWakeupRequests, companies, companyMemberships, environmentLeases, heartbeatRuns, issueRecoveryActions, issueRelations, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { recordRequiredWorkspaceRestoreFailure } from "../services/legacy-execution-recovery.js";
import { SAVED_WORK_RECOVERY_START_BOUND_MS } from "../services/recovery/assigned-work-invariant.js";
import { NATIVE_TERMINAL_HOLD_CAUSE } from "../services/native-runtime/native-terminal-hold.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { failSystemRecovery, readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../services/system-recovery-state.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a blocked task's own coverage", () => {
  const h = createAttentionServiceHarness();

  async function seedCompany() {
    const company = await h.seedCompany();
    // The shared harness seeds an unrelated agent error. Start with an empty Inbox.
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, company.errorAgentId));
    return company;
  }

  async function activeRun(companyId: string, agentId: string, issueId: string) {
    const [run] = await h.db.insert(heartbeatRuns).values({
      companyId, agentId, issueId, scopeKind: "issue", status: "running", contextSnapshot: { issueId },
    }).returning();
    await h.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId));
  }

  async function coverage(companyId: string, issueId: string) {
    const service = issueService(h.db);
    const roots = await service.listBlockerAttentionRoots(companyId, { status: "blocked" });
    return (await service.listBlockerAttention(companyId, roots)).get(issueId);
  }

  async function cards(companyId: string) {
    return (await attentionService(h.db).list(companyId, { userId: "board-user", view: "all" })).items;
  }

  async function scheduleReviewMonitor(companyId: string, issueId: string, nextCheckAt: Date,
    overrides: Record<string, unknown> = {}) {
    await h.db.update(issues).set({
      executionPolicy: { monitor: { nextCheckAt: nextCheckAt.toISOString(), notes: "Wait for the review monitor",
        scheduledBy: "assignee", ...overrides } },
      monitorNextCheckAt: nextCheckAt,
      monitorScheduledBy: "assignee",
    }).where(eq(issues.id, issueId));
  }

  async function blockTwoDependents(companyId: string, blockerId: string, prefix: string) {
    const first = await h.insertIssue({ companyId, identifier: `${prefix}-1`, title: "First dependent", status: "blocked" });
    const second = await h.insertIssue({ companyId, identifier: `${prefix}-2`, title: "Second dependent", status: "blocked" });
    await h.db.insert(issueRelations).values([
      { companyId, issueId: blockerId, relatedIssueId: first, type: "blocks" },
      { companyId, issueId: blockerId, relatedIssueId: second, type: "blocks" },
    ]);
    return [first, second] as const;
  }

  it.each(["queued wake", "live run", "neither"])("checks the blocked parent's own work with an assigned backlog child: %s", async (work) => {
    const { companyId, workerId, reviewerId } = await seedCompany();
    const parentId = await h.insertIssue({ companyId, identifier: "PBW-1", title: "Parent", status: "blocked", assigneeAgentId: workerId });
    const childId = await h.insertIssue({ companyId, identifier: "PBW-2", title: "Later", status: "backlog", parentId, assigneeAgentId: reviewerId });
    if (work === "queued wake") {
      await h.db.insert(agentWakeupRequests).values({
        companyId, agentId: workerId, source: "automation", reason: "issue_commented", status: "queued", payload: { issueId: parentId },
      });
    } else if (work === "live run") {
      await activeRun(companyId, workerId, parentId);
    }

    expect.soft(await coverage(companyId, parentId)).toMatchObject({
      state: work === "neither" ? "needs_attention" : "covered",
      blockingTreeLive: work !== "neither",
      unresolvedBlockerCount: 1,
      attentionBlockerCount: 1,
      coveredBlockerCount: 0,
      directBlockerIssueId: childId,
      terminalBlockerIssueId: childId,
    });
    const blockers = (await cards(companyId)).filter(item => item.sourceKind === "blocker_attention");
    expect(blockers.map(item => item.subject.id)).toEqual(work === "neither" ? [childId] : []);

    // Once the child is active, the graph still explains the wait, even with the parent's own work.
    await activeRun(companyId, reviewerId, childId);
    expect(await coverage(companyId, parentId)).toMatchObject({
      state: "covered", reason: "active_child", coveredBlockerCount: 1, attentionBlockerCount: 0,
    });
  });

  async function blockOnDependency(companyId: string, issueId: string, ownerId: string) {
    const dependencyId = await h.insertIssue({ companyId, identifier: "DEP-2", title: "Dependency",
      status: "backlog", assigneeAgentId: ownerId });
    await h.db.insert(issueRelations).values({ companyId, issueId: dependencyId, relatedIssueId: issueId, type: "blocks" });
    await h.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: { agentId: ownerId }, action: "Finish the dependency" } }).where(eq(issues.id, issueId));
    return dependencyId;
  }

  async function expectDependencyCard(companyId: string, issueId: string, dependencyId: string) {
    expect.soft(await coverage(companyId, issueId)).toMatchObject({
      state: "needs_attention", blockingTreeLive: false, terminalBlockerIssueId: dependencyId,
    });
    const blockers = (await cards(companyId)).filter(item => item.sourceKind === "blocker_attention");
    expect.soft(blockers.map(item => item.subject.id)).toEqual([dependencyId]);
  }

  it("keeps the dependency card while Retry is saved but cannot dispatch past the dependency", async () => {
    const { companyId, workerId, reviewerId } = await seedCompany();
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board-user",
      status: "active", membershipRole: "admin" });
    const issueId = await h.insertIssue({ companyId, identifier: "DEP-1", title: "Retry", status: "in_progress", assigneeAgentId: workerId });
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId, scopeKind: "issue",
      status: "failed", errorCode: "adapter_failed", contextSnapshot: { issueId }, finishedAt: new Date() }).returning();
    const dependencyId = await blockOnDependency(companyId, issueId, reviewerId);
    await expectDependencyCard(companyId, issueId, dependencyId);

    const receipt = await requestTaskRetry({ db: h.db, companyId, issueId, actorId: "board-user", actorSource: "session",
      observedRunId: run!.id, idempotencyKey: randomUUID() });
    expect(receipt.accepted).toBe(true);
    await expectDependencyCard(companyId, issueId, dependencyId);
    await heartbeatService(h.db).resumeTaskRetry(companyId, receipt.requestId!);
    await expectDependencyCard(companyId, issueId, dependencyId);
    const wakes = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wakes.find(wake => wake.id === receipt.requestId)).toMatchObject({ status: "deferred_issue_execution",
      runId: null, payload: { issueId, taskRetry: { sourceRunId: run!.id } } });
    expect(wakes.find(wake => wake.reason === "issue_dependencies_blocked")).toMatchObject({
      status: "skipped", runId: null, payload: { issueId, unresolvedBlockerIssueIds: [dependencyId] },
    });
  });

  it("restores the dependency card when a successful run outlives a provider-limit hold", async () => {
    const { companyId, workerId, reviewerId } = await seedCompany();
    const issueId = await h.insertIssue({ companyId, identifier: "DEP-1", title: "Limited", status: "blocked", assigneeAgentId: workerId });
    const base = { companyId, agentId: workerId, issueId, scopeKind: "issue" as const, contextSnapshot: { issueId } };
    const [run] = await h.db.insert(heartbeatRuns).values({ ...base, status: "failed", errorCode: "native_provider_usage_limit",
      createdAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 50_000) }).returning();
    await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, ownerType: "board",
      kind: "active_run_watchdog", cause: "native_provider_usage_limit", fingerprint: "limit",
      nextAction: "Retry when capacity returns.", evidence: { runId: run!.id } });
    const otherId = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Other task", status: "done" });
    await h.db.insert(heartbeatRuns).values({ ...base, issueId: otherId, contextSnapshot: { issueId: otherId }, status: "succeeded" });
    expect((await coverage(companyId, issueId))?.state).toBe("covered");
    expect(await cards(companyId)).toMatchObject([{ sourceKind: "recovery_action" }]);

    // The recovery pass missed the run's live interval. The old hold is still open in storage.
    await h.db.insert(heartbeatRuns).values({ ...base, status: "succeeded", finishedAt: new Date() });
    const dependencyId = await blockOnDependency(companyId, issueId, reviewerId);
    expect((await cards(companyId)).some(item => item.sourceKind === "recovery_action")).toBe(false);
    await expectDependencyCard(companyId, issueId, dependencyId);
  });

  it("does not count a deferred wake without a live run as the bare root's own work", async () => {
    const { companyId, workerId } = await seedCompany();
    const issueId = await h.insertIssue({ companyId, identifier: "PBW-1", title: "Saved input", status: "blocked", assigneeAgentId: workerId });
    const [wake] = await h.db.insert(agentWakeupRequests).values({ companyId, agentId: workerId, source: "automation",
      status: "deferred_issue_execution", reason: "issue_commented", payload: { issueId } }).returning();
    expect.soft((await coverage(companyId, issueId))?.state).toBe("needs_attention");
    expect.soft((await cards(companyId)).map(item => item.sourceKind)).toEqual(["blocker_attention"]);
    await h.db.update(agentWakeupRequests).set({ status: "queued" }).where(eq(agentWakeupRequests.id, wake.id));
    expect((await coverage(companyId, issueId))?.state).toBe("covered");
    expect(await cards(companyId)).toEqual([]);
  });

  async function fileRecovery(phase: string) {
      const { companyId, workerId, reviewerId } = await seedCompany();
      const userId = "decision-owner";
      await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
        status: "active", membershipRole: "admin" });
      await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
      const issueId = await h.insertIssue({ companyId, identifier: "ATN-1", title: "Recover changes", status: "blocked", assigneeAgentId: workerId });
      const [run] = await h.db.insert(heartbeatRuns).values({ companyId, issueId, agentId: workerId, scopeKind: "issue",
        runtimeMode: "native", nativeIssueId: issueId, nativePhase: "terminal_failure", status: "failed",
        errorCode: "native_session_interrupted", contextSnapshot: { issueId }, finishedAt: new Date() }).returning();
      const runId = run!.id;
      if (phase === "active terminal") {
        await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
          ownerType: "system", cause: NATIVE_TERMINAL_HOLD_CAUSE, fingerprint: `native-terminal:${runId}`,
          nextAction: "Continue the interrupted task.", evidence: { runId } });
      } else if (phase !== "none") {
        const [lease] = await h.db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
          provider: "daytona", providerLeaseId: randomUUID(), status: "active", leasePolicy: "ephemeral",
          metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } }).returning();
        await recordRequiredWorkspaceRestoreFailure(h.db, run!, { workspaceRestoreFailure: "restore_failed" }, lease,
          { ownedBySystem: phase !== "not adopted" });
        const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
        expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: phase === "not adopted" ? "board" : "system",
          evidence: { automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId } } });
        if (phase !== "not adopted") {
          const source = { companyId, issueId, runId, actionId: hold!.id };
          const state = readSystemRecovery(hold!.evidence)!;
          expect(state).toMatchObject({ state: "scheduled", sourceRunId: runId });
          if (phase === "different run") {
            await h.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
              systemRecovery: { ...state, sourceRunId: randomUUID() } } }).where(eq(issueRecoveryActions.id, hold!.id));
          } else if (phase !== "scheduled") {
            const running = reserveSystemRecoveryAttempt(state)!;
            expect(await updateSystemRecovery(h.db, source, state, running)).toBe(true);
            if (phase !== "running") {
              const next = phase === "complete" ? { ...running, revision: running.revision + 1, state: "complete" as const }
                : failSystemRecovery(running, phase === "exhausted" ? new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy")
                  : new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence"));
              expect(await updateSystemRecovery(h.db, source, running, next)).toBe(true);
            }
          }
        }
      }
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))), attentionRoutes(h.db));
      app.use(errorHandler);
      const api = `/api/companies/${companyId}`;
      return { companyId, reviewerId, userId, issueId, runId, app, api };
  }

  it.each(["scheduled", "running", "none", "active terminal", "exhausted", "complete", "awaiting evidence", "not adopted", "different run"])(
    "reads a blocked task while its saved files are being recovered: %s", async (phase) => {
      const { issueId, app, api } = await fileRecovery(phase);
      const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      // 'awaiting evidence' is the system still proving the stopped run before
      // its deadline and start bound. A person cannot supply stop proof; the
      // board handoff exists only once the save is exhausted.
      const covered = ["scheduled", "running", "awaiting evidence", "active terminal"].includes(phase);
      const state = covered ? "covered" : "needs_attention";
      expect.soft(detail.blockerAttention).toMatchObject({ state, terminalBlockerIssueId: covered ? null : issueId });
      expect.soft(summary.blockerAttention.state).toBe(state);
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect.soft(mine.items).toMatchObject(covered ? [] : [{ sourceKind: "blocker_attention", subject: { id: issueId },
        audience: { reason: "escalation_owner" } }]);
      expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
      expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(covered ? 0 : 1);
    });

  it.each(["scheduled", "running"].flatMap(phase => ["none", "person", "another agent", "same agent"].map(owner => ({ phase, owner }))))(
    "checks the current assignee during a $phase file save: $owner", async ({ phase, owner }) => {
      const { companyId, issueId, reviewerId, userId, app, api } = await fileRecovery(phase);
      const parentId = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Waiting on the files", status: "blocked" });
      await h.db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: parentId, type: "blocks" });
      if (owner === "none" || owner === "person") {
        const assignment = { assigneeAgentId: null, assigneeUserId: owner === "person" ? userId : null };
        const response = await request(app).patch(`/api/issues/${issueId}`).send(assignment).expect(200);
        expect(response.body).toMatchObject({ ...assignment, status: "blocked" });
      } else if (owner === "another agent") {
        // No live assignment wake: it would cover the task independently of the old save.
        await issueService(h.db).update(issueId, { assigneeAgentId: reviewerId });
      }
      const same = owner === "same agent";
      for (const id of [issueId, parentId]) {
        // A person is a waiting path for the parent even without a file save.
        const covered = same || (id === parentId && owner === "person");
        const state = covered ? "covered" : "needs_attention";
        const detail = (await request(app).get(`/api/issues/${id}`).expect(200)).body;
        const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: id }).expect(200)).body;
        expect.soft(detail.blockerAttention).toMatchObject({ state, terminalBlockerIssueId: same && id === issueId ? null : issueId });
        expect.soft(summary.blockerAttention.state).toBe(state);
      }
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect.soft(mine.items).toMatchObject(same ? [] : [{ sourceKind: "blocker_attention", subject: { id: issueId } }]);
      expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
      expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(same ? 0 : 1);
    });

  it.each(["no start", "recent attempt", "next attempt"])("bounds coverage for an old file save: %s", async progress => {
    const { companyId, issueId, runId, api, app } = await fileRecovery(progress === "recent attempt" ? "running" : "scheduled");
    const old = new Date(Date.now() - SAVED_WORK_RECOVERY_START_BOUND_MS - 60_000);
    await h.db.update(heartbeatRuns).set({ createdAt: old, finishedAt: old }).where(eq(heartbeatRuns.id, runId));
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const state = readSystemRecovery(hold!.evidence)!;
    if (progress === "recent attempt") {
      await h.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, systemRecoveryActiveAt: Date.now() } })
        .where(eq(issueRecoveryActions.id, hold!.id));
    } else if (progress === "next attempt") {
      const source = { companyId, issueId, runId, actionId: hold!.id };
      const running = reserveSystemRecoveryAttempt(state)!;
      expect(await updateSystemRecovery(h.db, source, state, running)).toBe(true);
      const queued = failSystemRecovery(running, new SystemRecoveryFailure("provider_unavailable", "retry_transient"));
      expect(await updateSystemRecovery(h.db, source, running, queued)).toBe(true);
    } else {
      expect(state).toMatchObject({ state: "scheduled", attempts: 0, nextAttemptAt: null, deadlineAt: null });
    }
    const overdue = progress === "no start";
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    expect.soft(detail.blockerAttention).toMatchObject({ state: overdue ? "needs_attention" : "covered", blockingTreeLive: !overdue });
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect.soft(mine.items).toMatchObject(overdue ? [{ sourceKind: "blocker_attention", subject: { id: issueId } }] : []);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(overdue ? 1 : 0);
  });

  it.each(["past deadline", "outside the start bound", "for another run"])(
    "keeps the card for an awaiting-evidence file save that is %s", async (control) => {
      const { issueId, runId, api, app } = await fileRecovery("awaiting evidence");
      const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      const state = readSystemRecovery(hold!.evidence)!;
      const next = { ...state };
      if (control === "past deadline") {
        next.deadlineAt = Date.now() - 1_000;
      } else if (control === "outside the start bound") {
        const old = Date.now() - SAVED_WORK_RECOVERY_START_BOUND_MS - 60_000;
        next.nextAttemptAt = old;
        await h.db.update(heartbeatRuns).set({ createdAt: new Date(old), finishedAt: new Date(old) })
          .where(eq(heartbeatRuns.id, runId));
      } else {
        next.sourceRunId = randomUUID();
      }
      await h.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, systemRecovery: next } })
        .where(eq(issueRecoveryActions.id, hold!.id));
      const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
      expect.soft(detail.blockerAttention).toMatchObject({ state: "needs_attention", blockingTreeLive: false,
        terminalBlockerIssueId: issueId });
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      expect.soft(summary.blockerAttention.state).toBe("needs_attention");
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect.soft(mine.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId },
        audience: { reason: "escalation_owner" } }]);
      expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
    });

  async function pendingFreshContinuation(issueId: string, marker: Record<string, unknown>) {
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board",
      evidence: { systemRecovery: { state: "exhausted" } } });
    await h.db.update(issueRecoveryActions).set({ ownerType: "system",
      evidence: { ...hold!.evidence, freshContinuationCheck: marker } }).where(eq(issueRecoveryActions.id, hold!.id));
  }

  it("keeps a blocked task covered while its exhausted save still has a pending fresh-continuation check", async () => {
    const { issueId, app, api } = await fileRecovery("exhausted");
    const now = Date.now();
    await pendingFreshContinuation(issueId, { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore",
      checks: 14, checkedAt: now, firstPendingAt: now - 60_000, nextCheckAt: now + 60_000 });
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    expect.soft(detail.blockerAttention).toMatchObject({ state: "covered", blockingTreeLive: true, terminalBlockerIssueId: null });
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(summary.blockerAttention.state).toBe("covered");
    expect.soft((await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(0);

    // Once the fallback gives up, the board is the owner and the card appears.
    await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck}', ${JSON.stringify({ kind: "person_owned", reason: "blocked_by_another_decision",
        checks: 15, checkedAt: now, nextCheckAt: now + 3_600_000 })}::jsonb)` })
      .where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const after = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    expect.soft(after.blockerAttention).toMatchObject({ state: "needs_attention", blockingTreeLive: false,
      terminalBlockerIssueId: issueId });
    expect.soft((await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body.items)
      .toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId }, audience: { reason: "escalation_owner" } }]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
  });

  it.each(["fallback gave up", "past check", "for another run"])(
    "keeps the card for an exhausted save whose fresh-continuation check is %s", async (control) => {
      const { issueId, app, api } = await fileRecovery("exhausted");
      const now = Date.now();
      const marker: Record<string, unknown> = control === "fallback gave up"
        ? { kind: "person_owned", reason: "blocked_by_another_decision", checks: 14, checkedAt: now, nextCheckAt: now + 3_600_000 }
        : { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore", checks: 14,
          checkedAt: now - 60_000, firstPendingAt: now - 120_000,
          nextCheckAt: control === "past check" ? now - 1_000 : now + 60_000,
          ...(control === "for another run" ? { sourceRunId: randomUUID() } : {}) };
      await pendingFreshContinuation(issueId, marker);
      const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
      expect.soft(detail.blockerAttention).toMatchObject({ state: "needs_attention", blockingTreeLive: false,
        terminalBlockerIssueId: issueId });
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      expect.soft(summary.blockerAttention.state).toBe("needs_attention");
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect.soft(mine.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId },
        audience: { reason: "escalation_owner" } }]);
      expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
    });

  it.each(["scheduled", "running"])("keeps a cancelled dependency visible during a %s save, including with a deferred Retry", async phase => {
    const { issueId, companyId, reviewerId, runId, userId, app, api } = await fileRecovery(phase);
    // A second blocked task reaches the same save through a dependency edge.
    const parentId = await h.insertIssue({ companyId, identifier: "ATN-3", title: "Waiting on recovery", status: "blocked" });
    await h.db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: parentId, type: "blocks" });
    expect((await coverage(companyId, issueId))?.state).toBe("covered");
    expect((await coverage(companyId, parentId))?.state).toBe("covered");
    const dependencyId = await blockOnDependency(companyId, issueId, reviewerId);
    await issueService(h.db).update(dependencyId, { status: "cancelled" });
    const checkDependency = async () => {
      for (const id of [issueId, parentId]) {
        const detail = (await request(app).get(`/api/issues/${id}`).expect(200)).body;
        expect.soft(detail.blockerAttention).toMatchObject({ state: "needs_attention", blockingTreeLive: false,
          attentionBlockerCount: 1, terminalBlockerIssueId: dependencyId });
      }
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      expect.soft(summary.blockerAttention).toMatchObject({ state: "needs_attention", attentionBlockerCount: 1 });
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect.soft(mine.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: dependencyId } }]);
      expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
      expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
    };
    await checkDependency();
    const receipt = await requestTaskRetry({ db: h.db, companyId, issueId, actorId: userId, actorSource: "session",
      observedRunId: runId, idempotencyKey: randomUUID() });
    expect(receipt.accepted).toBe(true);
    const [wake] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { issueId, taskRetry: { sourceRunId: runId } } });
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const state = readSystemRecovery(hold!.evidence)!;
    expect(state).toMatchObject({ state: phase, intentId: receipt.requestId });
    await checkDependency();
    const spent = failSystemRecovery(state, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    expect(await updateSystemRecovery(h.db, { companyId, issueId, runId, actionId: hold!.id }, state, spent)).toBe(true);
    await checkDependency();
  });

  it.each(["active", "escalated", "none"])("routes an assigned channel task with a stranded hold: %s", async (status) => {
    const { companyId, workerId } = await seedCompany();
    const userId = "decision-owner";
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "admin" });
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const issueId = await h.insertIssue({ companyId, identifier: "PBC-1", title: "Channel request",
      status: "blocked", originKind: "chat_channel", assigneeAgentId: workerId });
    if (status !== "none") {
      await h.db.insert(issueRecoveryActions).values({
        companyId, sourceIssueId: issueId, status, ownerType: "board", kind: "stranded_assigned_issue",
        cause: "stranded_assigned_issue", fingerprint: `source_scoped_recovery:${companyId}:${issueId}:stranded_assigned_issue`,
        nextAction: "Check the stranded task.",
      });
    }

    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)));
    app.use("/api", issueRoutes(h.db, storage), attentionRoutes(h.db));
    app.use(errorHandler);
    const detail = await request(app).get(`/api/issues/${issueId}`).expect(200);
    const summary = async () => (await request(app).get(`/api/companies/${companyId}/issues/summaries`).query({ ids: issueId }).expect(200)).body[0];
    const row = await summary();
    expect(row).not.toHaveProperty("hasOpenRecovery");
    expect.soft(row.blockerAttention.state).toBe(status === "none" ? "needs_attention" : "covered");
    const feed = async (view: string) => (await request(app)
      .get(`/api/companies/${companyId}/attention?view=${view}&all=true`).expect(200)).body.items;
    if (status === "none") {
      expect(detail.body.blockerAttention).toMatchObject({ state: "needs_attention", terminalBlockerIssueId: issueId });
      expect(await feed("mine")).toMatchObject([{ sourceKind: "blocker_attention", audience: { reason: "escalation_owner" } }]);
      expect(await feed("company")).toEqual([]);
    } else {
      expect.soft(detail.body.blockerAttention).toMatchObject({ state: "covered", terminalBlockerIssueId: null });
      expect.soft(await feed("mine")).toEqual([]);
      expect(await feed("company")).toMatchObject([{ sourceKind: "recovery_action", relatedIssue: { id: issueId } }]);
      await h.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", resolvedAt: new Date() })
        .where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect((await summary()).blockerAttention.state).toBe("needs_attention");
    }
  });

  it("covers dependents of an in_review blocker with a scheduled review monitor, then flags it once after the check passes with no run", async () => {
    const { companyId, workerId } = await seedCompany();
    const blockerId = await h.insertIssue({ companyId, identifier: "RM-1", title: "In review behind a monitor",
      status: "in_review", assigneeAgentId: workerId });
    const dependents = await blockTwoDependents(companyId, blockerId, "RM-D");
    const nextCheckAt = new Date(Date.now() + 30 * 60_000);
    await scheduleReviewMonitor(companyId, blockerId, nextCheckAt);

    for (const dependentId of dependents) {
      expect.soft(await coverage(companyId, dependentId)).toMatchObject({
        state: "covered", reason: "active_dependency", blockingTreeLive: true,
        unresolvedBlockerCount: 1, coveredBlockerCount: 1, stalledBlockerCount: 0,
        attentionBlockerCount: 0,
      });
    }
    expect((await cards(companyId)).filter(item => item.sourceKind === "blocker_attention")).toEqual([]);

    const passedAt = new Date(Date.now() - 60_000);
    await scheduleReviewMonitor(companyId, blockerId, passedAt);
    for (const dependentId of dependents) {
      expect.soft(await coverage(companyId, dependentId)).toMatchObject({
        state: "stalled", reason: "stalled_review", blockingTreeLive: false,
        unresolvedBlockerCount: 1, coveredBlockerCount: 0, stalledBlockerCount: 1,
        attentionBlockerCount: 0, terminalBlockerIssueId: blockerId,
      });
    }
    for (let read = 0; read < 2; read += 1) {
      const blockerCards = (await cards(companyId)).filter(item => item.sourceKind === "blocker_attention");
      expect.soft(blockerCards).toHaveLength(1);
      expect(blockerCards[0]).toMatchObject({ subject: { id: blockerId },
        whyNow: "Blocks 2 tasks; choose the next owner or action." });
    }
  });

  it("does not cover a future review monitor when its assignee's manager is terminated", async () => {
    const { companyId, workerId } = await seedCompany();
    const managerId = randomUUID();
    await h.db.insert(agents).values({
      id: managerId, companyId, name: "Manager", role: "manager", status: "terminated",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    });
    await h.db.update(agents).set({ reportsTo: managerId }).where(eq(agents.id, workerId));
    const blockerId = await h.insertIssue({ companyId, identifier: "RM-5", title: "Monitor whose manager stopped",
      status: "in_review", assigneeAgentId: workerId });
    const dependents = await blockTwoDependents(companyId, blockerId, "RM-M");
    await scheduleReviewMonitor(companyId, blockerId, new Date(Date.now() + 30 * 60_000));

    for (const dependentId of dependents) {
      expect.soft(await coverage(companyId, dependentId)).toMatchObject({
        state: "stalled", reason: "stalled_review", blockingTreeLive: false,
        unresolvedBlockerCount: 1, coveredBlockerCount: 0, stalledBlockerCount: 1,
        attentionBlockerCount: 0, terminalBlockerIssueId: blockerId,
      });
    }
    const blockerCards = (await cards(companyId)).filter(item => item.sourceKind === "blocker_attention");
    expect.soft(blockerCards).toHaveLength(1);
    expect.soft(blockerCards[0]).toMatchObject({ subject: { id: blockerId },
      whyNow: "Blocks 2 tasks; choose the next owner or action." });
  });

  it.each(["terminated", "paused"])("does not cover a future review monitor when its assignee is %s", async (status) => {
    const { companyId, workerId } = await seedCompany();
    const blockerId = await h.insertIssue({ companyId, identifier: "RM-4", title: "Monitor whose owner stopped",
      status: "in_review", assigneeAgentId: workerId });
    const dependents = await blockTwoDependents(companyId, blockerId, "RM-S");
    await scheduleReviewMonitor(companyId, blockerId, new Date(Date.now() + 30 * 60_000));
    await h.db.update(agents).set({ status }).where(eq(agents.id, workerId));

    for (const dependentId of dependents) {
      expect.soft(await coverage(companyId, dependentId)).toMatchObject({
        state: "stalled", reason: "stalled_review", blockingTreeLive: false,
        unresolvedBlockerCount: 1, coveredBlockerCount: 0, stalledBlockerCount: 1,
        attentionBlockerCount: 0, terminalBlockerIssueId: blockerId,
      });
    }
    const blockerCards = (await cards(companyId)).filter(item => item.sourceKind === "blocker_attention");
    expect.soft(blockerCards).toHaveLength(1);
    expect.soft(blockerCards[0]).toMatchObject({ subject: { id: blockerId },
      whyNow: "Blocks 2 tasks; choose the next owner or action." });
  });

  it("does not cover an in_review blocker with no monitor, or with a monitor owned by a different agent", async () => {
    const { companyId, workerId, reviewerId } = await seedCompany();
    const unmonitoredId = await h.insertIssue({ companyId, identifier: "RM-2", title: "No monitor",
      status: "in_review", assigneeAgentId: workerId });
    const [unmonitoredDependent] = await blockTwoDependents(companyId, unmonitoredId, "RM-U");
    expect.soft(await coverage(companyId, unmonitoredDependent)).toMatchObject({
      state: "stalled", reason: "stalled_review", blockingTreeLive: false,
      stalledBlockerCount: 1, terminalBlockerIssueId: unmonitoredId,
    });

    const crossAgentId = await h.insertIssue({ companyId, identifier: "RM-3", title: "Monitor owned by reviewer",
      status: "in_review", assigneeAgentId: workerId });
    const [crossAgentDependent] = await blockTwoDependents(companyId, crossAgentId, "RM-X");
    await h.db.update(issues).set({ executionState: h.pendingAgentExecutionState(reviewerId) })
      .where(eq(issues.id, crossAgentId));
    await scheduleReviewMonitor(companyId, crossAgentId, new Date(Date.now() + 30 * 60_000), {
      serviceName: PROVIDER_QUOTA_MONITOR_SERVICE_NAME,
      externalRef: randomUUID(),
    });
    expect.soft(await coverage(companyId, crossAgentDependent)).toMatchObject({
      state: "stalled", reason: "stalled_review", blockingTreeLive: false,
      stalledBlockerCount: 1, attentionBlockerCount: 0, terminalBlockerIssueId: crossAgentId,
    });
    expect.soft((await cards(companyId)).filter(item => item.sourceKind === "blocker_attention")
      .map(item => item.subject.id).sort()).toEqual([unmonitoredId, crossAgentId].sort());
  });

  it.each(["board", "user"])("shows only the blocked task's own open %s recovery card until it resolves", async (ownerType) => {
    const { companyId, workerId } = await seedCompany();
    const task = await h.insertIssue({ companyId, identifier: "PBH-1", title: "Held", status: "blocked", assigneeAgentId: workerId });
    const [hold] = await h.db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: task, kind: "active_run_watchdog", cause: "provider_crash", fingerprint: "crash",
      ownerType, ownerUserId: ownerType === "user" ? "board-user" : null, nextAction: "Check the stopped run.",
    }).returning();
    expect.soft((await coverage(companyId, task))?.state).toBe("covered");
    expect.soft((await cards(companyId)).map(item => item.sourceKind)).toEqual(["recovery_action"]);

    await h.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", resolvedAt: new Date() })
      .where(eq(issueRecoveryActions.id, hold!.id));
    expect((await coverage(companyId, task))?.state).toBe("needs_attention");
    expect((await cards(companyId)).map(item => item.sourceKind)).toEqual(["blocker_attention"]);
  });
});
