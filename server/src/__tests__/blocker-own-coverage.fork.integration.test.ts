import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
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
import { adoptSystemRecovery, nextWorkspaceRecoveryAt, updateSystemRecovery } from "../services/system-recovery.js";
import { failSystemRecovery, readStopProofRecovery, readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure,
  STOP_PROOF_MAX_REARMS, SYSTEM_RECOVERY_MAX_RETRIES, SYSTEM_RECOVERY_WINDOW_MS } from "../services/system-recovery-state.js";
import { rearmExhaustedStopProof } from "../services/workspace-recovery-stop-proof.js";
import { retainedWorkspaceCandidates } from "../services/workspace-recovery.js";
import { continueHeldExecutions, recordFreshContinuationCheck, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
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

  async function fileRecovery(phase: string, options: { exportHold?: boolean; finishedAt?: number } = {}) {
      const { companyId, workerId, reviewerId } = await seedCompany();
      const userId = "decision-owner";
      await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
        status: "active", membershipRole: "admin" });
      await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
      const issueId = await h.insertIssue({ companyId, identifier: "ATN-1", title: "Recover changes", status: "blocked", assigneeAgentId: workerId });
      const [run] = await h.db.insert(heartbeatRuns).values({ companyId, issueId, agentId: workerId, scopeKind: "issue",
        runtimeMode: "native", nativeIssueId: issueId, nativePhase: "terminal_failure", status: "failed",
        errorCode: options.exportHold ? "native_workspace_sync_out_retry_exhausted" : "native_session_interrupted",
        contextSnapshot: { issueId }, createdAt: new Date(options.finishedAt ?? Date.now()),
        finishedAt: new Date(options.finishedAt ?? Date.now()) }).returning();
      const runId = run!.id;
      if (options.exportHold) {
        const hold = await issueRecoveryActionService(h.db).upsertSourceScoped({ companyId, sourceIssueId: issueId,
          kind: "active_run_watchdog", ownerType: "board", returnOwnerAgentId: workerId, cause: run!.errorCode!,
          fingerprint: `native-export:${runId}`, nextAction: "Recover files", evidence: { runId } });
        await adoptSystemRecovery(h.db, { companyId, issueId, runId, actionId: hold.id });
      } else if (phase === "active terminal") {
        await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
          ownerType: "system", cause: NATIVE_TERMINAL_HOLD_CAUSE, fingerprint: `native-terminal:${runId}`,
          nextAction: "Continue the interrupted task.", evidence: { runId } });
      } else if (phase !== "none") {
        const [lease] = await h.db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
          provider: "daytona", providerLeaseId: randomUUID(), status: "active", leasePolicy: "ephemeral",
          metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } }).returning();
        await recordRequiredWorkspaceRestoreFailure(h.db, run!, { workspaceRestoreFailure: "restore_failed" }, lease,
          { ownedBySystem: phase !== "not adopted" });
      }
      if (options.exportHold || (phase !== "none" && phase !== "active terminal")) {
        const [hold] = await h.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
          eq(issueRecoveryActions.sourceIssueId, issueId)));
        if (options.exportHold) expect(hold).toMatchObject({ status: "active", ownerType: "system" });
        else expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: phase === "not adopted" ? "board" : "system",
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
                  : new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence"),
                // For overdue saves the due time must be pinned, not extended by retry jitter.
                { now: options.finishedAt, immediate: options.finishedAt !== undefined });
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

  type Save = Awaited<ReturnType<typeof fileRecovery>>;
  const holdScope = (f: Save) => and(eq(issueRecoveryActions.companyId, f.companyId),
    eq(issueRecoveryActions.sourceIssueId, f.issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${f.runId}`);
  const readHold = async (f: Save) => (await h.db.select().from(issueRecoveryActions).where(holdScope(f)))[0]!;

  // Fork: assert the same decision on the cold graph, the preloaded inbox and its count.
  async function checkSave(f: Save, covered: boolean) {
    const { app, api, issueId } = f;
    const expected = { state: covered ? "covered" : "needs_attention", terminalBlockerIssueId: covered ? null : issueId,
      blockingTreeLive: covered };
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(detail.blockerAttention).toMatchObject(expected);
    expect.soft(summary.blockerAttention.state).toBe(expected.state);
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect.soft(mine.items).toMatchObject(covered ? [] : [{ sourceKind: "blocker_attention", subject: { id: issueId },
      audience: { reason: "escalation_owner" } }]);
    expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(covered ? 0 : 1);
  }

  async function runContinuationPass(f: Save, at: number) {
    resetBacklogContinuationPacingForTests(h.db);
    expect(await continueHeldExecutions(h.db, new Date(at))).toEqual({ checked: 1, continued: 0 });
    const hold = await readHold(f);
    expect(hold.evidence.freshContinuationCheck).toMatchObject({ kind: "exact_recovery_pending", checkedAt: at });
    return hold;
  }

  it.each(["scheduled", "running", "awaiting evidence"])("a future continuation check cannot hide an overdue %s save", async phase => {
    // The disposition pass schedules its next check just before the save's start bound expires.
    const now = Date.now();
    const f = await fileRecovery(phase, { finishedAt: now - SAVED_WORK_RECOVERY_START_BOUND_MS - 15_000 });
    const hold = await runContinuationPass(f, now - 30_000);
    const due = readSystemRecovery(hold.evidence)!.nextAttemptAt;
    if (due !== null) expect(due).toBeLessThan(now - SAVED_WORK_RECOVERY_START_BOUND_MS);
    expect((hold.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now());
    await checkSave(f, false);
  });

  it.each([false, true])("the completed save's own due check covers only the start window (overdue: %s)", async overdue => {
    const at = Date.now() - (overdue ? SAVED_WORK_RECOVERY_START_BOUND_MS : 0) - 90_000;
    const f = await fileRecovery("running", { finishedAt: at - 10_000 });
    const hold = await runContinuationPass(f, at);
    const running = readSystemRecovery(hold.evidence)!;
    expect(await updateSystemRecovery(h.db, { ...f, actionId: hold.id }, running,
      { ...running, revision: running.revision + 1, state: "complete" })).toBe(true);
    expect((hold.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeLessThan(Date.now());
    await checkSave(f, !overdue);
  });

  /** The receipt that a failed run leaves when it blocks its task itself. */
  async function blockReceipt(f: Save) {
    const [task] = await h.db.select({ statusVersion: issues.statusVersion }).from(issues).where(eq(issues.id, f.issueId));
    return { nativeFailureBlock: { runId: f.runId, statusVersion: Number(task!.statusVersion) } };
  }

  /** The receipt goes onto the hold that is open when the run fails. That can still be the hold of the run before it. */
  async function blockNotedOnOlderHold(f: Save) {
    const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const before = new Date(run!.createdAt.getTime() - 60_000), { companyId, issueId } = f;
    const [older] = await h.db.insert(heartbeatRuns).values({ companyId, issueId, agentId: run!.agentId, scopeKind: "issue", runtimeMode: "native",
      nativeIssueId: issueId, nativePhase: "terminal_failure", status: "failed", errorCode: "native_session_interrupted",
      contextSnapshot: { issueId }, createdAt: before, finishedAt: before }).returning();
    await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "system",
      returnOwnerAgentId: run!.agentId, cause: "native_session_interrupted", fingerprint: `native-session:${older!.id}`, createdAt: before,
      nextAction: "Continue the interrupted task.", evidence: { runId: older!.id, ...await blockReceipt(f) } });
  }

  /** The first try failed, and its retry came due two minutes ago. The worker starts no retry past the deadline.
   * One that it started in time may still end. */
  async function dueRetry(f: Save, actionId: string, deadlineIn: number) {
    const now = Date.now(), dueAt = now - 2 * 60_000, source = { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId };
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId));
    const failedAt = now - SYSTEM_RECOVERY_WINDOW_MS + deadlineIn;
    const first = readSystemRecovery(hold!.evidence)!, trying = reserveSystemRecoveryAttempt(first, failedAt)!;
    const retry = failSystemRecovery(trying, new SystemRecoveryFailure("provider_unavailable", "retry_transient"), { now: failedAt, retryAfterAt: dueAt });
    expect(retry).toMatchObject({ state: "scheduled", nextAttemptAt: dueAt, deadlineAt: now + deadlineIn });
    expect(await updateSystemRecovery(h.db, source, first, trying)).toBe(true);
    expect(await updateSystemRecovery(h.db, source, trying, retry)).toBe(true);
    expect(reserveSystemRecoveryAttempt(retry, now) === null).toBe(deadlineIn < 0);
    return { source, retry, dueAt, now };
  }

  /** The card says what the system's own check does next: it goes on without these files only if the failure still owns the block. */
  async function checkGoesOn(f: Save, goesOn: boolean) {
    expect(await continueHeldExecutions(h.db)).toEqual({ checked: 1, continued: goesOn ? 1 : 0 });
    const [task] = await h.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status).toBe(goesOn ? "todo" : "blocked");
    const checks = (await h.db.select().from(issueRecoveryActions).where(holdScope(f))).map(hold => hold.evidence.freshContinuationCheck);
    if (!goesOn) expect(checks).toContainEqual(expect.objectContaining({ kind: "person_owned", reason: "blocked_by_another_decision" }));
  }

  it.each(["the failure's", "the failure's, noted on an older hold", "somebody else's"])("the run's own save past its deadline, with a block that is %s", async block => {
    const f = await fileRecovery("scheduled", { finishedAt: Date.now() - SYSTEM_RECOVERY_WINDOW_MS - 5 * 60_000 });
    const files = await readHold(f);
    if (block.endsWith("older hold")) await blockNotedOnOlderHold(f);
    else if (block === "the failure's") await h.db.update(issueRecoveryActions).set({
      evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(await blockReceipt(f))}::jsonb` }).where(eq(issueRecoveryActions.id, files.id));
    await dueRetry(f, files.id, -60_000);
    await checkSave(f, block !== "somebody else's");
    await checkGoesOn(f, block !== "somebody else's");
  });

  it.each(["scheduled", "running", "awaiting_evidence", "between stop checks", "exhausted", "not adopted", "overdue", "complete", "ambiguous allocation",
    "retry before its deadline", "retry past its deadline", "retry running past its deadline",
    "retry past its deadline, blocked by the failure", "retry past its deadline, blocked by the failure and noted on an older hold",
    "retry past its deadline, left to a person", "retry past its deadline, left to a person on the files' hold"])(
    "checks a continuation hold's own file save alongside a spent save: %s", async phase => {
      const retried = phase.startsWith("retry");
      const f = await fileRecovery("none", phase === "overdue" ? { finishedAt: Date.now() - SAVED_WORK_RECOVERY_START_BOUND_MS - 60_000 }
        : retried ? { finishedAt: Date.now() - SYSTEM_RECOVERY_WINDOW_MS - 5 * 60_000 } : {});
      const { companyId, issueId, runId } = f;
      const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [lease] = await h.db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
        provider: "daytona", providerLeaseId: randomUUID(), status: "active", leasePolicy: "retain_on_failure",
        metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } }).returning();
      if (phase.endsWith("older hold")) await blockNotedOnOlderHold(f);
      // Pin the historical backfill's source. Changing which incident a future
      // backfill chooses cannot remove the work already adopted by this one.
      const action = await issueRecoveryActionService(h.db).upsertSourceScoped({
        companyId, sourceIssueId: issueId, returnOwnerAgentId: run.agentId, kind: "active_run_watchdog", ownerType: "system",
        cause: NATIVE_TERMINAL_HOLD_CAUSE, fingerprint: `native-continuation:${runId}`,
        evidence: { runId, originalFailureCode: run.errorCode, ...(phase === "not adopted" ? {} : {
          historicalWorkspaceSource: { schema: "paperclip.historical-workspace-source.v1", runId, leaseIds: [lease.id] },
        }) }, nextAction: "The run stopped before it finished.", maxAttempts: 3, wakePolicy: null, supersedeOnIdentityChange: true,
      });
      if (phase !== "not adopted") await adoptSystemRecovery(h.db, { companyId, issueId, runId, actionId: action.id });
      const read = async (id: string) => (await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)))[0]!;
      const continuation = await read(action.id);
      expect(continuation).toMatchObject({ status: "active", ownerType: "system", cause: NATIVE_TERMINAL_HOLD_CAUSE });
      if (phase === "not adopted") expect(continuation.evidence).not.toHaveProperty("systemRecovery");
      else expect(continuation.evidence).toMatchObject({ systemRecovery: { state: "scheduled", sourceRunId: runId },
        historicalWorkspaceSource: { runId, leaseIds: [lease.id] } });
      await recordRequiredWorkspaceRestoreFailure(h.db, run, { workspaceRestoreFailure: "restore_failed" }, lease, { ownedBySystem: true });
      const [files] = await h.db.select().from(issueRecoveryActions).where(and(holdScope(f),
        eq(issueRecoveryActions.fingerprint, `native-workspace:${runId}`)));
      async function advance(id: string, target: "running" | "awaiting_evidence" | "exhausted" | "complete") {
        const source = { companyId, issueId, runId, actionId: id };
        const scheduled = readSystemRecovery((await read(id)).evidence)!;
        const running = reserveSystemRecoveryAttempt(scheduled)!;
        expect(await updateSystemRecovery(h.db, source, scheduled, running)).toBe(true);
        if (target === "running") return;
        const next = target === "complete" ? { ...running, revision: running.revision + 1, state: "complete" as const }
          : failSystemRecovery(running, target === "exhausted"
            ? new SystemRecoveryFailure("allocation_ownership_ambiguous", "service_required")
            : new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence"));
        expect(next.state).toBe(target);
        expect(await updateSystemRecovery(h.db, source, running, next)).toBe(true);
      }
      if (phase === "ambiguous allocation") await advance(files.id, "exhausted");
      else {
        // An unconfirmed stop has its own re-arm coverage. Exhaust a provider
        // failure instead, so the separate save cannot explain the result.
        const { state } = await exhaustSave(f, files, new SystemRecoveryFailure("provider_unavailable", "retry_transient"), Date.now());
        expect(state).toMatchObject({ attempts: 6, failure: { code: "provider_unavailable" } });
      }
      expect(await read(files.id)).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
      if (phase === "running" || phase === "awaiting_evidence" || phase === "exhausted" || phase === "complete") await advance(action.id, phase);
      if (phase === "exhausted" || phase === "not adopted") {
        // Nothing saves under this hold: its own save is spent too, or it never had one and the spent save took it to the board.
        expect(await read(action.id)).toMatchObject({ status: "active", ownerType: "board" });
        expect(await cards(companyId)).toMatchObject([{ sourceKind: "recovery_action", subject: { id: action.id } }]);
        return;
      }
      if (phase === "between stop checks") {
        await exhaustSave(f, await read(action.id), new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence"), Date.now());
        expect(await read(action.id)).toMatchObject({ status: "active", ownerType: "system", evidence: { systemRecovery: { state: "exhausted" } } });
      }
      if (retried) {
        const { source, retry, dueAt, now } = await dueRetry(f, action.id, phase === "retry before its deadline" ? 60_000 : -60_000);
        if (phase === "retry running past its deadline") {
          expect(await updateSystemRecovery(h.db, source, retry, reserveSystemRecoveryAttempt(retry, dueAt)!)).toBe(true);
          await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
            '{systemRecoveryActiveAt}', to_jsonb(${now}::bigint))` }).where(eq(issueRecoveryActions.id, action.id));
        }
      }
      if (phase.startsWith("retry past its deadline, ")) {
        if (!phase.endsWith("older hold")) await h.db.update(issueRecoveryActions).set({
          evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(await blockReceipt(f))}::jsonb` }).where(eq(issueRecoveryActions.id, action.id));
        // The check writes its verdict on the one hold that it picked, for the run as a whole.
        if (phase.includes("left to a person")) await recordFreshContinuationCheck(h.db, { companyId, actionId: phase.endsWith("files' hold") ? files.id : action.id },
          { kind: "person_owned", reason: "question_pending" });
      }
      const goesOn = phase.startsWith("retry past its deadline, blocked by the failure");
      await checkSave(f, goesOn || !["overdue", "complete"].includes(phase) && !phase.startsWith("retry past its deadline"));
      if (goesOn || phase === "retry past its deadline") await checkGoesOn(f, goesOn);
    });

  it.each(["scheduled", "running", "awaiting evidence", "complete", "different run"])(
    "an adopted active export covers only its own pending save: %s", async phase => {
      const f = await fileRecovery(phase, { exportHold: true });
      await checkSave(f, phase !== "complete" && phase !== "different run");
    });

  it.each(["scheduled", "running", "awaiting evidence"])("an overdue active export is visible: %s", async phase => {
    const f = await fileRecovery(phase, { exportHold: true, finishedAt: Date.now() - SAVED_WORK_RECOVERY_START_BOUND_MS - 60_000 });
    await checkSave(f, false);
  });

  it("an active export awaiting evidence past its deadline is visible", async () => {
    const f = await fileRecovery("awaiting evidence", { exportHold: true });
    await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{systemRecovery,deadlineAt}', to_jsonb(${Date.now() - 1_000}::bigint))` }).where(holdScope(f));
    await checkSave(f, false);
  });

  it("a pending active export cannot cover another assignee's task", async () => {
    const f = await fileRecovery("running", { exportHold: true });
    await issueService(h.db).update(f.issueId, { companyGuard: f.companyId, assigneeAgentId: f.reviewerId });
    await checkSave(f, false);
  });

  it("an adopted export does not hide a cancelled prerequisite", async () => {
    const f = await fileRecovery("scheduled", { exportHold: true });
    const dependencyId = await blockOnDependency(f.companyId, f.issueId, f.reviewerId);
    await issueService(h.db).update(dependencyId, { companyGuard: f.companyId, status: "cancelled" });
    await expectDependencyCard(f.companyId, f.issueId, dependencyId);
  });

  it("an exhausted active export hands off a single board action", async () => {
    const f = await fileRecovery("exhausted", { exportHold: true });
    const hold = await readHold(f);
    expect(hold).toMatchObject({ ownerType: "board", status: "active", evidence: { systemRecovery: { state: "exhausted" } } });
    expect(await cards(f.companyId)).toMatchObject([{ sourceKind: "recovery_action", subject: { id: hold.id } }]);
    expect((await request(f.app).get(`${f.api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
  });

  it("a due continuation for another source does not cover a completed save", async () => {
    const f = await fileRecovery("complete");
    const marker = { kind: "exact_recovery_pending", nextCheckAt: Date.now() - 1_000, sourceRunId: randomUUID() };
    await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck}', ${JSON.stringify(marker)}::jsonb)` }).where(holdScope(f));
    await checkSave(f, false);
  });

  it("the real board-owned exhausted restore waits for the continuation pass, not a person", async () => {
    const f = await fileRecovery("exhausted");
    const hold = await runContinuationPass(f, Date.now());
    expect(hold).toMatchObject({ ownerType: "board", status: "resolved", outcome: "blocked", evidence: {
      systemRecovery: { state: "exhausted" }, freshContinuationCheck: { reason: "workspace_recovery_owns_restore" } } });
    await checkSave(f, true);
    await recordFreshContinuationCheck(h.db, { companyId: f.companyId, actionId: hold.id },
      { kind: "person_owned", reason: "blocked_by_another_decision" });
    await checkSave(f, false);
  });

  it("a save exhausted on ambiguous allocation still has its own pending check", async () => {
    const f = await fileRecovery("running");
    const hold = await runContinuationPass(f, Date.now());
    expect(hold.evidence.freshContinuationCheck).toMatchObject({ reason: "saved_work_recovery_running" });
    const running = readSystemRecovery(hold.evidence)!;
    const spent = failSystemRecovery(running, new SystemRecoveryFailure("allocation_ownership_ambiguous", "service_required"));
    expect(await updateSystemRecovery(h.db, { ...f, actionId: hold.id }, running, spent)).toBe(true);
    expect(await readHold(f)).toMatchObject({ ownerType: "board", status: "resolved", outcome: "blocked",
      evidence: { systemRecovery: { state: "exhausted" } } });
    await checkSave(f, true);
  });

  // Exercise the recovery writer, not a fixture's guess at the remaining budget. Advance its
  // logical clock to each persisted due time; the attention reads use the ordinary wall clock.
  async function exhaustStopProof(f: Save, now: number) {
    return exhaustSave(f, await readHold(f), new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence"), now);
  }

  async function exhaustSave(f: Save, hold: typeof issueRecoveryActions.$inferSelect, failure: SystemRecoveryFailure, now: number) {
    const source = { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: hold.id };
    let state = readSystemRecovery(hold.evidence)!;
    for (let i = 0; i <= SYSTEM_RECOVERY_MAX_RETRIES; i++) {
      const at = state.nextAttemptAt ?? now;
      const running = reserveSystemRecoveryAttempt(state, at)!;
      expect(await updateSystemRecovery(h.db, source, state, running)).toBe(true);
      state = failSystemRecovery(running, failure, { now: at });
      expect(await updateSystemRecovery(h.db, source, running, state)).toBe(true);
    }
    expect(state.state).toBe("exhausted");
    return { source, state };
  }

  async function rearmStopProof(f: Save, count: number, at: number) {
    const hold = await readHold(f);
    const source = { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: hold.id };
    const prior = readSystemRecovery(hold.evidence)!;
    expect(await rearmExhaustedStopProof(h.db, source, prior, at)).toBe(true);
    expect(await rearmExhaustedStopProof(h.db, source, prior, at)).toBe(false);
    const scheduled = await readHold(f);
    expect(scheduled).toMatchObject({ id: hold.id, status: hold.status, outcome: hold.outcome, ownerType: "system", evidence: {
      stopProofRecovery: { rearms: count, previousGenerationId: prior.generationId },
      systemRecovery: { sourceRunId: f.runId, state: "scheduled", attempts: 0 },
    } });
    expect(readSystemRecovery(scheduled.evidence)?.generationId).not.toBe(prior.generationId);
    return exhaustStopProof(f, at);
  }

  it("discovers an old board-owned resolved save and shows its card after the last real stop check", async () => {
    const finishedAt = Date.now() - 25 * 60 * 60_000;
    const f = await fileRecovery("scheduled", { finishedAt });
    const { source } = await exhaustStopProof(f, finishedAt);
    // Older releases handed the exhausted save to the board before the first re-arm.
    // Preserve that starting owner only; the product writes every counter and successor generation.
    await h.db.update(issueRecoveryActions).set({ ownerType: "board" }).where(holdScope(f));
    const old = await readHold(f);
    expect(old).toMatchObject({ ownerType: "board", status: "resolved", outcome: "blocked",
      evidence: { systemRecovery: { state: "exhausted", sourceRunId: f.runId } } });
    expect(old.evidence.stopProofRecovery).toBeUndefined();
    expect(await continueHeldExecutions(h.db)).toEqual({ checked: 0, continued: 0 });
    expect((await readHold(f)).evidence.freshContinuationCheck).toBeUndefined();
    await checkSave(f, true);
    expect.soft(await nextWorkspaceRecoveryAt(h.db)).toBe(0);
    const due = await retainedWorkspaceCandidates(h.db, undefined, false, true, [], true);
    expect.soft(due.map(row => row.action.id)).toContain(source.actionId);
    for (let count = 1; count <= STOP_PROOF_MAX_REARMS; count++) {
      const at = readStopProofRecovery((await readHold(f)).evidence)?.nextRearmAt ?? Date.now();
      const { state } = await rearmStopProof(f, count, at);
      const spent = count === STOP_PROOF_MAX_REARMS;
      expect((await readHold(f)).ownerType).toBe(spent ? "board" : "system");
      await checkSave(f, !spent);
      if (spent) expect(await rearmExhaustedStopProof(h.db, source, state, at)).toBe(false);
    }
    expect(await h.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.issueId, f.issueId)))).toEqual([{ id: f.runId }]);
  });

  it.each([0, STOP_PROOF_MAX_REARMS - 1, STOP_PROOF_MAX_REARMS])(
    "the retained save is covered until its stop-proof re-arms are spent: %i used", async rearms => {
      const f = await fileRecovery("scheduled");
      const { source } = await exhaustStopProof(f, Date.now());
      for (let count = 1; count <= rearms; count++) {
        const at = readStopProofRecovery((await readHold(f)).evidence)?.nextRearmAt ?? Date.now();
        await rearmStopProof(f, count, at);
      }
      const remaining = rearms < STOP_PROOF_MAX_REARMS;
      expect(await readHold(f)).toMatchObject({ ownerType: remaining ? "system" : "board", status: "resolved", outcome: "blocked",
        evidence: { systemRecovery: { state: "exhausted" } } });
      await checkSave(f, remaining);
      if (!remaining) {
        await recordFreshContinuationCheck(h.db, source,
          { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore", retryAt: new Date(Date.now() + 60_000) });
        // A separate exact continuation still owns the next step even when the re-arm budget is spent.
        await checkSave(f, true);
      }
      await recordFreshContinuationCheck(h.db, source, { kind: "person_owned", reason: "blocked_by_another_decision" });
      await checkSave(f, false);
    });

  it.each([0, 1, STOP_PROOF_MAX_REARMS])(
    "an active export is covered between stop-check rounds until they are spent: %i used", async rearms => {
      const f = await fileRecovery("scheduled", { exportHold: true });
      const { source } = await exhaustStopProof(f, Date.now());
      for (let count = 1; count <= rearms; count++) {
        await rearmStopProof(f, count, readStopProofRecovery((await readHold(f)).evidence)?.nextRearmAt ?? Date.now());
      }
      const remaining = rearms < STOP_PROOF_MAX_REARMS;
      expect(await readHold(f)).toMatchObject({ ownerType: remaining ? "system" : "board", status: "active",
        evidence: { systemRecovery: { state: "exhausted" } } });
      if (!remaining) {
        expect(await cards(f.companyId)).toMatchObject([{ sourceKind: "recovery_action", subject: { id: source.actionId } }]);
        return;
      }
      await checkSave(f, true);
      await recordFreshContinuationCheck(h.db, source, { kind: "person_owned", reason: "blocked_by_another_decision" });
      await checkSave(f, false);
    });

  async function pendingFreshContinuation(f: Save, marker: Record<string, unknown>) {
    const hold = await readHold(f);
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board",
      evidence: { systemRecovery: { state: "exhausted" } } });
    // Keep the board ownership written by updateSystemRecovery, including in the negative controls.
    await h.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, freshContinuationCheck: marker } })
      .where(and(eq(issueRecoveryActions.companyId, hold!.companyId), eq(issueRecoveryActions.id, hold!.id)));
  }

  it("keeps a blocked task covered while its exhausted save still has a pending fresh-continuation check", async () => {
    const f = await fileRecovery("exhausted");
    const { issueId, app, api } = f;
    const now = Date.now();
    await pendingFreshContinuation(f, { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore",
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
      .where(holdScope(f));
    const after = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    expect.soft(after.blockerAttention).toMatchObject({ state: "needs_attention", blockingTreeLive: false,
      terminalBlockerIssueId: issueId });
    expect.soft((await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body.items)
      .toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId }, audience: { reason: "escalation_owner" } }]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
  });

  it.each([
    { shape: "open children", waiter: false, relation: "none" },
    { shape: "open children and a task that waits for it", waiter: true, relation: "none" },
    { shape: "a child that is also its blocker", waiter: true, relation: "child" },
    { shape: "open children and another blocker", waiter: true, relation: "other" },
  ])("a pending continuation check covers the held task's children, not its blockers: $shape", async ({ waiter, relation }) => {
    const f = await fileRecovery("exhausted");
    const { companyId, reviewerId, issueId, app, api } = f;
    const children = [
      await h.insertIssue({ companyId, identifier: "KID-1", title: "Todo child", status: "todo", parentId: issueId, assigneeAgentId: reviewerId }),
      await h.insertIssue({ companyId, identifier: "KID-2", title: "Later child", status: "backlog", parentId: issueId, assigneeAgentId: reviewerId }),
    ];
    const blockerId = relation === "child" ? children[1]! : relation === "other"
      ? await h.insertIssue({ companyId, identifier: "DEP-1", title: "Blocker", status: "backlog", assigneeAgentId: reviewerId }) : null;
    if (blockerId) await h.db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
    const waiterId = waiter ? await h.insertIssue({ companyId, identifier: "WAI-1", title: "Waits", status: "blocked", assigneeAgentId: reviewerId }) : null;
    if (waiterId) await h.db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: waiterId, type: "blocks" });
    const read = async () => {
      const service = issueService(h.db);
      const roots = await service.listBlockerAttentionRoots(companyId, { status: "blocked" });
      const levelByLevel = await service.listBlockerAttention(companyId, roots, h.db, { disableRecursiveFastPath: true });
      for (const id of waiterId ? [issueId, waiterId] : [issueId]) {
        const detail = (await request(app).get(`/api/issues/${id}`).expect(200)).body.blockerAttention;
        expect(levelByLevel.get(id)).toMatchObject({ state: detail.state, blockingTreeLive: detail.blockingTreeLive });
      }
      const state = async (id: string) => (await request(app).get(`/api/issues/${id}`).expect(200)).body.blockerAttention.state;
      const items = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body.items as { sourceKind: string; subject: { id: string } }[];
      return { held: await state(issueId), waiter: waiterId ? await state(waiterId) : null,
        cards: items.map(item => ({ kind: item.sourceKind, id: item.subject.id })),
        count: (await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount };
    };

    const now = Date.now();
    await pendingFreshContinuation(f, { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore",
      checks: 14, checkedAt: now, firstPendingAt: now - 60_000, nextCheckAt: now + 60_000 });
    expect(await read()).toEqual(blockerId
      ? { held: "needs_attention", waiter: "needs_attention", cards: [{ kind: "blocker_attention", id: blockerId }], count: 1 }
      : { held: "covered", waiter: waiter ? "covered" : null, cards: [], count: 0 });

    // Once the fallback gives up, the children no longer explain the wait and a person is asked.
    await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck}', ${JSON.stringify({ kind: "person_owned", reason: "blocked_by_another_decision",
        checks: 15, checkedAt: now, nextCheckAt: now + 3_600_000 })}::jsonb)` }).where(holdScope(f));
    const after = await read();
    expect(after).toMatchObject({ held: "needs_attention", waiter: waiter ? "needs_attention" : null, count: 1 });
    expect([...children, blockerId]).toContain(after.cards[0]!.id);
  });

  it.each(["fallback gave up", "past check", "for another run"])(
    "keeps the card for an exhausted save whose fresh-continuation check is %s", async (control) => {
      const f = await fileRecovery("exhausted");
      const { issueId, app, api } = f;
      const now = Date.now();
      const marker: Record<string, unknown> = control === "fallback gave up"
        ? { kind: "person_owned", reason: "blocked_by_another_decision", checks: 14, checkedAt: now, nextCheckAt: now + 3_600_000 }
        : { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore", checks: 14,
          checkedAt: now - 60_000, firstPendingAt: now - 120_000,
          nextCheckAt: control === "past check" ? now - 1_000 : now + 60_000,
          ...(control === "for another run" ? { sourceRunId: randomUUID() } : {}) };
      await pendingFreshContinuation(f, marker);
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

  async function scheduleFreshCheck(issueId: string, marker: Record<string, unknown>) {
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "system",
      evidence: { systemRecovery: { state: "complete" } } });
    // As the disposition pass leaves it: the hold names the Blocked status that its run's failure set.
    const [issue] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    await h.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, freshContinuationCheck: marker,
      nativeFailureBlock: { runId: hold!.evidence.runId, statusVersion: Number(issue!.statusVersion) } } })
      .where(eq(issueRecoveryActions.id, hold!.id));
    return hold!;
  }

  async function expectNoBlockerCard(issueId: string, app: express.Express, api: string) {
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    expect.soft(detail.blockerAttention).toMatchObject({ state: "covered", blockingTreeLive: true, terminalBlockerIssueId: null });
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(summary.blockerAttention.state).toBe("covered");
    expect.soft((await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(0);
  }

  async function expectOneBlockerCard(issueId: string, app: express.Express, api: string) {
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    expect.soft(detail.blockerAttention).toMatchObject({ state: "needs_attention", blockingTreeLive: false, terminalBlockerIssueId: issueId });
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(summary.blockerAttention.state).toBe("needs_attention");
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect.soft(mine.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId },
      audience: { reason: "escalation_owner" } }]);
    expect.soft((await request(app).get(`${api}/attention?view=company&all=true`).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
    const again = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect.soft(again.items.filter((item: { sourceKind?: string }) => item.sourceKind === "blocker_attention")).toHaveLength(1);
  }

  it("keeps a blocked task covered while its fresh continuation is scheduled in hourly back-off", async () => {
    const { issueId, app, api } = await fileRecovery("complete");
    const now = Date.now();
    await scheduleFreshCheck(issueId, { kind: "backoff", checks: 1, checkedAt: now, nextCheckAt: now + 3_000_000 });
    await expectNoBlockerCard(issueId, app, api);
  });

  it.each(["the board", "another agent"])("shows a block that a person set anew, for %s, while the first failure's check is still scheduled", async (owner) => {
    const { issueId, app, api, companyId, reviewerId } = await fileRecovery("complete");
    const now = Date.now();
    const nextCheckAt = now + 3_000_000;
    await scheduleFreshCheck(issueId, { kind: "backoff", checks: 1, checkedAt: now, nextCheckAt });
    await expectNoBlockerCard(issueId, app, api);

    await request(app).patch(`/api/issues/${issueId}`).send({ status: "backlog" }).expect(200);
    await request(app).patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: { owner: owner === "the board" ? "board" : { agentId: reviewerId }, action: "Wait for sign-off." } }).expect(200);
    // The card about the block itself, once. A block on the board also has its own card, as on any other task.
    const seen = async () => ({ state: (await request(app).get(`/api/issues/${issueId}`).expect(200)).body.blockerAttention.state,
      cards: (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body.items
        .filter((item: { dedupKey: string }) => item.dedupKey === `blocker:${issueId}`).length });
    expect.soft(await seen()).toEqual({ state: "needs_attention", cards: 1 });

    const result = await continueHeldExecutions(h.db, new Date(nextCheckAt));
    expect(result).toMatchObject({ checked: 1, continued: 0 });
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold!.evidence.freshContinuationCheck).toMatchObject({ kind: "person_owned",
      reason: "blocked_by_another_decision", nextCheckAt: nextCheckAt + 60 * 60_000 });
    expect.soft(await seen()).toEqual({ state: "needs_attention", cards: 1 });
    expect((await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))))
      .toHaveLength(1);
    expect(companyId).toBeTruthy();
  });

  it.each(["no check", "past check"] as const)("still shows the blocker card when the hold has %s", async (control) => {
    const { issueId, app, api } = await fileRecovery("complete");
    if (control === "past check") {
      const now = Date.now();
      await scheduleFreshCheck(issueId, { kind: "backoff", checks: 1, checkedAt: now - 60_000, nextCheckAt: now - 1_000 });
    }
    await expectOneBlockerCard(issueId, app, api);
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
