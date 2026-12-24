import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, projects,
  workspaceOperations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { ISSUE_BLOCKERS_RESOLVED_WAKE_REASON } from "../services/issue-dependency-wakeups.js";
import { issueService } from "../services/issues.js";
import { SETTLING_GRACE_MS, SYSTEM_RECOVERY_WORKING_BOUND_MS } from "../services/recovery/assigned-work-invariant.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

// A wake queued behind a working run is newer than that run. When a dependency is added meanwhile, the
// dispatch gate cancels the wake, and the cancelled wake is then the task's newest run.
describeAttentionEmbeddedPostgres("a queued wake that the dependency gate cancelled", () => {
  const h = createAttentionServiceHarness();
  const userId = "decision-owner";

  async function fixture(workingRun: { status: "succeeded" | "failed"; errorCode?: string }) {
    const { companyId, workerId: agentId } = await h.seedCompany("DGC");
    await h.db.insert(authUsers).values({ id: userId, name: "Decision owner", email: "owner@example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await h.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await h.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    await h.db.update(agents).set({ adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('task-turn')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    const issueId = await h.insertIssue({ companyId, identifier: "DGC-1", title: "Waiting task", status: "in_progress", assigneeAgentId: agentId });
    const blockerId = await h.insertIssue({ companyId, identifier: "DGC-2", title: "Prerequisite", status: "todo" });
    const startedAt = new Date(Date.now() - 600_000);
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", runtimeMode: "native",
      ...workingRun, createdAt: startedAt, startedAt, finishedAt: new Date(Date.now() - 1_000), contextSnapshot: { issueId, taskId: issueId } });

    const heartbeat = heartbeatService(h.db);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))), attentionRoutes(h.db));
    app.use(errorHandler);
    const patch = (id: string, body: Record<string, unknown>) => request(app).patch(`/api/issues/${id}`).send(body).expect(200);
    const runs = () => h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(heartbeatRuns.createdAt);

    /** Queue a wake while the agent's only slot is taken, add the dependency, then free the slot. */
    const cancelQueuedWake = async (wakeReason: string, otherBlockerIds: string[] = []) => {
      const [busy] = await h.db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
      const wake = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: wakeReason,
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, wakeReason } });
      expect(wake).toMatchObject({ status: "queued" });
      await patch(issueId, { blockedByIssueIds: [blockerId, ...otherBlockerIds] });
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      expect((await runs()).at(-1)).toMatchObject({ id: wake!.id, status: "cancelled", errorCode: "issue_dependencies_blocked",
        startedAt: null, resultJson: { timeoutSource: "dependency_gate", cancellation: { expected: true } } });
      expect((await issueService(h.db).getById(issueId))?.status).toBe("in_progress");
      return wake!.id;
    };
    const strandedPass = () => heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
    /** The one turn in which the agent hears that the dependency was cancelled. This agent leaves its list as it is. */
    const toldOfCancellation = async () => {
      expect(await strandedPass(), "the agent comes first").toMatchObject({ escalated: 0 });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const told = (await runs()).filter(run => run.contextSnapshot?.wakeReason === "issue_blocker_stalled");
      expect(told).toMatchObject([{ status: "succeeded" }]);
      return told[0]!.id;
    };
    const state = async () => {
      const cards = [];
      for (const view of ["mine", "company"]) {
        const inbox = await request(app).get(`/api/companies/${companyId}/attention?view=${view}&all=true`).expect(200);
        for (const item of inbox.body.items) if (JSON.stringify(item).includes(issueId)) cards.push({ view, kind: item.sourceKind });
      }
      const holds = await h.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId)));
      const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
      return { status: task!.status, cards, holds: holds.map(hold => ({ kind: hold.kind, owner: hold.ownerType, status: hold.status,
        runId: (hold.evidence as { latestRunId?: string }).latestRunId })) };
    };
    /** The turns the task got because its dependencies are finished. */
    const resumes = async (cancelledId: string) => (await runs()).filter(run => run.id !== cancelledId &&
      run.contextSnapshot?.wakeReason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON);
    /** Put the dependency in a workspace that still has to be saved. The result ends the save, as the end of its run does. */
    const openWorkspace = async () => {
      const [project] = await h.db.insert(projects).values({ companyId, name: "Shared work" }).returning();
      const [workspace] = await h.db.insert(executionWorkspaces).values({ companyId, projectId: project!.id, name: "Prerequisite",
        mode: "isolated_workspace", strategyType: "git_worktree", status: "active" }).returning();
      await h.db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, blockerId));
      const operation = { companyId, executionWorkspaceId: workspace!.id, issueId: blockerId };
      await h.db.insert(workspaceOperations).values({ ...operation, phase: "worktree_prepare", status: "succeeded",
        startedAt: new Date(Date.now() - 60_000) });
      return async (status: "succeeded" | "failed", passes = 1) => {
        await h.db.insert(workspaceOperations).values({ ...operation, phase: "workspace_finalize", status, startedAt: new Date() });
        await Promise.all(Array.from({ length: passes }, () =>
          heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: blockerId, source: "workspace.finalize" })));
        // Passes at the same time can refuse each other's claim of the one queued run. The server's dispatch worker
        // then claims it again.
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
      };
    };
    const endedAgo = (ms: number) => h.db.update(issues).set({ completedAt: new Date(Date.now() - ms) }).where(eq(issues.id, blockerId));
    return { companyId, agentId, issueId, blockerId, heartbeat, patch, runs, resumes, cancelQueuedWake, toldOfCancellation, openWorkspace, endedAgo, strandedPass, state };
  }
  const waiting = { status: "in_progress", cards: [], holds: [] };
  const oneTurn = [{ status: "succeeded", stdoutExcerpt: expect.stringContaining("task-turn") }];

  const boardHold = (runId: string) => ({ status: "blocked", cards: [{ view: "company", kind: "recovery_action" }],
    holds: [{ kind: "stranded_assigned_issue", owner: "board", status: "active", runId }] });

  it.each([
    { order: "the working run ended well", workingRun: { status: "succeeded" as const }, wakeReason: ISSUE_BLOCKERS_RESOLVED_WAKE_REASON },
    { order: "the working run failed", workingRun: { status: "failed" as const, errorCode: "provider_policy_refusal" }, wakeReason: "issue_status_changed" },
  ])("is a wait while the dependency is open, and the finished dependency wakes the task once: $order", async ({ workingRun, wakeReason }) => {
    const { companyId, issueId, blockerId, heartbeat, patch, resumes, cancelQueuedWake, strandedPass, state } = await fixture(workingRun);
    const cancelledId = await cancelQueuedWake(wakeReason);
    for (let pass = 0; pass < 2; pass += 1) {
      expect.soft(await strandedPass()).toMatchObject({ escalated: 0, skipped: 1 });
      expect.soft(await state()).toEqual(waiting);
    }

    await patch(blockerId, { status: "done" });
    // The route sends the wake after it responds, and its own service runs it. Observe that run, never repeat the edit.
    await expect.poll(async () => (await resumes(cancelledId)).map(run => run.status), { timeout: 20_000 }).toEqual(["succeeded"]);
    await heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: blockerId, source: "workspace.finalize" });
    await heartbeat.drainActiveRunExecutions();
    expect(await resumes(cancelledId)).toMatchObject(oneTurn);
  });

  it.each([
    { order: "done after the wake was cancelled", doneFirst: false, checked: true },
    { order: "done after the wake was cancelled, no check during the save", doneFirst: false, checked: false },
    { order: "done before the wake was cancelled", doneFirst: true, checked: true },
  ])("waits while the finished dependency's workspace is saved, and the end of the save wakes the task once: $order", async ({ doneFirst, checked }) => {
    const { blockerId, patch, resumes, cancelQueuedWake, openWorkspace, strandedPass, state } = await fixture({ status: "succeeded" });
    const endSave = await openWorkspace();
    if (doneFirst) await patch(blockerId, { status: "done" });
    const cancelledId = await cancelQueuedWake("issue_status_changed");
    if (!doneFirst) await patch(blockerId, { status: "done" });
    if (checked) expect.soft(await strandedPass()).toMatchObject({ escalated: 0, skipped: 1 });
    expect.soft(await state()).toEqual(waiting);
    expect.soft(await resumes(cancelledId)).toEqual([]);
    // Two servers can end the same save.
    await endSave("succeeded", 2);
    expect(await resumes(cancelledId)).toMatchObject(oneTurn);
    expect((await state()).cards).toEqual([]);
  });

  it.each(["a person stopped its working run", "the board holds it"])("the end of the save leaves the task alone when %s", async why => {
    const { companyId, issueId, blockerId, runs, resumes, cancelQueuedWake, openWorkspace } = await fixture({ status: "succeeded" });
    const endSave = await openWorkspace();
    const [working] = await runs();
    const cancelledId = await cancelQueuedWake("issue_status_changed");
    if (why === "the board holds it") {
      await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, ownerType: "board", kind: "active_run_watchdog",
        cause: "provider_crash", fingerprint: "crash", nextAction: "Check the stopped run." });
    } else {
      // As the Stop route records it, on a run that still worked when the wake was cancelled.
      await h.db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date(),
        resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } }).where(eq(heartbeatRuns.id, working!.id));
    }
    await issueService(h.db).update(blockerId, { status: "done" });
    await endSave("succeeded");
    expect(await resumes(cancelledId)).toEqual([]);
  });

  it("waits for the last of two dependencies and is then woken once", async () => {
    const { companyId, blockerId, heartbeat, patch, resumes, cancelQueuedWake, openWorkspace, strandedPass, state } = await fixture({ status: "succeeded" });
    const otherId = await h.insertIssue({ companyId, identifier: "DGC-3", title: "Other prerequisite", status: "todo" });
    const endSave = await openWorkspace();
    const cancelledId = await cancelQueuedWake("issue_status_changed", [otherId]);
    await patch(blockerId, { status: "done" });
    const stillWaits = async () => {
      expect.soft(await strandedPass()).toMatchObject({ escalated: 0, skipped: 1 });
      expect.soft(await state()).toEqual(waiting);
      expect.soft(await resumes(cancelledId)).toEqual([]);
    };
    await stillWaits();
    await endSave("succeeded");
    await stillWaits();
    await patch(otherId, { status: "done" });
    await expect.poll(async () => (await resumes(cancelledId)).map(run => run.status), { timeout: 20_000 }).toEqual(["succeeded"]);
    await heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: otherId, source: "workspace.finalize" });
    await heartbeat.drainActiveRunExecutions();
    expect(await resumes(cancelledId)).toMatchObject(oneTurn);
  });

  it.each(["was cancelled", "is done but its workspace save failed"])(
    "reaches the board while another dependency is still open when one %s", async end => {
      const { companyId, blockerId, patch, resumes, cancelQueuedWake, toldOfCancellation, openWorkspace, endedAgo, strandedPass, state } = await fixture({ status: "succeeded" });
      const otherId = await h.insertIssue({ companyId, identifier: "DGC-3", title: "Other prerequisite", status: "todo" });
      const endSave = await openWorkspace();
      const cancelledId = await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON, [otherId]);
      let last = cancelledId;
      if (end === "was cancelled") {
        await patch(blockerId, { status: "cancelled" });
        last = await toldOfCancellation();
      } else {
        await patch(blockerId, { status: "done" });
        await endSave("failed");
        await endedAgo(SYSTEM_RECOVERY_WORKING_BOUND_MS);
      }
      expect(await strandedPass()).toMatchObject({ escalated: 1 });
      expect(await state()).toEqual(boardHold(last));
      expect(await resumes(cancelledId)).toEqual([]);
    });

  it("still reaches the board when the dependency is cancelled and its agent leaves it on the list", async () => {
    const { blockerId, patch, resumes, cancelQueuedWake, toldOfCancellation, strandedPass, state } = await fixture({ status: "succeeded" });
    const cancelledId = await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON);
    await patch(blockerId, { status: "cancelled" });
    const last = await toldOfCancellation();
    expect(await strandedPass()).toMatchObject({ escalated: 1 });
    const now = await state();
    // The end of that turn also opened and withdrew a request to the agent itself.
    expect({ ...now, holds: now.holds.filter(hold => hold.status === "active") }).toEqual(boardHold(last));
    expect(await resumes(cancelledId)).toEqual([]);
  });

  it("reaches the board at once when the dependency is cancelled and a person has paused its agent", async () => {
    const { agentId, blockerId, patch, runs, cancelQueuedWake, strandedPass, state } = await fixture({ status: "succeeded" });
    const cancelledId = await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON);
    await h.db.update(agents).set({ status: "paused", pauseReason: "manual" }).where(eq(agents.id, agentId));
    await patch(blockerId, { status: "cancelled" });
    expect(await strandedPass()).toMatchObject({ escalated: 1 });
    expect(await state()).toEqual(boardHold(cancelledId));
    expect((await runs()).at(-1)!.id).toBe(cancelledId);
  });

  it.each(["", ", also when the cancellation is sent a second time after it"])("reaches the board at once when the turn that would tell the agent of the cancellation cannot be set up%s", async again => {
    const { agentId, blockerId, patch, runs, heartbeat, cancelQueuedWake, strandedPass, state } = await fixture({ status: "succeeded" });
    await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON);
    await h.db.update(agents).set({ adapterConfig: { command: "/no/such/program", args: [], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    await patch(blockerId, { status: "cancelled" });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    expect((await runs()).filter(run => run.contextSnapshot?.wakeReason === "issue_blocker_stalled")).toMatchObject([{ status: "failed" }]);
    if (again) await patch(blockerId, { status: "cancelled" });
    // The first check after it, without another try and without a wait.
    if ((await state()).status !== "blocked") expect(await strandedPass()).toMatchObject({ escalated: 1 });
    const now = await state();
    expect({ ...now, holds: now.holds.filter(hold => hold.status === "active") }).toEqual(boardHold((await runs()).at(-1)!.id));
  });

  it.each([
    { end: "is done but its workspace save failed", limitMs: SYSTEM_RECOVERY_WORKING_BOUND_MS },
    { end: "is done but its wake was lost", limitMs: SETTLING_GRACE_MS },
  ])("still reaches the board after a limit when the dependency $end", async ({ limitMs }) => {
    const { blockerId, resumes, cancelQueuedWake, openWorkspace, endedAgo, strandedPass, state } = await fixture({ status: "succeeded" });
    const cancelledId = await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON);
    const endSave = limitMs === SYSTEM_RECOVERY_WORKING_BOUND_MS ? await openWorkspace() : null;
    // The service call alone, without the route, sends no wake.
    await issueService(h.db).update(blockerId, { status: "done" });
    await endSave?.("failed");
    // A check just before the limit still waits, and the next one after it does not.
    await endedAgo(limitMs - 30_000);
    expect.soft(await strandedPass()).toMatchObject({ escalated: 0, skipped: 1 });
    expect.soft(await state()).toEqual(waiting);
    await endedAgo(limitMs);
    expect(await strandedPass()).toMatchObject({ escalated: 1 });
    expect(await state()).toEqual(boardHold(cancelledId));
    expect(await resumes(cancelledId)).toEqual([]);
  });

  it("does not excuse a run that failed while the dependency is open", async () => {
    const { issueId, blockerId, patch, runs, strandedPass, state } = await fixture({ status: "failed", errorCode: "setup_failed" });
    await patch(issueId, { blockedByIssueIds: [blockerId] });
    const [failed] = await runs();
    expect(await strandedPass()).toMatchObject({ escalated: 1 });
    expect(await state()).toEqual(boardHold(failed!.id));
  });
});
