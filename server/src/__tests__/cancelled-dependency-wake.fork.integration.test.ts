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

  async function fixture(workingRun: { status: "succeeded" | "failed"; errorCode?: string } | null, status: "in_progress" | "todo" = "in_progress") {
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
    const issueId = await h.insertIssue({ companyId, identifier: "DGC-1", title: "Waiting task", status, assigneeAgentId: agentId });
    const blockerId = await h.insertIssue({ companyId, identifier: "DGC-2", title: "Prerequisite", status: "todo" });
    const startedAt = new Date(Date.now() - 600_000);
    if (workingRun) await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", runtimeMode: "native",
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
      expect((await issueService(h.db).getById(issueId))?.status).toBe(status);
      return wake!.id;
    };
    const strandedPass = () => heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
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
    /** The regular check, again and again. What a check plans comes due before the next one. */
    const checks = async (count: number) => {
      for (let pass = 0; pass < count; pass += 1) {
        await strandedPass();
        await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 600_000));
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
      }
    };
    const olderBy = async (ms: number) => {
      const shift = (at: Date | null) => at && new Date(at.getTime() - ms);
      for (const run of await runs()) await h.db.update(heartbeatRuns).set({ createdAt: shift(run.createdAt)!, startedAt: shift(run.startedAt),
        finishedAt: shift(run.finishedAt) }).where(eq(heartbeatRuns.id, run.id));
    };
    /** The agent's turns, without the follow-ups it gets because it reports nothing. */
    const turns = async () => (await runs()).filter(run => run.stdoutExcerpt?.includes("task-turn") &&
      run.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    /** Finish a dependency without the route, so that no wake comes, and let the time for that wake run out. */
    const doneWithoutWake = async () => {
      await issueService(h.db).update(blockerId, { status: "done" });
      await endedAgo(SETTLING_GRACE_MS);
    };
    const endedAgo = (ms: number) => h.db.update(issues).set({ completedAt: new Date(Date.now() - ms) }).where(eq(issues.id, blockerId));
    return { companyId, agentId, issueId, blockerId, heartbeat, patch, runs, resumes, cancelQueuedWake, openWorkspace, endedAgo, strandedPass, state,
      checks, olderBy, turns, doneWithoutWake };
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
      const { companyId, blockerId, patch, resumes, cancelQueuedWake, openWorkspace, endedAgo, strandedPass, state } = await fixture({ status: "succeeded" });
      const otherId = await h.insertIssue({ companyId, identifier: "DGC-3", title: "Other prerequisite", status: "todo" });
      const endSave = await openWorkspace();
      const cancelledId = await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON, [otherId]);
      if (end === "was cancelled") await patch(blockerId, { status: "cancelled" });
      else {
        await patch(blockerId, { status: "done" });
        await endSave("failed");
        await endedAgo(SYSTEM_RECOVERY_WORKING_BOUND_MS);
      }
      expect(await strandedPass()).toMatchObject({ escalated: 1 });
      expect(await state()).toEqual(boardHold(cancelledId));
      expect(await resumes(cancelledId)).toEqual([]);
    });

  it("still reaches the board at once when the dependency is cancelled", async () => {
    const { blockerId, patch, resumes, cancelQueuedWake, strandedPass, state } = await fixture({ status: "succeeded" });
    const cancelledId = await cancelQueuedWake(ISSUE_BLOCKERS_RESOLVED_WAKE_REASON);
    await patch(blockerId, { status: "cancelled" });
    expect(await strandedPass()).toMatchObject({ escalated: 1 });
    expect(await state()).toEqual(boardHold(cancelledId));
    expect(await resumes(cancelledId)).toEqual([]);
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

  // The same on a task that is still to do: its cancelled start did not fail either, so no retry is spent on it.
  const DAY_AND_HOUR_MS = 25 * 3_600_000;
  const toDo = { status: "todo", cards: [], holds: [] };
  const oneStart = [{ status: "succeeded" }];

  it("on a task to do stays a wait, however often it is checked", async () => {
    const { runs, cancelQueuedWake, checks, state } = await fixture(null, "todo");
    const cancelledId = await cancelQueuedWake("issue_assigned");
    await checks(4);
    expect.soft((await runs()).map(run => run.id)).toEqual([cancelledId]);
    expect(await state()).toEqual(toDo);
  });

  it("on a task to do stays a wait a day later, and the finished dependency then starts the task once", async () => {
    const { blockerId, patch, cancelQueuedWake, checks, olderBy, turns, state } = await fixture(null, "todo");
    await cancelQueuedWake("issue_assigned");
    await checks(4);
    await olderBy(DAY_AND_HOUR_MS);
    await checks(1);
    expect.soft(await state()).toEqual(toDo);

    await patch(blockerId, { status: "done" });
    await expect.poll(async () => (await turns()).length, { timeout: 20_000 }).toBe(1);
    await checks(2);
    expect(await turns()).toMatchObject(oneStart);
  });

  it("on a task to do is caught by the check when the finished dependency's wake was lost", async () => {
    const { cancelQueuedWake, checks, turns, doneWithoutWake } = await fixture(null, "todo");
    await cancelQueuedWake("issue_assigned");
    await checks(4);
    await doneWithoutWake();
    await checks(2);
    expect(await turns()).toMatchObject(oneStart);
  });

  it("on a task to do starts the task once after a late save, with two servers at the same time", async () => {
    const { blockerId, cancelQueuedWake, openWorkspace, endedAgo, strandedPass, checks, turns } = await fixture(null, "todo");
    const endSave = await openWorkspace();
    await cancelQueuedWake("issue_assigned");
    await checks(4);
    // The route sends no wake while the workspace is saved. The service call alone leaves out its late look.
    await issueService(h.db).update(blockerId, { status: "done" });
    await checks(1);
    await endSave("succeeded", 2);
    expect.soft(await turns()).toEqual([]);
    await endedAgo(SETTLING_GRACE_MS);
    await Promise.all([strandedPass(), strandedPass()]);
    await checks(2);
    expect(await turns()).toMatchObject(oneStart);
  });

  it.each(["was cancelled", "is done but its workspace save failed"])(
    "on a task to do still reaches the board when the dependency %s", async end => {
      const { blockerId, patch, runs, cancelQueuedWake, openWorkspace, endedAgo, checks, olderBy, turns, state } = await fixture(null, "todo");
      const endSave = await openWorkspace();
      await cancelQueuedWake("issue_assigned");
      if (end === "was cancelled") await patch(blockerId, { status: "cancelled" });
      else {
        await patch(blockerId, { status: "done" });
        await endSave("failed");
        await endedAgo(SYSTEM_RECOVERY_WORKING_BOUND_MS);
      }
      await checks(4);
      await olderBy(DAY_AND_HOUR_MS);
      await checks(1);
      expect(await state()).toEqual(boardHold((await runs()).at(-1)!.id));
      expect(await turns()).toEqual([]);
    });

  it("on a task to do is a wait after both retries were spent on it, and the finished dependency starts the task once", async () => {
    const { blockerId, heartbeat, patch, runs, cancelQueuedWake, checks, olderBy, turns, state } = await fixture(null, "todo");
    await cancelQueuedWake("issue_assigned");
    for (let retry = 0; retry < 2; retry += 1) {
      await heartbeat.scheduleBoundedRetry((await runs()).at(-1)!.id);
      await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 600_000));
    }
    expect(await runs()).toMatchObject([0, 1, 2].map(scheduledRetryAttempt => ({ scheduledRetryAttempt, status: "cancelled",
      errorCode: "issue_dependencies_blocked" })));
    await checks(2);
    await olderBy(DAY_AND_HOUR_MS);
    await checks(2);
    expect.soft(await runs()).toHaveLength(3);
    expect.soft(await state()).toEqual(toDo);

    await patch(blockerId, { status: "done" });
    await expect.poll(async () => (await turns()).length, { timeout: 20_000 }).toBe(1);
    await checks(2);
    expect(await turns()).toMatchObject(oneStart);
  });

  it("on a task to do waits for the last of two dependencies and then starts the task once", async () => {
    const { companyId, blockerId, patch, runs, cancelQueuedWake, checks, turns, state } = await fixture(null, "todo");
    const otherId = await h.insertIssue({ companyId, identifier: "DGC-3", title: "Other prerequisite", status: "todo" });
    const cancelledId = await cancelQueuedWake("issue_assigned", [otherId]);
    await patch(blockerId, { status: "done" });
    await checks(4);
    expect.soft((await runs()).map(run => run.id)).toEqual([cancelledId]);
    expect.soft(await state()).toEqual(toDo);

    await patch(otherId, { status: "done" });
    await expect.poll(async () => (await turns()).length, { timeout: 20_000 }).toBe(1);
    await checks(2);
    expect(await turns()).toMatchObject(oneStart);
  });

  it.each(["a person stopped its working run", "a person holds it", "the board holds it"])(
    "on a task to do does not start the task after a lost wake when %s", async why => {
      const { companyId, issueId, heartbeat, runs, cancelQueuedWake, checks, olderBy, turns, doneWithoutWake, state } = await fixture({ status: "succeeded" }, "todo");
      const [working] = await runs();
      await cancelQueuedWake("issue_status_changed");
      const hold = { kind: "active_run_watchdog", status: "active" };
      if (why === "a person stopped its working run") {
        // As the Stop route records it, on a run that still worked when the wake was cancelled.
        await h.db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date(),
          resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } }).where(eq(heartbeatRuns.id, working!.id));
      } else {
        await h.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, ...hold, cause: "provider_crash",
          ...(why === "a person holds it" ? { ownerType: "user", ownerUserId: userId } : { ownerType: "board" }),
          fingerprint: "crash", nextAction: "Check the stopped run." });
      }
      await checks(4);
      await olderBy(600_000);
      await doneWithoutWake();
      // The assigned-work check comes due at the same moment and can be first. It has its own rule for a hold of the board.
      if (why !== "the board holds it") await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
      await checks(2);
      expect.soft(await turns()).toEqual([]);
      await olderBy(DAY_AND_HOUR_MS);
      await checks(1);
      expect(await turns()).toEqual([]);
      // A person has it: the stopped task by a new card, the held one by its hold.
      expect(await state()).toMatchObject(why === "a person stopped its working run" ? boardHold((await runs()).at(-1)!.id)
        : { cards: [{ kind: "recovery_action" }], holds: [hold] });
    });

  it.each(["setup_failed", "adapter_failed"])("does not excuse a start of a task to do that failed with %s while the dependency is open", async errorCode => {
    const { companyId, agentId, issueId, blockerId, patch, runs, checks, turns, state } = await fixture(null, "todo");
    const startedAt = new Date(Date.now() - 600_000);
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", status: "failed", errorCode, createdAt: startedAt,
      startedAt, finishedAt: new Date(Date.now() - 300_000), contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    await patch(issueId, { blockedByIssueIds: [blockerId] });
    await checks(1);
    expect(await state()).toMatchObject({ cards: [{ kind: "recovery_action" }], holds: [{ owner: "board", status: "active" }] });
    expect(await runs()).toHaveLength(1);
    expect(await turns()).toEqual([]);
  });
});
