import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { and, eq, inArray, sql } from "drizzle-orm";
import type { AnyPgColumn } from "drizzle-orm/pg-core";
import express from "express";
import request from "supertest";
import { afterEach, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, documents, executionWorkspaces, heartbeatRuns,
  issueApprovals, issueRelations, issueRequirementLinks, issueThreadInteractions, issueTreeHolds, issues, projects, recordDatabases,
  recordRequirements, records, requirements, workspaceOperations, type Db,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { currentBlockerStall, wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { shareWork } from "./helpers/shared-work.fork.js";

describeAttentionEmbeddedPostgres("cancelled blocker wake", () => {
  const h = createAttentionServiceHarness();
  const userId = "cancelled-blocker-owner";
  const wakeReason = "issue_blocker_stalled";
  let seedCount = 0;

  const processAgent = {
    adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", "console.log('cancelled-blocker-ok')"], cwd: process.cwd() },
    runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
  };

  let endShared = async () => {};
  afterEach(async () => {
    await endShared();
    endShared = async () => {};
    vi.unstubAllEnvs();
  });

  /** `shared`: this server shares its work with others through the database. */
  async function seed(shared = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") {
    await endShared();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    seedCount += 1;
    const prefix = `C${seedCount}`;
    const { companyId, workerId, reviewerId } = await h.seedCompany(prefix);
    await h.db.insert(authUsers).values({ id: userId, name: "Blocker owner", email: "blocker-owner@example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await h.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await h.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    await h.db.update(agents).set(processAgent).where(inArray(agents.id, [workerId, reviewerId]));
    const issueA = await h.insertIssue({ companyId, identifier: `${prefix}-1`, title: "Waiting task", status: "todo",
      assigneeAgentId: workerId });
    const issueB = await h.insertIssue({ companyId, identifier: `${prefix}-2`, title: "Prerequisite", status: "todo",
      assigneeAgentId: reviewerId });
    const heartbeat = heartbeatService(h.db);
    if (shared) {
      const { user, pass, host, port, database } = h.db.$client.options;
      endShared = await shareWork(h.db as unknown as Db, `postgres://${user}:${String(pass)}@${host[0]}:${port[0]}/${database}`, heartbeat);
    }
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use(errorHandler);
    const patch = async (issueId: string, body: Record<string, unknown>, expected = 200) => {
      const response = await request(app).patch(`/api/issues/${issueId}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBe(expected);
      return response.body;
    };
    const allWakes = () => h.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, workerId)));
    const stalledWakes = async () => (await allWakes()).filter((row) => row.reason === wakeReason);
    const blockerCards = async () => (await attentionService(h.db).list(companyId, { userId, view: "mine" }))
      .items.filter((item) => item.sourceKind === "blocker_attention");
    const blockedAttention = async (issueId: string) => (await issueService(h.db).list(companyId,
      { includeBlockedInboxAttention: true, includeBlockedBy: true })).find((row) => row.id === issueId) as
      { id: string; blockedInboxAttention?: Record<string, unknown> } | undefined;
    const linkBlockedBy = async (issueId: string, blockerIds: string[]) => {
      await patch(issueId, { status: "blocked", blockedByIssueIds: blockerIds });
    };
    const runs = () => h.db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId)));
    return { companyId, workerId, reviewerId, issueA, issueB, heartbeat, patch, allWakes, stalledWakes,
      blockerCards, blockedAttention, linkBlockedBy, runs };
  }

  it("cancels a blocker: one wake past the gate, no card while waiting or running, card after the run, sweeps stop retrying", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await f.patch(f.issueB, { status: "cancelled" });

    const wakes = await f.stalledWakes();
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: wakeReason });
    expect(["queued", "claimed"]).toContain(wakes[0]!.status);
    const stall = wakes[0]!.payload as Record<string, any>;
    expect(stall).toMatchObject({ stalledIssueId: f.issueB, stalledIssueStatus: "cancelled",
      stalledIssueIdentifier: expect.stringMatching(/-2$/), cancelledBlocker: { cancelledAt: expect.any(String) } });
    expect(stall.recoveryAction).toMatchObject({ kind: "blocker_cancelled" });
    const prompt = renderPaperclipWakePrompt({
      reason: wakeReason,
      issue: { id: f.issueA, identifier: "C1-1", title: "Waiting task" },
      blockerStall: stall,
    });
    expect(prompt).toContain("## Cancelled blocker");
    expect(prompt).toContain(stall.stalledIssueIdentifier);

    // While the wake is waiting no person's card is shown.
    expect(await f.blockerCards()).toEqual([]);
    expect((await f.blockedAttention(f.issueA))?.blockedInboxAttention ?? null)
      .not.toMatchObject({ reason: "blocked_by_cancelled_issue" });

    const check = await f.heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueA });
    expect(check).toMatchObject({ outcome: "ok", verdict: { kind: "ok" } });
    await f.heartbeat.reconcileResolvedDependencyWakes({ companyId: f.companyId });
    await f.heartbeat.reconcileResolvedDependencyWakes({ companyId: f.companyId });
    expect(await f.stalledWakes()).toHaveLength(1);

    await turnsOver(f);
    const runs = await f.runs();
    expect(runs.some((run) => (run.contextSnapshot as Record<string, any>)?.blockerStall?.cancelledBlocker
      && run.status === "succeeded")).toBe(true);

    // The run ended and the cancelled blocker is still listed: the card appears.
    expect((await f.blockerCards()).map((item) => [item.subject.id, item.whyNow]))
      .toContainEqual([f.issueB, expect.stringMatching(/needs human attention/i)]);
    expect((await f.blockedAttention(f.issueA))?.blockedInboxAttention).toMatchObject({
      state: "needs_attention", reason: "blocked_by_cancelled_issue",
    });

    // Removing the cancelled blocker and setting the status together reads the NEW list.
    await f.patch(f.issueA, { status: "todo", blockedByIssueIds: [] });
    expect((await issueService(h.db).getById(f.issueA))?.status).toBe("todo");
    expect((await issueService(h.db).getRelationSummaries(f.issueA)).blockedBy).toEqual([]);
  });

  it("sweep leaves a task waiting on a cancelled blocker alone and sends no refused continuation", async () => {
    const f = await seed();
    await h.db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.issueB,
      relatedIssueId: f.issueA, type: "blocks" });
    const settled = new Date(Date.now() - 120_000);
    await h.db.update(issues).set({ status: "blocked", blockedTransitionAt: settled, updatedAt: settled, createdAt: settled })
      .where(eq(issues.id, f.issueA));
    await h.db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(eq(issues.id, f.issueB));
    const sweep = assignedWorkSweep(h.db, { enqueueWakeup: f.heartbeat.wakeup });
    const suspects = await sweep.listSuspects({ companyId: f.companyId, issueIds: [f.issueA] }, null, 10);
    expect(suspects.map((row) => row.id)).toEqual([]);
    const check = await sweep.checkIssue({ companyId: f.companyId, issueId: f.issueA });
    expect(check).toMatchObject({ outcome: "ok", verdict: { kind: "ok", clause: "waiting", reason: "dependency" } });
    // Run the sweep time twice: today each pass adds a refused continuation try.
    await sweep.checkIssue({ companyId: f.companyId, issueId: f.issueA });
    await sweep.checkIssue({ companyId: f.companyId, issueId: f.issueA });
    expect(await f.allWakes()).toEqual([]);
  });

  it("keeps the open blocker holding and lets a done blocker release as today", async () => {
    const open = await seed();
    await open.linkBlockedBy(open.issueA, [open.issueB]);
    await open.heartbeat.reconcileResolvedDependencyWakes({ companyId: open.companyId });
    expect(await open.stalledWakes()).toEqual([]);
    expect((await issueService(h.db).getDependencyReadiness(open.issueA)).unresolvedBlockerIssueIds)
      .toEqual([open.issueB]);

    await open.patch(open.issueB, { status: "done" });
    await vi.waitFor(async () => {
      expect((await open.allWakes()).map((row) => row.reason)).toContain("issue_blockers_resolved");
    }, { timeout: 5_000 });
    await open.heartbeat.drainActiveRunExecutions();
  });

  it("wakes once with one cancelled and one open blocker; the open one still holds after the wake", async () => {
    const f = await seed();
    const issueC = await h.insertIssue({ companyId: f.companyId, identifier: `C${seedCount}-3`, title: "Other prerequisite",
      status: "todo", assigneeAgentId: f.reviewerId });
    await f.linkBlockedBy(f.issueA, [f.issueB, issueC]);
    await f.patch(f.issueB, { status: "cancelled" });
    expect(await f.stalledWakes()).toHaveLength(1);
    expect((await issueService(h.db).getDependencyReadiness(f.issueA)).unresolvedBlockerIssueIds)
      .toEqual(expect.arrayContaining([f.issueB, issueC]));
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerId);
    await f.heartbeat.drainActiveRunExecutions();
    await f.heartbeat.reconcileResolvedDependencyWakes({ companyId: f.companyId });
    expect(await f.stalledWakes()).toHaveLength(1);
    expect((await issueService(h.db).getDependencyReadiness(f.issueA)).unresolvedBlockerIssueIds)
      .toContain(issueC);
    // Removing only the cancelled blocker cannot restart A while the open one remains.
    await f.patch(f.issueA, { status: "todo", blockedByIssueIds: [issueC] });
    const readiness = await issueService(h.db).getDependencyReadiness(f.issueA);
    expect(readiness.isDependencyReady).toBe(false);
    expect(readiness.unresolvedBlockerIssueIds).toEqual([issueC]);
  });

  it("sends no wake when the blocker is reopened before the wake runs", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    // Occupy the agent so the cancellation wake is queued, not started yet.
    const busyRunId = randomUUID();
    const startedAt = new Date();
    await h.db.insert(heartbeatRuns).values({ id: busyRunId, companyId: f.companyId, agentId: f.workerId,
      issueId: f.issueA, status: "running", runtimeMode: "legacy", invocationSource: "assignment",
      contextSnapshot: { issueId: f.issueA }, startedAt });
    await f.patch(f.issueB, { status: "cancelled" });
    expect(await f.stalledWakes()).toHaveLength(1);
    // The wake is still queued (the agent is busy): the person's card stays hidden.
    expect(await f.blockerCards()).toEqual([]);
    await f.patch(f.issueB, { status: "todo" });
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, busyRunId));
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerId);
    await f.heartbeat.drainActiveRunExecutions();
    const runs = await f.runs();
    const delivered = runs.filter((run) => ["running", "succeeded", "failed"].includes(run.status)
      && (run.contextSnapshot as Record<string, any>)?.blockerStall?.cancelledBlocker);
    expect(delivered).toEqual([]);
  });

  it("sends no wake past a person's hold, pending card or approval", async () => {
    for (const kind of ["hold", "interaction", "approval"] as const) {
      const f = await seed();
      await f.linkBlockedBy(f.issueA, [f.issueB]);
      if (kind === "hold") {
        await h.db.insert(issueTreeHolds).values({ companyId: f.companyId, rootIssueId: f.issueA,
          mode: "pause", status: "active", reason: "A person holds this work", createdByActorType: "user",
          createdByUserId: userId });
      } else if (kind === "interaction") {
        await h.db.insert(issueThreadInteractions).values({ companyId: f.companyId,
          issueId: f.issueA, kind: "request_confirmation", status: "pending",
          payload: { version: 1, prompt: "Approve?" } });
      } else {
        const approvalId = randomUUID();
        await h.db.insert(approvals).values({ id: approvalId, companyId: f.companyId, type: "request_confirmation",
          status: "pending", payload: {}, requestedByUserId: userId });
        await h.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueA, approvalId });
      }
      await f.patch(f.issueB, { status: "cancelled" });
      expect(await f.stalledWakes(), kind).toEqual([]);
    }
  });

  it("shows the card at once to an unassigned waiting task", async () => {
    const f = await seed();
    const unassignedId = await h.insertIssue({ companyId: f.companyId, identifier: `U${seedCount}`,
      title: "Waiting without an agent", status: "todo" });
    await f.patch(unassignedId, { status: "blocked", blockedByIssueIds: [f.issueB] });
    await f.patch(f.issueB, { status: "cancelled" });
    expect(await f.stalledWakes()).toEqual([]);
    expect((await f.blockerCards()).map((item) => [item.subject.id, item.whyNow]))
      .toContainEqual([f.issueB, expect.stringMatching(/needs human attention/i)]);
    expect((await f.blockedAttention(unassignedId))?.blockedInboxAttention).toMatchObject({
      state: "needs_attention", reason: "blocked_by_cancelled_issue",
    });
  });

  it("shows the card at once when the waiting task's agent is paused, and tells the agent once it is back", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await h.db.update(agents).set({ status: "paused", pauseReason: "manual" }).where(eq(agents.id, f.workerId));
    await f.patch(f.issueB, { status: "cancelled" });
    expect(await f.runs()).toEqual([]);
    expect((await f.blockerCards()).map((item) => [item.subject.id, item.whyNow]))
      .toContainEqual([f.issueB, expect.stringMatching(/needs human attention/i)]);
    await h.db.update(agents).set({ status: "idle", pauseReason: null }).where(eq(agents.id, f.workerId));
    await later(f, 30);
    await sweep(f);
    expect(told(await f.runs()).map((run) => run.status)).toEqual(["succeeded"]);
  }, 60_000);

  /** The waiter's turns that were told about a cancelled blocker. */
  const told = (runs: (typeof heartbeatRuns.$inferSelect)[]) => runs.filter((run) =>
    (run.contextSnapshot as Record<string, any>)?.blockerStall?.cancelledBlocker);
  /** Everything the server repeats by itself, for the waiting task and for the company. */
  async function sweep(f: Awaited<ReturnType<typeof seed>>) {
    await f.heartbeat.reconcileResolvedDependencyWakes({ companyId: f.companyId });
    await f.heartbeat.reconcileResolvedDependencyWakes({ companyId: f.companyId, issueId: f.issueA });
    await turnsOver(f);
  }
  /** Everything that waits for the agent has had its turn. */
  async function turnsOver(f: Awaited<ReturnType<typeof seed>>) {
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerId);
    await f.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await f.runs()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 30_000 }).toBe(0);
    await f.heartbeat.drainActiveRunExecutions();
  }
  async function later(f: Awaited<ReturnType<typeof seed>>, minutes: number) {
    const back = (column: AnyPgColumn) => sql`${column} - ${sql.raw(`interval '${minutes} minutes'`)}`;
    await h.db.update(agentWakeupRequests).set({ requestedAt: back(agentWakeupRequests.requestedAt) })
      .where(eq(agentWakeupRequests.companyId, f.companyId));
    await h.db.update(heartbeatRuns).set({ createdAt: back(heartbeatRuns.createdAt), finishedAt: back(heartbeatRuns.finishedAt) })
      .where(eq(heartbeatRuns.companyId, f.companyId));
  }

  it("tells one cancellation once, also when its first request gave way to another run, and a second cancellation again", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await f.patch(f.issueB, { status: "cancelled" });
    await sweep(f);
    expect(told(await f.runs()).map((run) => run.status)).toEqual(["succeeded"]);
    await sweep(f);
    // As after a wait for a busy workspace: the request is cancelled, and a run without its key did the work.
    await h.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.id, (await f.stalledWakes())[0]!.id));
    await sweep(f);
    await later(f, 30);
    await sweep(f);
    expect(told(await f.runs())).toHaveLength(1);

    await f.patch(f.issueB, { status: "todo" });
    await f.patch(f.issueB, { status: "cancelled" });
    await sweep(f);
    await sweep(f);
    expect(told(await f.runs()).map((run) => run.status)).toEqual(["succeeded", "succeeded"]);
  }, 60_000);

  // A repeated "cancelled" moves the time of the cancellation, because it closes the task for what was asked since. It is no new cancellation.
  it.each(["is cancelled a second time after the turn", "is cancelled a second time before the turn", "gets another agent"] as const)(
    "tells a cancellation once although the cancelled task %s, and shows the card as before", async when => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await f.patch(f.issueB, { status: "cancelled" });
    if (when.endsWith("before the turn")) await f.patch(f.issueB, { status: "cancelled" });
    await sweep(f);
    if (when.endsWith("after the turn")) await f.patch(f.issueB, { status: "cancelled" });
    if (when === "gets another agent") await f.patch(f.issueB, { assigneeAgentId: f.workerId });
    await sweep(f);
    await later(f, 30);
    await sweep(f);
    expect(told(await f.runs()).map((run) => run.status)).toEqual(["succeeded"]);
    expect((await f.blockerCards()).map((item) => item.subject.id)).toContain(f.issueB);

    await f.patch(f.issueB, { status: "todo" });
    await f.patch(f.issueB, { status: "cancelled" });
    await sweep(f);
    expect(told(await f.runs()).map((run) => run.status)).toEqual(["succeeded", "succeeded"]);
  }, 60_000);

  /** The agent has no hand free: what it is told waits until it does. */
  async function busy(f: Awaited<ReturnType<typeof seed>>) {
    const id = randomUUID();
    await h.db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.workerId, issueId: f.issueA, status: "running", runtimeMode: "legacy",
      invocationSource: "assignment", contextSnapshot: { issueId: f.issueA }, startedAt: new Date() });
    return () => h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
  }
  /** "Cancelled" is sent again, or the cancelled task is given to the other agent. */
  async function meddle(f: Awaited<ReturnType<typeof seed>>, steps: readonly ("again" | "other agent")[]) {
    for (const step of steps) {
      const { assigneeAgentId } = (await issueService(h.db).getById(f.issueB))!;
      await f.patch(f.issueB, step === "again" ? { status: "cancelled" } : { assigneeAgentId: assigneeAgentId === f.workerId ? f.reviewerId : f.workerId });
    }
  }

  it.each([false, true].flatMap(shared => (["after", "before"] as const).flatMap(when => ([["again", "other agent"], ["other agent", "again"],
    ["again", "other agent", "again", "other agent"]] as const).map(steps => ({ shared, when, steps, names: steps.join(", ") })))))(
    "tells one cancellation once, however it goes on $when the turn: $names; work shared with other servers: $shared", async ({ shared, when, steps }) => {
    const f = await seed(shared);
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    const free = when === "before" ? await busy(f) : null;
    await f.patch(f.issueB, { status: "cancelled" });
    if (when === "after") await sweep(f);
    await meddle(f, steps);
    await free?.();
    await sweep(f);
    await meddle(f, steps);
    await later(f, 30);
    await sweep(f);
    expect(told(await f.runs()).map(run => run.status)).toEqual(["succeeded"]);
    expect((await f.blockerCards()).map(item => item.subject.id)).toContain(f.issueB);

    // Opened and cancelled again, it is a new one.
    await f.patch(f.issueB, { status: "todo" });
    await f.patch(f.issueB, { status: "cancelled" });
    await sweep(f);
    await meddle(f, steps);
    await sweep(f);
    expect(told(await f.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
  }, 60_000);

  it.each([false, true].flatMap(shared => ([["other agent"], ["again"], ["again", "other agent"], ["opened and cancelled"]] as const).map(steps => ({ shared, steps, names: steps.join(", ") }))))(
    "tells one cancellation once when a sweep that began before is late: $names; work shared with other servers: $shared", async ({ shared, steps }) => {
    const f = await seed(shared);
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    // While its agent is paused nobody is told. Then a sweep finds the cancellation and is held just before it asks for the turn.
    await h.db.update(agents).set({ status: "paused", pauseReason: "manual" }).where(eq(agents.id, f.workerId));
    await f.patch(f.issueB, { status: "cancelled" });
    await h.db.update(agents).set({ status: "idle", pauseReason: null }).where(eq(agents.id, f.workerId));
    const found = Promise.withResolvers<void>(), go = Promise.withResolvers<void>();
    const late = wakeWaitersOfStalledIssues(h.db as unknown as Db, async (agentId, wake) => { found.resolve(); await go.promise; return f.heartbeat.wakeup(agentId, wake); },
      { companyId: f.companyId, cancelledBlockerId: f.issueB });
    try {
      await found.promise;
      if (steps[0] === "opened and cancelled") for (const status of ["todo", "cancelled"]) await f.patch(f.issueB, { status });
      else await meddle(f, steps as readonly ("again" | "other agent")[]);
      await sweep(f);
      expect(told(await f.runs()).map(run => run.status)).toEqual(["succeeded"]);
    } finally { go.resolve(); await late; }
    await sweep(f);
    expect(told(await f.runs()).map(run => run.status)).toEqual(["succeeded"]);
  }, 60_000);

  it.each([false, true])("counts the failed turns of one cancellation together, however it goes on between them; work shared with other servers: %s", async shared => {
    const f = await seed(shared);
    await h.db.update(agents).set({ adapterConfig: { ...processAgent.adapterConfig, args: ["-e", "process.exit(1)"] } }).where(eq(agents.id, f.workerId));
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await f.patch(f.issueB, { status: "cancelled" });
    const failed = async () => { await sweep(f); await meddle(f, ["again", "other agent"]); await sweep(f); return told(await f.runs()).length; };
    expect(await failed()).toBe(1);
    await later(f, 30);
    expect(await failed()).toBe(2);
    await later(f, 60);
    expect(await failed()).toBe(3);
    await later(f, 6 * 60);
    expect(await failed()).toBe(3);
  }, 60_000);

  it("checks a waiting notice again when it is delivered", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    const free = await busy(f);
    await f.patch(f.issueB, { status: "cancelled" });
    const [wake] = await f.stalledWakes();
    const delivered = async () => {
      const blockerStall = await currentBlockerStall(h.db as unknown as Db, f.companyId, f.issueA, f.workerId, wake!.payload);
      return blockerStall ? renderPaperclipWakePrompt({ reason: wakeReason, issue: { id: f.issueA, title: "Waiting task" }, blockerStall }) : null;
    };
    // Given away and back: whoever has the task may read it.
    await meddle(f, ["again", "other agent", "other agent"]);
    expect(await delivered()).toMatch(new RegExp(`## Cancelled blocker[^]*C${seedCount}-2 Prerequisite`));
    await h.db.update(issues).set({ visibility: "private", responsibleUserId: userId, createdByUserId: userId }).where(eq(issues.id, f.issueB));
    const prompt = await delivered();
    expect(prompt).toContain("## Cancelled blocker");
    for (const named of ["Prerequisite", `C${seedCount}-2`]) expect(prompt).not.toContain(named);
    await h.db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, f.issueA));
    expect(await delivered(), "no longer on the list").toBeNull();
    await free();
    await turnsOver(f);
  }, 60_000);

  it("spaces failed turns out and stops after three", async () => {
    const f = await seed();
    await h.db.update(agents).set({ adapterConfig: { ...processAgent.adapterConfig, args: ["-e", "process.exit(1)"] } })
      .where(eq(agents.id, f.workerId));
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await f.patch(f.issueB, { status: "cancelled" });
    const failed = async () => { await sweep(f); await sweep(f); return told(await f.runs()).length; };
    expect(await failed()).toBe(1);
    await later(f, 11);
    expect(await failed(), "ten minutes after the first").toBe(2);
    await later(f, 11);
    expect(await failed(), "ten minutes after the second").toBe(2);
    await later(f, 11);
    expect(await failed(), "twenty minutes after the second").toBe(3);
    await later(f, 6 * 60);
    expect(await failed(), "hours later").toBe(3);
    expect((await f.blockedAttention(f.issueA))?.blockedInboxAttention).toMatchObject({ reason: "blocked_by_cancelled_issue" });
  }, 60_000);

  it("does not name a private blocker to an agent that may not read it", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    await h.db.update(issues).set({ visibility: "private", responsibleUserId: userId, createdByUserId: userId }).where(eq(issues.id, f.issueB));
    await f.patch(f.issueB, { status: "cancelled" });
    const [wake] = await f.stalledWakes();
    const prompt = renderPaperclipWakePrompt({ reason: wakeReason, issue: { id: f.issueA, title: "Waiting task" },
      blockerStall: (wake!.payload as Record<string, unknown>) });
    expect(prompt).toContain("## Cancelled blocker");
    for (const secret of ["Prerequisite", `C${seedCount}-2`]) {
      expect(JSON.stringify(wake!.payload)).not.toContain(secret);
      expect(prompt).not.toContain(secret);
    }
    const activity = await h.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueA), eq(activityLog.action, "issue.blocker_cancelled_wake")));
    expect(activity).toHaveLength(1);
    expect(JSON.stringify(activity[0]!.details)).not.toContain(`C${seedCount}-2`);
    await turnsOver(f);
  });

  it("reaches the waiters of every cancelled blocker, a few at a time, and leaves cancellations of days ago alone", async () => {
    const f = await seed();
    const waiters: string[] = [];
    let old = "";
    for (let n = 0; n < 4; n += 1) {
      const blocker = await h.insertIssue({ companyId: f.companyId, identifier: `P${seedCount}-${n}`, title: "Page", status: "todo" });
      const waiter = await h.insertIssue({ companyId: f.companyId, identifier: `W${seedCount}-${n}`, title: "Waiter", status: "blocked", assigneeAgentId: f.workerId });
      await h.db.insert(issueRelations).values({ companyId: f.companyId, issueId: blocker, relatedIssueId: waiter, type: "blocks" });
      await h.db.update(issues).set({ status: "cancelled", cancelledAt: new Date(Date.now() - (n === 3 ? 3 * 24 * 60 * 60_000 : 60_000)) }).where(eq(issues.id, blocker));
      if (n === 3) old = waiter; else waiters.push(waiter);
    }
    const asked: string[] = [];
    // Nobody takes a wake, so none of them leaves the list.
    for (let pass = 0; pass < 6; pass += 1) await wakeWaitersOfStalledIssues(h.db, async (_agent, wake) => { asked.push(String(wake.payload.issueId)); return null; },
      { companyId: f.companyId, maxStalls: 1 });
    expect(new Set(asked)).toEqual(new Set(waiters));
    expect(asked).not.toContain(old);
  });

  it("judges a new blocker list like the stored one: a blocker still saving its workspace and an unmet requirement count", async () => {
    const f = await seed();
    await f.linkBlockedBy(f.issueA, [f.issueB]);
    const [project] = await h.db.insert(projects).values({ companyId: f.companyId, name: "Shared work" }).returning();
    const [workspace] = await h.db.insert(executionWorkspaces).values({ companyId: f.companyId, projectId: project!.id, name: "Prerequisite",
      mode: "isolated_workspace", strategyType: "git_worktree", status: "active" }).returning();
    const saving = await h.insertIssue({ companyId: f.companyId, identifier: `S${seedCount}`, title: "Done, not saved yet", status: "todo" });
    await h.db.update(issues).set({ status: "done", completedAt: new Date(), executionWorkspaceId: workspace!.id }).where(eq(issues.id, saving));
    await h.db.insert(workspaceOperations).values({ companyId: f.companyId, executionWorkspaceId: workspace!.id, issueId: saving,
      phase: "worktree_prepare", status: "succeeded", startedAt: new Date(Date.now() - 60_000) });
    const readiness = (proposed: string[]) => issueService(h.db).getDependencyReadiness(f.issueA, undefined, { proposedBlockerIssueIds: proposed });
    expect(await readiness([saving])).toMatchObject({ isDependencyReady: false, pendingFinalizeBlockerIssueIds: [saving] });
    const resume = (blockedByIssueIds: string[]) => f.patch(f.issueA, { resume: true, comment: "Go on.", blockedByIssueIds }, 409);
    expect((await resume([saving])).error).toBe("Issue follow-up blocked by unresolved blockers");
    expect(await readiness([])).toMatchObject({ isDependencyReady: true });

    const [database] = await h.db.insert(recordDatabases).values({ companyId: f.companyId, path: "releases", name: "Releases",
      singularName: "Release", accessMode: "company_open", createdByUserId: userId }).returning();
    const [doc] = await h.db.insert(documents).values({ companyId: f.companyId, title: "Delivery", format: "markdown", latestBody: "" }).returning();
    const [record] = await h.db.insert(records).values({ companyId: f.companyId, databaseId: database!.id, documentId: doc!.id,
      title: "Delivery", position: 0, values: {} }).returning();
    const [requirement] = await h.db.insert(requirements).values({ companyId: f.companyId, key: "approved", title: "Approved",
      kind: "state", ownerDatabaseId: database!.id, predicate: { kind: "record", recordId: "self", cel: 'title == "Approved"' } }).returning();
    const [binding] = await h.db.insert(recordRequirements).values({ companyId: f.companyId, recordId: record!.id,
      requirementId: requirement!.id, cachedOutcome: "unmet" }).returning();
    await h.db.insert(issueRequirementLinks).values({ companyId: f.companyId, issueId: f.issueA, recordRequirementId: binding!.id, role: "blocked_by" });
    expect(await readiness([])).toMatchObject({ isDependencyReady: false, unresolvedBlockerCount: 1 });
    expect((await resume([])).error).toBe("Issue follow-up blocked by unresolved blockers");
  });
});
