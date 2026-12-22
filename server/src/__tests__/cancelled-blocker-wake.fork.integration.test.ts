import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { and, eq, inArray } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, heartbeatRuns,
  issueApprovals, issueRelations, issueThreadInteractions, issueTreeHolds, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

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

  async function seed() {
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

    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerId);
    await f.heartbeat.drainActiveRunExecutions();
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
});
