import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, companyMemberships, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { attentionService } from "../services/attention.js";
import { issueService } from "../services/issues.js";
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
    }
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
