import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  companies,
  companyMemberships,
  environmentLeases,
  heartbeatRuns,
  issueRecoveryActions,
  issueRelations,
  issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { BLOCKER_ATTENTION_MAX_NODES, issueService } from "../services/issues.js";
import { recordRequiredWorkspaceRestoreFailure } from "../services/legacy-execution-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("blocked task coverage at the blocker graph budget", () => {
  const h = createAttentionServiceHarness();

  async function inbox(fillerCount: number, withDependency: boolean) {
    const { companyId, workerId, reviewerId, errorAgentId } = await h.seedCompany("BUD");
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    const userId = "decision-owner";
    await h.db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "admin",
    });
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));

    const fillerIds = Array.from({ length: fillerCount }, () => randomUUID());
    await h.db.insert(issues).values(fillerIds.map((id, index) => ({
      id,
      companyId,
      identifier: `BUD-${index + 1}`,
      title: `Blocked root ${index + 1}`,
      status: "blocked",
      priority: "medium",
      originKind: "manual",
      originFingerprint: "default",
      visibility: "open",
    })));
    // Live work keeps these roots covered so they fill the node budget without
    // adding attention cards of their own.
    await h.db.insert(agentWakeupRequests).values(fillerIds.map((issueId) => ({
      companyId,
      agentId: workerId,
      source: "automation",
      reason: "issue_commented",
      status: "queued",
      payload: { issueId },
    })));

    const taskId = await h.insertIssue({
      companyId,
      identifier: `BUD-${BLOCKER_ATTENTION_MAX_NODES}`,
      title: "Waiting on saved files",
      status: "blocked",
      assigneeAgentId: workerId,
    });
    const [run] = await h.db.insert(heartbeatRuns).values({
      companyId,
      issueId: taskId,
      agentId: workerId,
      scopeKind: "issue",
      runtimeMode: "native",
      nativeIssueId: taskId,
      nativePhase: "terminal_failure",
      status: "failed",
      errorCode: "native_session_interrupted",
      contextSnapshot: { issueId: taskId },
      finishedAt: new Date(),
    }).returning();
    const [lease] = await h.db.insert(environmentLeases).values({
      companyId,
      issueId: taskId,
      heartbeatRunId: run!.id,
      provider: "daytona",
      providerLeaseId: randomUUID(),
      status: "active",
      leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" },
    }).returning();
    await recordRequiredWorkspaceRestoreFailure(
      h.db,
      run!,
      { workspaceRestoreFailure: "restore_failed" },
      lease,
      { ownedBySystem: true },
    );
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, taskId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "system" });
    expect(readSystemRecovery(hold!.evidence)).toMatchObject({ state: "scheduled", sourceRunId: run!.id });

    let dependencyId: string | null = null;
    if (withDependency) {
      dependencyId = await h.insertIssue({
        companyId,
        identifier: `BUD-${BLOCKER_ATTENTION_MAX_NODES + 1}`,
        title: "Cancelled dependency",
        status: "backlog",
        assigneeAgentId: reviewerId,
      });
      await h.db.insert(issueRelations).values({ companyId, issueId: dependencyId, relatedIssueId: taskId, type: "blocks" });
      await h.db.update(issues).set({
        status: "blocked",
        blockedTransitionAt: new Date(),
        unblockDescriptor: { owner: { agentId: reviewerId }, action: "Finish the dependency" },
      }).where(eq(issues.id, taskId));
      await issueService(h.db).update(dependencyId, { status: "cancelled" });
    }

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board",
        source: "session",
        userId,
        companyIds: [companyId],
        isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }],
      };
      next();
    });
    app.use(
      "/api",
      issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))),
      attentionRoutes(h.db),
    );
    app.use(errorHandler);
    const api = `/api/companies/${companyId}`;

    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    const blockers = mine.items.filter((item: { sourceKind: string }) => item.sourceKind === "blocker_attention");
    const summary = (await request(app).get(`${api}/attention/summary`).expect(200)).body;
    return { taskId, dependencyId, blockers, summary };
  }

  it("a file save does not cover a task whose edges were cut off by the budget", async () => {
    const { taskId, dependencyId, blockers, summary } = await inbox(BLOCKER_ATTENTION_MAX_NODES - 1, true);
    expect.soft(summary.totalCount).toBe(1);
    expect(blockers).toHaveLength(1);
    expect([taskId, dependencyId]).toContain(blockers[0].subject.id);
  }, 120_000);

  it("one free node lets the reader show the cancelled dependency itself", async () => {
    const { dependencyId, blockers, summary } = await inbox(BLOCKER_ATTENTION_MAX_NODES - 2, true);
    expect(blockers).toMatchObject([{ subject: { id: dependencyId } }]);
    expect(summary.totalCount).toBe(1);
  }, 120_000);

  it("one free node lets the reader confirm a save is the task's only wait", async () => {
    const { blockers, summary } = await inbox(BLOCKER_ATTENTION_MAX_NODES - 2, false);
    expect(blockers).toEqual([]);
    expect(summary.totalCount).toBe(0);
  }, 120_000);
});
