import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, companies, companyMemberships, environmentLeases, heartbeatRuns } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { recordRequiredWorkspaceRestoreFailure } from "../services/legacy-execution-recovery.js";
import { SAVED_WORK_RECOVERY_START_BOUND_MS } from "../services/recovery/assigned-work-invariant.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("the blocked task's own coverage summary", () => {
  const h = createAttentionServiceHarness();

  it("shows the blocker card as soon as a pending file save passes its start bound", async () => {
    const company = await h.seedCompany("ATN");
    const { companyId, workerId } = company;
    // The shared harness seeds an unrelated agent error. Start with an empty Inbox.
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, company.errorAgentId));
    const userId = "decision-owner";
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "admin" });
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const issueId = await h.insertIssue({ companyId, identifier: "ATN-1", title: "Recover saved files",
      status: "blocked", assigneeAgentId: workerId });
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, issueId, agentId: workerId, scopeKind: "issue",
      runtimeMode: "native", nativeIssueId: issueId, nativePhase: "terminal_failure", status: "failed",
      errorCode: "native_session_interrupted", contextSnapshot: { issueId }, finishedAt: new Date() }).returning();
    const [lease] = await h.db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: run!.id,
      provider: "daytona", providerLeaseId: randomUUID(), status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } }).returning();
    await recordRequiredWorkspaceRestoreFailure(h.db, run!, { workspaceRestoreFailure: "restore_failed" }, lease,
      { ownedBySystem: true });

    // The save covers the blocked task until its ten-minute start bound passes.
    const cushionMs = 4_000;
    const startBoundAtMs = Date.now() + cushionMs;
    const stoppedAt = new Date(startBoundAtMs - SAVED_WORK_RECOVERY_START_BOUND_MS);
    await h.db.update(heartbeatRuns).set({ createdAt: stoppedAt, finishedAt: stoppedAt })
      .where(eq(heartbeatRuns.id, run!.id));

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))),
      attentionRoutes(h.db));
    app.use(errorHandler);
    const summary = async () => (await request(app).get(`/api/companies/${companyId}/attention/summary`).expect(200)).body;

    const covered = await summary();
    expect(covered.totalCount).toBe(0);

    // Wait for the start bound itself, then read the count again.
    await new Promise((resolve) => setTimeout(resolve, Math.max(0, startBoundAtMs - Date.now()) + 100));
    expect(Date.now()).toBeGreaterThanOrEqual(startBoundAtMs);

    const overdue = await summary();
    expect(overdue.countsBySourceKind.blocker_attention).toBe(1);
    expect(overdue.totalCount).toBe(1);
  });
});
