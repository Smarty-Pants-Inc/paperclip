import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issueRecoveryActions,
  issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { NATIVE_TERMINAL_HOLD_CAUSE } from "../services/native-runtime/native-terminal-hold.js";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a blocked task waiting for a person's answer", () => {
  const h = createAttentionServiceHarness();

  async function setup(question: boolean, adopted: boolean, policy: "wake_assignee" | "wake_assignee_on_accept" = "wake_assignee") {
    const { db } = h;
    const { companyId, workerId, reviewerId, errorAgentId } = await h.seedCompany();
    const userId = randomUUID();
    await db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "admin" });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const issueId = await h.insertIssue({ companyId, identifier: "ATN-1", title: "Choose a report",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: userId });
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId, scopeKind: "issue",
      runtimeMode: "native", nativeIssueId: issueId, status: "running", startedAt: new Date(), contextSnapshot: { issueId } }).returning();
    const runId = run!.id;
    const ask = question ? await issueThreadInteractionService(db).create({ companyId, id: issueId }, {
      kind: "ask_user_questions", sourceRunId: runId, continuationPolicy: policy, addresseeUserId: userId,
      payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?", selectionMode: "single",
        options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
    }, { agentId: workerId, runId }) : null;
    if (question) expect(ask).toMatchObject({ status: "pending", continuationPolicy: policy });
    await db.update(heartbeatRuns).set({ status: "failed", nativePhase: "terminal_failure",
      errorCode: "native_session_interrupted", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    if (adopted) {
      const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
        kind: "active_run_watchdog", cause: NATIVE_TERMINAL_HOLD_CAUSE, ownerType: "system",
        fingerprint: `native-terminal:${runId}`, nextAction: "Recover workspace", evidence: { runId } }).returning();
      await adoptSystemRecovery(db, { companyId, issueId, runId, actionId: hold!.id });
      const [current] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
      expect(current).toMatchObject({ status: "active", evidence: { systemRecovery: { sourceRunId: runId } } });
    }
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))), attentionRoutes(db));
    app.use(errorHandler);
    return { app, api: `/api/companies/${companyId}`, companyId, issueId, ask, userId, reviewerId };
  }

  it.each([
    { adopted: true, policy: "wake_assignee" },
    { adopted: false, policy: "wake_assignee" },
    { adopted: true, policy: "wake_assignee_on_accept" },
  ] as const)("shows only the pending question ($policy, adopted recovery: $adopted)", async ({ adopted, policy }) => {
    const { app, api, companyId, issueId, ask, userId } = await setup(true, adopted, policy);
    // A new instruction on another task must not make this question historical.
    const other = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Other", status: "todo" });
    await h.db.insert(issueComments).values({ companyId, issueId: other, authorType: "user", authorUserId: userId,
      body: "Proceed.", createdAt: new Date(new Date(ask!.createdAt).getTime() + 1_000) });
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect.soft(mine.items.map((item: { sourceKind: string }) => item.sourceKind)).toEqual(["issue_thread_interaction"]);
    expect(mine.items).toContainEqual(expect.objectContaining({ subject: expect.objectContaining({ id: ask!.id }) }));
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(detail.blockerAttention.state).toBe("covered");
    expect.soft(summary.blockerAttention.state).toBe("covered");
    expect(summary).not.toHaveProperty("hasPendingPersonQuestion");
  });

  it.each(["answered", "dismissed", "historical", "non-waking", "agent-addressed", "unassigned", "cancelled dependency"])(
    "does not hide a blocker for a separate or inactive question: %s", async scenario => {
      const { app, api, companyId, issueId, ask, userId, reviewerId } = await setup(true, true);
      const { db } = h;
      let blockerId = issueId;
      if (scenario === "cancelled dependency") {
        blockerId = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Upstream", status: "cancelled" });
        await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
      } else if (scenario === "historical") {
        await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
          body: "Continue without this answer.", createdAt: new Date(new Date(ask!.createdAt).getTime() + 1_000) });
      } else if (scenario === "unassigned") {
        await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, issueId));
      } else {
        await db.update(issueThreadInteractions).set(scenario === "answered" ? { status: "answered" }
          : scenario === "dismissed" ? { dismissedAt: new Date() }
          : scenario === "non-waking" ? { continuationPolicy: "none" }
          : { addresseeUserId: null, addresseeAgentId: reviewerId })
          .where(eq(issueThreadInteractions.id, ask!.id));
      }
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect(mine.items.filter((item: { sourceKind: string }) => item.sourceKind === "blocker_attention"))
        .toMatchObject([{ subject: { id: blockerId } }]);
      const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      expect(detail.blockerAttention).toMatchObject({ state: "needs_attention", terminalBlockerIssueId: blockerId });
      expect(summary.blockerAttention.state).toBe("needs_attention");
    });

  it.each([true, false])("still asks for help without a question, with an adopted recovery: %s", async adopted => {
    const { app, api, issueId } = await setup(false, adopted);
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect(mine.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId } }]);
    expect((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
  });
});
