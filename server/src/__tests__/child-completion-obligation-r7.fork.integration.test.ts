import { randomUUID } from "node:crypto";
import { setTimeout as realTimeout } from "node:timers";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { providerInputRedactor } from "../services/provider-input-redaction.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

function waitFor(assertion: () => unknown | Promise<unknown>, { timeout = 15_000 } = {}) {
  return new Promise<void>((resolve, reject) => {
    let settled = false;
    let expired = false;
    let attempting = false;
    let lastError: unknown;
    let retry: ReturnType<typeof realTimeout> | undefined;
    const deadline = realTimeout(() => {
      expired = true;
      if (!attempting) finish(lastError ?? new Error("Expectation did not complete before its deadline"));
    }, timeout);
    function finish(error?: unknown) {
      if (settled) return;
      settled = true;
      clearTimeout(deadline);
      if (retry) clearTimeout(retry);
      if (error) reject(error);
      else resolve();
    }
    async function attempt() {
      attempting = true;
      try {
        await assertion();
        attempting = false;
        finish();
      } catch (error) {
        attempting = false;
        lastError = error;
        if (expired) finish(error);
        else if (!settled) retry = realTimeout(attempt, 25);
      }
    }
    void attempt();
  });
}

describeEmbeddedPostgres("child-completion parent-wake obligation", () => {
  const ctx = useEmbeddedPostgres("paperclip-child-completion-obligation-r7-");

  async function seedCompany(label: string) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, label);
    await ctx.db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    const addAgent = async (name: string) => {
      const [agent] = await ctx.db
        .insert(agents)
        .values({
          companyId,
          name,
          role: "engineer",
          status: "idle",
          adapterType: "codex_local",
          adapterConfig: {},
          runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
          permissions: {},
        })
        .returning();
      // Hold the one run slot so queued recovery runs stay observable instead of starting.
      await ctx.db.insert(heartbeatRuns).values({
        companyId,
        agentId: agent!.id,
        scopeKind: "company",
        invocationSource: "timer",
        triggerDetail: "timer",
        status: "running",
        startedAt: new Date(),
        contextSnapshot: {},
      });
      return agent!;
    };
    const agent = await addAgent("Worker");
    return {
      companyId,
      userId,
      actor,
      agentId: agent.id,
      agent,
      addAgent,
      app: routeApp(ctx.db, actor, issueRoutes),
    };
  }
  type Company = Awaited<ReturnType<typeof seedCompany>>;

  async function addParentWithQueuedRecovery(
    f: Company,
    input: { identifier: string; issueNumber: number; title: string },
    options: { agentId?: string; activeContextExtra?: Record<string, unknown> } = {},
  ) {
    const agentId = options.agentId ?? f.agentId;
    const parentId = randomUUID();
    const runId = randomUUID();
    const wakeupRequestId = randomUUID();
    await ctx.db.insert(issues).values({
      id: parentId,
      companyId: f.companyId,
      identifier: input.identifier,
      issueNumber: input.issueNumber,
      title: input.title,
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
      responsibleUserId: f.userId,
    });
    await ctx.db.insert(agentWakeupRequests).values({
      id: wakeupRequestId,
      companyId: f.companyId,
      agentId,
      source: "automation",
      triggerDetail: "system",
      reason: "issue_continuation_needed",
      status: "queued",
      requestedByActorType: "system",
      payload: { issueId: parentId },
    });
    await ctx.db.insert(heartbeatRuns).values({
      id: runId,
      companyId: f.companyId,
      agentId,
      scopeKind: "issue",
      issueId: parentId,
      responsibleUserId: f.userId,
      invocationSource: "automation",
      triggerDetail: "system",
      status: "queued",
      wakeupRequestId,
      contextSnapshot: {
        issueId: parentId,
        taskId: parentId,
        wakeReason: "issue_continuation_needed",
        retryReason: "issue_continuation_needed",
        source: "issue.continuation_recovery",
        ...(options.activeContextExtra ?? {}),
      },
    });
    await ctx.db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeupRequestId));
    await ctx.db.update(issues).set({
      executionRunId: runId,
      executionAgentNameKey: await ctx.db.select({ name: agents.name }).from(agents)
        .where(eq(agents.id, agentId)).then(rows => rows[0]!.name.toLowerCase().replace(/[^a-z0-9]+/g, "-")),
      executionLockedAt: new Date(),
    }).where(eq(issues.id, parentId));
    return { parentId, runId, wakeupRequestId, agentId };
  }

  async function createChild(
    f: Company,
    parentId: string,
    input: { identifier: string; issueNumber: number; title: string; report?: string; status?: string; parentId?: string | null },
  ) {
    const childId = randomUUID();
    await ctx.db.insert(issues).values({
      id: childId,
      companyId: f.companyId,
      identifier: input.identifier,
      issueNumber: input.issueNumber,
      title: input.title,
      status: input.status ?? "in_progress",
      priority: "medium",
      parentId: input.parentId === undefined ? parentId : input.parentId,
      assigneeAgentId: f.agentId,
      responsibleUserId: f.userId,
    });
    if (input.report) {
      await ctx.db.insert(issueComments).values({
        companyId: f.companyId,
        issueId: childId,
        authorType: "user",
        authorUserId: f.userId,
        body: input.report,
        createdAt: new Date(),
      });
    }
    return childId;
  }

  async function patchIssue(f: Company, issueId: string, body: Record<string, unknown>) {
    const response = await request(f.app).patch(`/api/issues/${issueId}`).send(body);
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    return response.body;
  }

  async function readRun(runId: string) {
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    if (!run) throw new Error(`run ${runId} is missing`);
    return run;
  }

  async function obligationsFor(f: Company) {
    return ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.requestedByActorId, "issue-children-completed-committer"),
    ));
  }

  it("never returns the internal obligation or an unseen sibling id on a PATCH response", async () => {
    const f = await seedCompany("PATCH visibility");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "PATCH-1", issueNumber: 1, title: "Parent" });
    const hiddenSibling = await createChild(f, parent.parentId, {
      identifier: "PATCH-2", issueNumber: 2, title: "Hidden sibling", report: "Hidden sibling report.",
      status: "done",
    });
    await ctx.db.update(issues).set({
      visibility: "private",
      privacyRootIssueId: hiddenSibling,
      assigneeAgentId: null,
      responsibleUserId: null,
      createdByUserId: null,
    }).where(eq(issues.id, hiddenSibling));
    const finishing = await createChild(f, parent.parentId, {
      identifier: "PATCH-3", issueNumber: 3, title: "Finishing child", report: "Finishing report.",
    });
    const body = await patchIssue(f, finishing, { status: "done" });
    const serialized = JSON.stringify(body);
    expect(serialized).not.toContain(hiddenSibling);
    expect(Object.hasOwn(body, "childCompletionWakeObligation")).toBe(false);
  }, 60_000);

  it("prepares an ID-only parent wake without reading an unreadable sibling registry", async () => {
    const f = await seedCompany("ID-only preparation");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "IDO-1", issueNumber: 1, title: "Parent" });
    const first = await createChild(f, parent.parentId, {
      identifier: "IDO-2", issueNumber: 2, title: "First sibling", report: "First sibling report.",
    });
    const second = await createChild(f, parent.parentId, {
      identifier: "IDO-3", issueNumber: 3, title: "Last sibling", report: "Last sibling report.",
    });
    const firstRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: firstRun, companyId: f.companyId, agentId: f.agentId, scopeKind: "issue", issueId: first,
      nativeIssueId: first, responsibleUserId: f.userId, invocationSource: "assignment", triggerDetail: "system",
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId: first, taskId: first },
    });
    await ctx.db.update(issueComments).set({ createdByRunId: firstRun })
      .where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, first)));
    await patchIssue(f, first, { status: "done" });
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      issueId: first, taskId: first, paperclipOutputSecretRedactions: [{ fingerprintSha256: "0".repeat(64) }],
    } }).where(eq(heartbeatRuns.id, firstRun));
    await patchIssue(f, second, { status: "done" });
    await waitFor(async () => {
      const rows = await ctx.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.agentId, f.agentId),
      ));
      expect(rows.some(row => row.runId === parent.runId && row.status === "coalesced"
        && row.payload?.completedChildIssueId === second)).toBe(true);
    }, { timeout: 10_000 });

    const run = await readRun(parent.runId);
    const context = run.contextSnapshot as Record<string, unknown>;
    expect(Array.isArray(context.childIssueSummaries) ? context.childIssueSummaries.length : 0).toBe(0);
    const preparation = createHeartbeatRunPreparation(ctx.db);
    const issue = await preparation.getIssueExecutionContext(f.companyId, parent.parentId);
    const prepared = await prepareHeartbeatTaskContext(ctx.db, {
      run: { id: parent.runId }, agent: f.agent,
      task: { issueRef: issue, issueContext: issue, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
      services: { issuesSvc: issueService(ctx.db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
    });
    expect(prepared.paperclipWakePayload).not.toBeNull();
    // The same provider excerpts carry the report-specific masking scope into runtime selection.
    await expect(providerInputRedactor(ctx.db, {
      companyId: f.companyId, issueId: parent.parentId, runId: parent.runId,
      providerExcerpts: prepared.refreshProviderExcerpts.sources,
    })).resolves.toBeTypeOf("function");
  }, 60_000);

  it("rebinds a pending obligation to the new assignee and recovery wakes that assignee", async () => {
    const f = await seedCompany("Reassignment");
    const second = await f.addAgent("Second");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "REB-1", issueNumber: 1, title: "Parent" });
    const child = await createChild(f, parent.parentId, {
      identifier: "REB-2", issueNumber: 2, title: "Child", report: "Child report.",
    });
    await issueService(ctx.db).update(child, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true });
    const [initial] = await obligationsFor(f);
    expect(initial?.agentId).toBe(f.agentId);

    await patchIssue(f, parent.parentId, { assigneeAgentId: second.id });
    const [rebound] = await obligationsFor(f);
    expect(rebound?.agentId).toBe(second.id);

    await ctx.db.update(agentWakeupRequests).set({ claimedAt: new Date(Date.now() - 120_000) })
      .where(eq(agentWakeupRequests.id, initial!.id));
    await heartbeatService(ctx.db).dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    await waitFor(async () => {
      const [settled] = await ctx.db.select().from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, initial!.id));
      expect(settled?.error).not.toBe("Native status wake target has a different assignee");
      const receipts = await ctx.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${initial!.id}`),
      ));
      expect(receipts).toHaveLength(1);
      expect(settled?.status).toBe("coalesced");
    }, { timeout: 15_000 });
  }, 60_000);

  it("merges later child input instead of crediting it to an earlier wake", async () => {
    const f = await seedCompany("Child deliveries merge");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "MRG-1", issueNumber: 1, title: "Parent" });
    const firstChild = await createChild(f, parent.parentId, {
      identifier: "MRG-2", issueNumber: 2, title: "First child", report: "First report text.",
    });
    const finishingChild = await createChild(f, parent.parentId, {
      identifier: "MRG-3", issueNumber: 3, title: "Finishing child", report: "Finishing report text.",
    });
    await issueService(ctx.db).update(firstChild, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true });
    await issueService(ctx.db).update(finishingChild, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true });
    await issueService(ctx.db).update(firstChild, { status: "in_progress" }, ctx.db);
    await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: firstChild, authorType: "user", authorUserId: f.userId,
      body: "Second report text.", createdAt: new Date(Date.now() + 2_000),
    });
    await issueService(ctx.db).update(firstChild, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true });
    const obligations = await obligationsFor(f);
    expect(obligations).toHaveLength(2);
    await ctx.db.update(agentWakeupRequests)
      .set({ claimedAt: new Date(Date.now() - 120_000) })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.requestedByActorId, "issue-children-completed-committer")));
    await heartbeatService(ctx.db).dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    await waitFor(async () => {
      const run = await readRun(parent.runId);
      const snapshot = run.contextSnapshot as Record<string, unknown>;
      expect(snapshot.completedChildIssueId).toBe(firstChild);
      expect(Array.isArray(snapshot.childIssueIds) ? snapshot.childIssueIds : []).toEqual(
        expect.arrayContaining([firstChild, finishingChild]),
      );
      const settled = await obligationsFor(f);
      expect(settled.every(row => row.status === "coalesced" && row.runId === parent.runId)).toBe(true);
    }, { timeout: 15_000 });
  }, 60_000);

  it("admits each obligation once under concurrent recovery", async () => {
    const f = await seedCompany("Admit once");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "ONC-1", issueNumber: 1, title: "Parent" });
    const child = await createChild(f, parent.parentId, {
      identifier: "ONC-2", issueNumber: 2, title: "Child", report: "Once report.",
    });
    await issueService(ctx.db).update(child, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true });
    const [obligation] = await obligationsFor(f);
    await ctx.db.update(agentWakeupRequests).set({ claimedAt: new Date(Date.now() - 120_000) })
      .where(eq(agentWakeupRequests.id, obligation!.id));
    const first = heartbeatService(ctx.db);
    const second = heartbeatService(ctx.db);
    await Promise.all([
      first.dispatchPendingNativeStatusWakeups({ companyId: f.companyId }),
      second.dispatchPendingNativeStatusWakeups({ companyId: f.companyId }),
    ]);
    await waitFor(async () => {
      const receipts = await ctx.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${obligation!.id}`),
      ));
      expect(receipts).toHaveLength(1);
    }, { timeout: 15_000 });
    const [settled] = await ctx.db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, obligation!.id));
    expect(settled?.status).toBe("coalesced");
  }, 60_000);

  it("persists a dispatch receipt when the obligation merges into an existing deferred wake", async () => {
    const f = await seedCompany("Deferred merge receipt");
    const parent = await addParentWithQueuedRecovery(
      f,
      { identifier: "DEF-1", issueNumber: 1, title: "Parent" },
      { activeContextExtra: { interactionId: randomUUID() } },
    );
    const existingDeferredId = randomUUID();
    await ctx.db.insert(agentWakeupRequests).values({
      id: existingDeferredId,
      companyId: f.companyId,
      agentId: f.agentId,
      source: "automation",
      triggerDetail: "system",
      reason: "issue_continuation_needed",
      status: "deferred_issue_execution",
      requestedByActorType: "system",
      payload: { issueId: parent.parentId, _paperclipWakeContext: { issueId: parent.parentId, wakeReason: "issue_continuation_needed" } },
    });
    const child = await createChild(f, parent.parentId, {
      identifier: "DEF-2", issueNumber: 2, title: "Child", report: "Merged deferred report.",
    });
    await issueService(ctx.db).update(child, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true });
    const [obligation] = await obligationsFor(f);
    await ctx.db.update(agentWakeupRequests).set({ claimedAt: new Date(Date.now() - 120_000) })
      .where(eq(agentWakeupRequests.id, obligation!.id));
    await heartbeatService(ctx.db).dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    await waitFor(async () => {
      const receipts = await ctx.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${obligation!.id}`),
      ));
      expect(receipts).toHaveLength(1);
      expect(receipts[0]?.payload?.coalescedIntoWakeupRequestId).toBe(existingDeferredId);
      const [settled] = await ctx.db.select().from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, obligation!.id));
      expect(settled?.status).toBe("coalesced");
      const [deferred] = await ctx.db.select().from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, existingDeferredId));
      expect(JSON.stringify(deferred?.payload)).toContain(child);
      expect(JSON.stringify(deferred?.payload)).toContain("issue_children_completed");
    }, { timeout: 15_000 });
  }, 60_000);
});
