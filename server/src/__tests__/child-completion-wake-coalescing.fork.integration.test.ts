import { randomUUID } from "node:crypto";
import { setTimeout as realTimeout } from "node:timers";
import request from "supertest";
import { and, eq, inArray } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { issueRoutes } from "../routes/issues.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { issueService } from "../services/issues.js";
import { buildNativeContinuationPrompt } from "../services/native-runtime/native-continuation.js";
import { providerInputRedactor } from "../services/provider-input-redaction.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { LOW_TRUST_QUARANTINED_BODY, buildLowTrustSourceTrust } from "../services/source-trust.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

const WAKE_REASON = "issue_children_completed";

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

describeEmbeddedPostgres("coalesced child-completion wakes keep every child's report", () => {
  const ctx = useEmbeddedPostgres("paperclip-child-completion-coalescing-");

  async function seedCompany(label: string) { // guard run keeps queued recovery parked
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, label);
    // The run's responsible-user check requires a live account as well as the board membership.
    await ctx.db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Worker",
        role: "engineer",
        status: "idle",
        adapterType: "codex_local",
        adapterConfig: {},
        // One run slot, held below by a guard run, keeps the seeded queued
        // recovery run from being dispatched while this test inspects it.
        runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
        permissions: {},
      })
      .returning();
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
    return {
      companyId,
      userId,
      actor,
      agentId: agent!.id,
      app: routeApp(ctx.db, actor, issueRoutes),
    };
  }
  type Company = Awaited<ReturnType<typeof seedCompany>>;

  /** A parent with an ordinary queued recovery run holding its execution lock (wake-queue queueImmediateRecoveryRun's shape). */
  async function addParentWithQueuedRecovery(
    f: Company,
    input: { identifier: string; title: string; issueNumber: number },
  ) {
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
      assigneeAgentId: f.agentId,
      responsibleUserId: f.userId,
    });
    await ctx.db.insert(agentWakeupRequests).values({
      id: wakeupRequestId,
      companyId: f.companyId,
      agentId: f.agentId,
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
      agentId: f.agentId,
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
      },
    });
    await ctx.db
      .update(agentWakeupRequests)
      .set({ runId })
      .where(eq(agentWakeupRequests.id, wakeupRequestId));
    await ctx.db
      .update(issues)
      .set({
        executionRunId: runId,
        executionAgentNameKey: "worker",
        executionLockedAt: new Date(),
      })
      .where(eq(issues.id, parentId));
    return { parentId, runId, wakeupRequestId };
  }

  async function createChild(
    f: Company,
    parentId: string,
    input: {
      identifier: string;
      issueNumber: number;
      title: string;
      report: string;
      reportCreatedAt?: Date;
      quarantined?: boolean;
    },
  ) {
    const childId = randomUUID();
    await ctx.db.insert(issues).values({
      id: childId,
      companyId: f.companyId,
      identifier: input.identifier,
      issueNumber: input.issueNumber,
      title: input.title,
      status: "in_progress",
      priority: "medium",
      parentId,
      assigneeAgentId: f.agentId,
      responsibleUserId: f.userId,
    });
    await ctx.db.insert(issueComments).values({
      companyId: f.companyId,
      issueId: childId,
      authorType: input.quarantined ? "agent" : "user",
      ...(input.quarantined ? { authorAgentId: f.agentId } : { authorUserId: f.userId }),
      body: input.report,
      createdAt: input.reportCreatedAt ?? new Date(),
      ...(input.quarantined
        ? {
            sourceTrust: {
              preset: LOW_TRUST_REVIEW_PRESET,
              disposition: "quarantined" as const,
              sourceIssueId: childId,
              sourceRunId: null,
              sourceAgentId: f.agentId,
            },
          }
        : {}),
    });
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

  async function waitForChildCompletionToCoalesce(f: Company, runId: string, childId: string) {
    await waitFor(async () => {
      const run = await readRun(runId);
      expect((run.contextSnapshot as Record<string, unknown>).completedChildIssueId).toBe(childId);
      const receipts = await ctx.db
        .select()
        .from(agentWakeupRequests)
        .where(
          and(
            eq(agentWakeupRequests.companyId, f.companyId),
            eq(agentWakeupRequests.runId, runId),
            eq(agentWakeupRequests.status, "coalesced"),
          ),
        );
      expect(receipts.some((receipt) => receipt.payload?.completedChildIssueId === childId)).toBe(true);
    });
  }

  function childSnapshot(run: Awaited<ReturnType<typeof readRun>>) {
    const snapshot = run.contextSnapshot as Record<string, unknown>;
    const summaries = Array.isArray(snapshot.childIssueSummaries)
      ? (snapshot.childIssueSummaries as Array<Record<string, unknown>>)
      : [];
    return {
      completedChildIssueId: snapshot.completedChildIssueId,
      childIssueIds: Array.isArray(snapshot.childIssueIds) ? snapshot.childIssueIds : [],
      summaryIds: summaries.map((entry) => entry.id),
      summaries: summaries.map((entry) => ({ id: entry.id, summary: entry.summary })),
    };
  }

  it("keeps both children's ids and summaries, in completion order once each, when two completion wakes coalesce onto one parent run", async () => {
    const f = await seedCompany("Children coalesce");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "COA-1", issueNumber: 1, title: "Parent" });
    const first = await createChild(f, parent.parentId, {
      identifier: "COA-2",
      issueNumber: 2,
      title: "First child",
      report: "First child report: all checks passed.",
    });
    await patchIssue(f, first, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, first);

    // Moving the first child off the parent makes the second completion's
    // snapshot carry only the second child, even though the first wake already
    // reached the same queued recovery run.
    await patchIssue(f, first, { parentId: null });

    const second = await createChild(f, parent.parentId, {
      identifier: "COA-3",
      issueNumber: 3,
      title: "Second child",
      report: "Second child report: shipped the fix.",
      reportCreatedAt: new Date(Date.now() + 1_000),
    });
    await patchIssue(f, second, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, second);

    const runs = await ctx.db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, f.companyId),
          eq(heartbeatRuns.agentId, f.agentId),
          eq(heartbeatRuns.issueId, parent.parentId),
        ),
      );
    expect(runs).toHaveLength(1);
    expect(runs[0]!.id).toBe(parent.runId);
    expect(childSnapshot(runs[0]!)).toEqual({
      completedChildIssueId: second,
      childIssueIds: [first, second],
      summaryIds: [first, second],
      summaries: [
        { id: first, summary: "First child report: all checks passed." },
        { id: second, summary: "Second child report: shipped the fix." },
      ],
    });
  }, 60_000);

  async function prompts(f: Company, run: Awaited<ReturnType<typeof readRun>>) {
    const previousRunId = randomUUID();
    const issue = { title: "Parent", description: null };
    const wakePayload = await buildPaperclipWakePayload({
      db: ctx.db, companyId: f.companyId, agentId: f.agentId, runId: run.id,
      contextSnapshot: run.contextSnapshot!,
      executionContinuationPromise: Promise.resolve({ version: 1, objective: issue.title, messages: [],
        resumeDelta: { baseRunId: previousRunId, messages: [] } }),
    });
    const compact = buildNativeContinuationPrompt({ wakePayload, issue, previousIssue: issue, previousRunId });
    expect(compact).not.toBeNull();
    return [renderPaperclipWakePrompt(wakePayload), compact!];
  }

  it("caps merged child summaries at the per-wake limit while keeping every child id once", async () => {
    const f = await seedCompany("Coalesced summaries over cap");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "CAP-1", issueNumber: 1, title: "Parent" });
    const summaryCap = 20;
    const childCount = summaryCap + 1;
    const baseTime = Date.now();
    const childIds: string[] = [];
    for (let index = 0; index < childCount; index += 1) {
      const child = await createChild(f, parent.parentId, {
        identifier: `CAP-${index + 2}`,
        issueNumber: index + 2,
        title: `Child ${index + 1}`,
        report: `Child ${index + 1} report.`,
        reportCreatedAt: new Date(baseTime + index * 1_000),
      });
      childIds.push(child);
      await patchIssue(f, child, { status: "done" });
      await waitForChildCompletionToCoalesce(f, parent.runId, child);
      if (childIds.length === summaryCap) {
        const [full] = await ctx.db.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, parent.runId),
        ));
        expect(childSnapshot(full!).summaryIds).toEqual(childIds);
        expect(full!.contextSnapshot?.childIssueSummaryTruncated).toBe(false);
      }
      await patchIssue(f, child, { parentId: null });
    }

    const runs = await ctx.db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, f.companyId),
          eq(heartbeatRuns.agentId, f.agentId),
          eq(heartbeatRuns.issueId, parent.parentId),
        ),
      );
    expect(runs).toHaveLength(1);
    expect(runs[0]!.id).toBe(parent.runId);
    const snapshot = childSnapshot(runs[0]!);
    expect(snapshot.completedChildIssueId).toBe(childIds[childCount - 1]);
    expect(snapshot.childIssueIds).toEqual(childIds);
    expect(new Set(snapshot.childIssueIds).size).toBe(childCount);
    expect(snapshot.summaryIds.length).toBeLessThanOrEqual(summaryCap);
    expect(runs[0]!.contextSnapshot?.childIssueSummaryTruncated).toBe(true);
    const render = () => prompts(f, runs[0]!);
    for (const prompt of await render()) {
      expect.soft(prompt).toContain("Child 21 report.");
      expect.soft(prompt).toContain(childIds[19]);
      expect.soft(prompt).not.toContain("Child 20 report.");
      expect(prompt.match(/Child \d+ report\./g)).toHaveLength(summaryCap);
    }
    expect.soft(snapshot.summaryIds).toEqual([...childIds.slice(0, summaryCap - 1), childIds[20]]);
    // A moved task can become private before the waiting parent starts. Check
    // the current reader for both a withheld ID and a retained report.
    for (const id of childIds.slice(-2)) {
      await ctx.db.update(issues).set({ visibility: "private", privacyRootIssueId: id,
        assigneeAgentId: null, responsibleUserId: null, createdByUserId: null })
        .where(and(eq(issues.companyId, f.companyId), eq(issues.id, id)));
    }
    for (const prompt of await render()) {
      for (const id of childIds.slice(-2)) expect.soft(prompt).not.toContain(id);
      expect.soft(prompt).not.toMatch(/CAP-2[12]|Child 2[01]\b/);
      expect(prompt).toContain("Child 19 report.");
    }
  }, 120_000);

  it("includes the finishing child's report when the first batch already exceeds the limit", async () => {
    const f = await seedCompany("Oversized first batch");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "ALL-1", issueNumber: 1, title: "Parent" });
    const ids = await Promise.all(Array.from({ length: 21 }, (_, index) => createChild(f, parent.parentId, {
      identifier: `ALL-${index + 2}`, issueNumber: index + 2, title: `Child ${index + 1}`, report: `Report ${index + 1}.`,
    })));
    await ctx.db.update(issues).set({ status: "done" }).where(and(eq(issues.companyId, f.companyId),
      eq(issues.parentId, parent.parentId), inArray(issues.id, ids.slice(0, 20))));
    await patchIssue(f, ids[20]!, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, ids[20]!);
    const run = await readRun(parent.runId);
    expect(childSnapshot(run).childIssueIds).toEqual(ids);
    const prompt = renderPaperclipWakePrompt(await buildPaperclipWakePayload({
      db: ctx.db, companyId: f.companyId, agentId: f.agentId, runId: parent.runId, contextSnapshot: run.contextSnapshot!,
    }));
    expect(prompt).toContain("Report 21.");
    expect(prompt).toContain(ids[19]);
    expect(prompt.match(/Report \d+\./g)).toHaveLength(20);
  }, 60_000);

  it.each(["run", "agent"])("honors the %s trust boundary for detached reports and overflow IDs", async source => {
    const f = await seedCompany("Restricted reader");
    const prefix = source === "run" ? "RTR" : "ATR";
    const parent = await addParentWithQueuedRecovery(f, { identifier: `${prefix}-1`, issueNumber: 1, title: "Parent" });
    const ids = await Promise.all(Array.from({ length: 22 }, (_, i) => createChild(f, parent.parentId, {
      identifier: `${prefix}-${i + 2}`, issueNumber: i + 2, title: `Child ${i + 1}`, report: `Report ${i + 1}.`,
    })));
    await ctx.db.update(issues).set({ status: "done" }).where(and(eq(issues.companyId, f.companyId),
      eq(issues.parentId, parent.parentId), inArray(issues.id, ids.slice(0, 21))));
    await patchIssue(f, ids[21]!, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, ids[21]!);
    const policy = { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: {
      trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: parent.parentId },
    } };
    if (source === "agent") await ctx.db.update(agents).set({ permissions: policy })
      .where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.agentId)));
    else await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      ...(await readRun(parent.runId)).contextSnapshot, executionPolicy: policy,
    } }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, parent.runId)));
    const run = await readRun(parent.runId);
    for (const prompt of await prompts(f, run)) {
      expect(prompt).toContain(ids[20]);
      expect(prompt).toContain("Report 22.");
    }
    for (const id of ids.slice(-2)) await patchIssue(f, id, { parentId: null });
    for (const prompt of await prompts(f, run)) {
      expect.soft(prompt).not.toContain(ids[20]);
      expect.soft(prompt).not.toContain(ids[21]);
      expect.soft(prompt).not.toMatch(/TR-2[23]|(?:Report|Child) 2[12]\b/);
      expect(prompt).toContain(ids[19]);
      expect(prompt).toContain("Report 19.");
    }
  }, 60_000);

  it("withholds tagged low-trust bodies before clipping both ordinary and finishing reports", async () => {
    const f = await seedCompany("Quarantined completion");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "TAG-1", issueNumber: 1, title: "Parent" });
    const ids = await Promise.all(Array.from({ length: 21 }, (_, i) => createChild(f, parent.parentId, {
      identifier: `TAG-${i + 2}`, issueNumber: i + 2, title: `Child ${i + 1}`,
      report: i === 0 || i === 20 ? `UNPROMOTED-${i}-${"x".repeat(2048)}` : `Report ${i + 1}.`,
      quarantined: i === 0 || i === 20,
    })));
    await ctx.db.update(issues).set({ status: "done" }).where(and(eq(issues.companyId, f.companyId),
      eq(issues.parentId, parent.parentId), inArray(issues.id, ids.slice(0, 20))));
    await patchIssue(f, ids[20]!, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, ids[20]!);
    const run = await readRun(parent.runId);
    for (const prompt of await prompts(f, run)) {
      expect.soft(prompt.includes("UNPROMOTED-")).toBe(false);
      expect.soft(prompt.split(LOW_TRUST_QUARANTINED_BODY)).toHaveLength(3);
      expect(prompt).toContain("Report 19.");
      expect(prompt).toContain("TAG-22");
    }
    expect.soft(childSnapshot(run).summaries.filter(row => row.summary === LOW_TRUST_QUARANTINED_BODY)).toHaveLength(2);
  }, 60_000);

  it.each(["run", "agent"])("applies the reader's read decision to both reports before truncation (%s trust boundary)", async source => {
    const f = await seedCompany("Restricted small batch");
    const prefix = source === "run" ? "B1R" : "B1A";
    const parent = await addParentWithQueuedRecovery(f, { identifier: `${prefix}-1`, issueNumber: 1, title: "Parent" });
    const first = await createChild(f, parent.parentId, {
      identifier: `${prefix}-2`, issueNumber: 2, title: "Detached child", report: "Detached child report.",
    });
    await patchIssue(f, first, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, first);
    await patchIssue(f, first, { parentId: null });
    const second = await createChild(f, parent.parentId, {
      identifier: `${prefix}-3`, issueNumber: 3, title: "Visible child", report: "Visible child report.",
      reportCreatedAt: new Date(Date.now() + 1_000),
    });
    await patchIssue(f, second, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, second);
    const run = await readRun(parent.runId);
    expect((run.contextSnapshot as Record<string, unknown>).childIssueSummaryTruncated).toBe(false);
    expect(childSnapshot(run).summaryIds).toEqual([first, second]);
    const policy = { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: {
      trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: parent.parentId },
    } };
    if (source === "agent") await ctx.db.update(agents).set({ permissions: policy })
      .where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.agentId)));
    else await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      ...(await readRun(parent.runId)).contextSnapshot, executionPolicy: policy,
    } }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, parent.runId)));
    const restricted = await readRun(parent.runId);
    for (const prompt of await prompts(f, restricted)) {
      expect.soft(prompt).not.toContain("Detached child report.");
      expect.soft(prompt).not.toContain(first);
      expect.soft(prompt).not.toContain(`${prefix}-2`);
      expect(prompt).toContain("Visible child report.");
      expect(prompt).toContain(`${prefix}-3`);
    }
  }, 60_000);

  it("never shows a quarantined child issue's free-form title in either prompt", async () => {
    const f = await seedCompany("Quarantined child title");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "QT-1", issueNumber: 1, title: "Parent" });
    const titleCanary = `QUARANTINED-TITLE-${randomUUID()}`;
    const child = await createChild(f, parent.parentId, {
      identifier: "QT-2", issueNumber: 2, title: titleCanary, report: "Safe child report.",
    });
    await ctx.db.update(issues).set({ sourceTrust: buildLowTrustSourceTrust({ issueId: child, agentId: f.agentId }) })
      .where(and(eq(issues.companyId, f.companyId), eq(issues.id, child)));
    await patchIssue(f, child, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, child);
    const run = await readRun(parent.runId);
    for (const prompt of await prompts(f, run)) {
      expect.soft(prompt).not.toContain(titleCanary);
      expect(prompt).toContain("QT-2");
      expect(prompt).toContain("Safe child report.");
    }
  }, 60_000);

  it("masks a child run's registered values, whole and cut, before clipping and at dispatch, and fails closed on an unreadable registry", async () => {
    const f = await seedCompany("Child run redaction");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "CR-1", issueNumber: 1, title: "Parent" });
    const wholeValue = `CHILDWHOLE${randomUUID().replaceAll("-", "")}`;
    const cutValue = `CHILDCUT${randomUUID().replaceAll("-", "")}`;
    const first = await createChild(f, parent.parentId, {
      identifier: "CR-2", issueNumber: 2, title: "Whole child", report: `Whole report quotes ${wholeValue} here.`,
    });
    const firstRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: firstRun, companyId: f.companyId, agentId: f.agentId, scopeKind: "issue", issueId: first,
      nativeIssueId: first, responsibleUserId: f.userId, invocationSource: "assignment", triggerDetail: "system",
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: first, taskId: first },
    });
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, firstRun, wholeValue);
    await ctx.db.update(issueComments).set({ createdByRunId: firstRun })
      .where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, first)));
    await patchIssue(f, first, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, first);
    const second = await createChild(f, parent.parentId, {
      identifier: "CR-3", issueNumber: 3, title: "Cut child",
      report: `${"x".repeat(469)}${cutValue} trailing words`,
      reportCreatedAt: new Date(Date.now() + 1_000),
    });
    const secondRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: secondRun, companyId: f.companyId, agentId: f.agentId, scopeKind: "issue", issueId: second,
      nativeIssueId: second, responsibleUserId: f.userId, invocationSource: "assignment", triggerDetail: "system",
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: second, taskId: second },
    });
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, secondRun, [cutValue]);
    await ctx.db.update(issueComments).set({ createdByRunId: secondRun })
      .where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, second)));
    await patchIssue(f, second, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, second);
    const run = await readRun(parent.runId);
    const cutPrefix = cutValue.slice(0, 16);
    const stored = JSON.stringify(run.contextSnapshot);
    expect({ storedWhole: stored.includes(wholeValue), storedCut: stored.includes(cutPrefix) })
      .toEqual({ storedWhole: false, storedCut: false });
    for (const prompt of await prompts(f, run)) {
      expect.soft(prompt).not.toContain(wholeValue);
      expect.soft(prompt).not.toContain(cutValue);
      expect.soft(prompt).not.toContain(cutPrefix);
      expect(prompt).toContain("CR-3");
    }
    const dispatchMask = await providerInputRedactor(ctx.db, {
      companyId: f.companyId, issueId: parent.parentId, runId: parent.runId,
    });
    const atDispatch = dispatchMask(`dispatch ${wholeValue} and ${cutValue}`);
    expect({ whole: atDispatch.includes(wholeValue), cut: atDispatch.includes(cutValue) })
      .toEqual({ whole: false, cut: false });
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      ...(await ctx.db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, secondRun)).then(rows => rows[0]!.context) as Record<string, unknown>),
      paperclipOutputSecretRedactions: [{ fingerprintSha256: "0".repeat(64) }],
    } }).where(eq(heartbeatRuns.id, secondRun));
    await expect(providerInputRedactor(ctx.db, {
      companyId: f.companyId, issueId: parent.parentId, runId: parent.runId,
    })).rejects.toThrow("run_secret_registry_unreadable");
    await expect(issueService(ctx.db).getWakeableParentAfterChildCompletion(parent.parentId))
      .rejects.toThrow("run_secret_registry_unreadable");
  }, 60_000);

  it("wakes the parent once with IDs only when a sibling's secret registry is unreadable as the last child finishes", async () => {
    const f = await seedCompany("Unreadable sibling registry");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "UNR-1", issueNumber: 1, title: "Parent" });
    const first = await createChild(f, parent.parentId, {
      identifier: "UNR-2", issueNumber: 2, title: "First sibling", report: "First sibling report: all checks passed.",
    });
    const second = await createChild(f, parent.parentId, {
      identifier: "UNR-3", issueNumber: 3, title: "Last sibling", report: "Second sibling report: finished last.",
      reportCreatedAt: new Date(Date.now() + 1_000),
    });
    const firstRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: firstRun, companyId: f.companyId, agentId: f.agentId, scopeKind: "issue", issueId: first,
      nativeIssueId: first, responsibleUserId: f.userId, invocationSource: "assignment", triggerDetail: "system",
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: first, taskId: first },
    });
    await ctx.db.update(issueComments).set({ createdByRunId: firstRun })
      .where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, first)));
    await patchIssue(f, first, { status: "done" });
    // The registry is unreadable only when the last child finishes and the parent wake reads both reports.
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      issueId: first, taskId: first, paperclipOutputSecretRedactions: [{ fingerprintSha256: "0".repeat(64) }],
    } }).where(eq(heartbeatRuns.id, firstRun));
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => { unhandled.push(reason); };
    process.on("unhandledRejection", onUnhandled);
    try {
      await patchIssue(f, second, { status: "done" });
      await waitFor(async () => {
        const rows = await ctx.db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.agentId, f.agentId),
        ));
        expect(rows.some(row => row.runId === parent.runId && row.status === "coalesced"
          && row.payload?.completedChildIssueId === second)).toBe(true);
      }, { timeout: 5_000 });
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
    expect(unhandled).toEqual([]);
    const wakeRows = (await ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.agentId, f.agentId),
    ))).filter(row => row.runId === parent.runId && row.status === "coalesced"
      && row.payload?.completedChildIssueId === second);
    expect(wakeRows).toHaveLength(1);
    expect(wakeRows[0]!.payload?.childIssueIds).toEqual([first, second]);
    expect(wakeRows[0]!.payload?.childIssueSummaries ?? []).toEqual([]);
    expect(JSON.stringify(wakeRows[0]!.payload)).not.toContain("sibling report");
    const run = await readRun(parent.runId);
    expect(childSnapshot(run).childIssueIds).toEqual([first, second]);
    expect(childSnapshot(run).summaries).toEqual([]);
    expect(JSON.stringify(run.contextSnapshot)).not.toContain("sibling report");
    // An ID-only wake carries no child free text: preparation must not read a
    // child's secret registry and must still build both prompt forms.
    for (const prompt of await prompts(f, run)) {
      expect.soft(prompt).toContain(second);
      expect.soft(prompt).not.toContain("sibling report");
    }
  }, 60_000);

  it("persists the obligation through the real transition service and a lost post-commit wake is recovered once", async () => {
    const f = await seedCompany("Obligation service recovery");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "OBL-1", issueNumber: 1, title: "Parent" });
    const child = await createChild(f, parent.parentId, {
      identifier: "OBL-2", issueNumber: 2, title: "Recovered child", report: "Recovered child report.",
    });
    // A direct service transition commits the issue change and the obligation
    // without the route's post-commit wake (the crash/skip case).
    const updated = await issueService(ctx.db).update(
      child, { status: "done" }, ctx.db, undefined, undefined,
      { recordChildCompletionWakeObligation: true },
    );
    expect(updated?.status).toBe("done");
    const obligations = await ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.requestedByActorId, "issue-children-completed-committer"),
    ));
    expect(obligations).toHaveLength(1);
    const obligation = obligations[0]!;
    expect(obligation.status).toBe("claimed");
    expect(obligation.requestedByActorType).toBe("system");
    await ctx.db.update(agentWakeupRequests).set({ claimedAt: new Date(Date.now() - 120_000) })
      .where(eq(agentWakeupRequests.id, obligation.id));

    const { createDeliveryWorkCoordinator } = await import("../services/delivery-work-coordinator.js");
    const { heartbeatService } = await import("../services/heartbeat.js");
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({
      owner: ctx.db, canRun: () => true, canReconcile: () => true,
      onError: (error) => { errors.push(error); },
    });
    const heartbeat = heartbeatService(ctx.db);
    try {
      await heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready;
      await waitFor(async () => {
        const dispatched = await ctx.db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${obligation.id}`),
        ));
        expect(dispatched).toHaveLength(1);
        const [settled] = await ctx.db.select().from(agentWakeupRequests)
          .where(eq(agentWakeupRequests.id, obligation.id));
        expect(settled?.status).toBe("coalesced");
        expect(settled?.runId).toBeTruthy();
      }, { timeout: 15_000 });
    } finally {
      await coordinator.stop();
      await heartbeat.drainActiveRunExecutions();
    }
    expect(errors).toEqual([]);
  }, 60_000);

  it("keeps the obligation linked to the committed route wake so recovery does not wake the parent twice", async () => {
    const f = await seedCompany("Obligation linked receipt");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "LNK-1", issueNumber: 1, title: "Parent" });
    const child = await createChild(f, parent.parentId, {
      identifier: "LNK-2", issueNumber: 2, title: "Linked child", report: "Linked child report.",
    });
    await patchIssue(f, child, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, child);
    await waitFor(async () => {
      const [obligation] = await ctx.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.requestedByActorId, "issue-children-completed-committer"),
      ));
      expect(obligation?.status).toBe("coalesced");
      expect(obligation?.runId).toBe(parent.runId);
    });
    const obligations = await ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.requestedByActorId, "issue-children-completed-committer"),
    ));
    expect(obligations).toHaveLength(1);

    const { createDeliveryWorkCoordinator } = await import("../services/delivery-work-coordinator.js");
    const { heartbeatService } = await import("../services/heartbeat.js");
    const coordinator = createDeliveryWorkCoordinator({
      owner: ctx.db, canRun: () => true, canReconcile: () => true, onError: () => {},
    });
    const heartbeat = heartbeatService(ctx.db);
    try {
      await heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready;
      await new Promise(resolve => realTimeout(resolve, 300));
    } finally {
      await coordinator.stop();
      await heartbeat.drainActiveRunExecutions();
    }
    const wakeRows = (await ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.agentId, f.agentId),
    ))).filter(row => row.runId === parent.runId && row.status === "coalesced"
      && row.payload?.completedChildIssueId === child);
    expect(wakeRows).toHaveLength(1);
    const runs = await ctx.db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.issueId, parent.parentId),
    ));
    expect(runs).toHaveLength(1);
  }, 60_000);

  it("withholds the text of an old unversioned saved child report that crosses the upgrade while keeping child IDs", async () => {
    const f = await seedCompany("Pre-upgrade raw child report");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "PRE-1", issueNumber: 1, title: "Parent" });
    const oldTitle = `OLD-RAW-TITLE-${randomUUID()}`;
    const oldBody = `OLD-RAW-BODY-${randomUUID()}`;
    const oldChild = await createChild(f, parent.parentId, {
      identifier: "PRE-2", issueNumber: 2, title: oldTitle, report: oldBody,
    });
    await ctx.db.update(issues).set({ status: "done" })
      .where(and(eq(issues.companyId, f.companyId), eq(issues.id, oldChild)));
    const [existingRun] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, parent.runId));
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      ...(existingRun!.contextSnapshot as Record<string, unknown>),
      childIssueIds: [oldChild],
      childIssueSummaries: [{
        id: oldChild, identifier: "PRE-2", title: oldTitle, status: "done", priority: "medium", summary: oldBody,
      }],
      childIssueSummaryTruncated: false,
    } }).where(eq(heartbeatRuns.id, parent.runId));
    const newChild = await createChild(f, parent.parentId, {
      identifier: "PRE-3", issueNumber: 3, title: "Upgraded child", report: "Upgraded child report.",
      reportCreatedAt: new Date(Date.now() + 1_000),
    });
    await patchIssue(f, newChild, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, newChild);
    const run = await readRun(parent.runId);
    const [full, compact] = await prompts(f, run);
    for (const prompt of [full, compact]) {
      expect.soft(prompt).not.toContain(oldTitle);
      expect.soft(prompt).not.toContain(oldBody);
    }
    expect.soft(full).toContain("PRE-2");
    expect.soft(full).toContain("Upgraded child report.");
    expect(compact).toContain(oldChild);
    expect(compact).toContain(newChild);
  }, 60_000);

  it("masks a saved child report's source run at dispatch after the child has left the parent", async () => {
    const f = await seedCompany("Saved source run masking");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "SRC-1", issueNumber: 1, title: "Parent" });
    const secretValue = `SAVEDSRC${randomUUID().replaceAll("-", "")}`;
    const savedChild = await createChild(f, parent.parentId, {
      identifier: "SRC-2", issueNumber: 2, title: "Detached saved child", report: "Saved child report.",
    });
    const sourceRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: sourceRun, companyId: f.companyId, agentId: f.agentId, scopeKind: "issue", issueId: savedChild,
      nativeIssueId: savedChild, responsibleUserId: f.userId, invocationSource: "assignment", triggerDetail: "system",
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: savedChild, taskId: savedChild },
    });
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, sourceRun, secretValue);
    await ctx.db.update(issues).set({ status: "done", parentId: null })
      .where(and(eq(issues.companyId, f.companyId), eq(issues.id, savedChild)));
    const [existingRun] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, parent.runId));
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: {
      ...(existingRun!.contextSnapshot as Record<string, unknown>),
      childIssueIds: [savedChild],
      childIssueSummaries: [{
        id: savedChild, identifier: "SRC-2", title: "Detached saved child", status: "done", priority: "medium",
        summary: `Saved report quotes ${secretValue} now.`, projectionVersion: 1, sourceRunIds: [sourceRun],
      }],
      childIssueSummaryTruncated: false,
    } }).where(eq(heartbeatRuns.id, parent.runId));
    const trigger = await createChild(f, parent.parentId, {
      identifier: "SRC-3", issueNumber: 3, title: "Trigger child", report: "Trigger child report.",
    });
    await patchIssue(f, trigger, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, trigger);
    const run = await readRun(parent.runId);
    const [full, compact] = await prompts(f, run);
    for (const prompt of [full, compact]) {
      expect.soft(prompt).not.toContain(secretValue);
    }
    expect.soft(full).toContain("SRC-2");
    expect.soft(full).toContain("Trigger child report.");
    expect.soft(compact).toContain(savedChild);
    expect(compact).toContain(trigger);
  }, 60_000);

  it("control: one child completing alone keeps its single id and summary", async () => {
    const f = await seedCompany("One child");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "ONE-1", issueNumber: 1, title: "Parent" });
    const child = await createChild(f, parent.parentId, {
      identifier: "ONE-2",
      issueNumber: 2,
      title: "Only child",
      report: "Only child report.",
    });
    await patchIssue(f, child, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, child);

    expect(childSnapshot(await readRun(parent.runId))).toEqual({
      completedChildIssueId: child,
      childIssueIds: [child],
      summaryIds: [child],
      summaries: [{ id: child, summary: "Only child report." }],
    });
  }, 60_000);

  it("control: the same child completing twice is listed once", async () => {
    const f = await seedCompany("Same child twice");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "TWO-1", issueNumber: 1, title: "Parent" });
    const child = await createChild(f, parent.parentId, {
      identifier: "TWO-2",
      issueNumber: 2,
      title: "Reopened child",
      report: "First completion report.",
      reportCreatedAt: new Date(Date.now() - 2_000),
    });
    await patchIssue(f, child, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, child);

    await patchIssue(f, child, { status: "in_progress" });
    await ctx.db.insert(issueComments).values({
      companyId: f.companyId,
      issueId: child,
      authorType: "user",
      authorUserId: f.userId,
      body: "Second completion report.",
      createdAt: new Date(Date.now() + 2_000),
    });
    await patchIssue(f, child, { status: "done" });
    await waitFor(async () => {
      const receipts = await ctx.db
        .select()
        .from(agentWakeupRequests)
        .where(
          and(
            eq(agentWakeupRequests.companyId, f.companyId),
            eq(agentWakeupRequests.runId, parent.runId),
            eq(agentWakeupRequests.status, "coalesced"),
          ),
        );
      expect(receipts.filter((receipt) => receipt.payload?.completedChildIssueId === child)).toHaveLength(2);
    });

    const snapshot = childSnapshot(await readRun(parent.runId));
    expect(snapshot.childIssueIds).toEqual([child]);
    expect(snapshot.summaryIds).toEqual([child]);
    expect(snapshot.completedChildIssueId).toBe(child);
  }, 60_000);

  it("control: children of a different parent never mix even under the same agent", async () => {
    const f = await seedCompany("Different parents");
    const parentA = await addParentWithQueuedRecovery(f, { identifier: "MIX-1", issueNumber: 1, title: "Parent A" });
    const parentB = await addParentWithQueuedRecovery(f, { identifier: "MIX-2", issueNumber: 2, title: "Parent B" });
    const childA = await createChild(f, parentA.parentId, {
      identifier: "MIX-3",
      issueNumber: 3,
      title: "Child of A",
      report: "Report for A.",
    });
    const childB = await createChild(f, parentB.parentId, {
      identifier: "MIX-4",
      issueNumber: 4,
      title: "Child of B",
      report: "Report for B.",
    });
    await patchIssue(f, childA, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parentA.runId, childA);
    await patchIssue(f, childB, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parentB.runId, childB);

    expect(childSnapshot(await readRun(parentA.runId))).toEqual({
      completedChildIssueId: childA,
      childIssueIds: [childA],
      summaryIds: [childA],
      summaries: [{ id: childA, summary: "Report for A." }],
    });
    expect(childSnapshot(await readRun(parentB.runId))).toEqual({
      completedChildIssueId: childB,
      childIssueIds: [childB],
      summaryIds: [childB],
      summaries: [{ id: childB, summary: "Report for B." }],
    });
  }, 60_000);

  it("control: a quarantined low-trust child's redacted summary stays redacted when wakes coalesce", async () => {
    const f = await seedCompany("Quarantined child");
    const parent = await addParentWithQueuedRecovery(f, { identifier: "QUA-1", issueNumber: 1, title: "Parent" });
    const quarantined = await createChild(f, parent.parentId, {
      identifier: "QUA-2",
      issueNumber: 2,
      title: "Quarantined child",
      report: LOW_TRUST_QUARANTINED_BODY,
      quarantined: true,
    });
    await patchIssue(f, quarantined, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, quarantined);
    await patchIssue(f, quarantined, { parentId: null });

    const normal = await createChild(f, parent.parentId, {
      identifier: "QUA-3",
      issueNumber: 3,
      title: "Trusted child",
      report: "Trusted report.",
      reportCreatedAt: new Date(Date.now() + 1_000),
    });
    await patchIssue(f, normal, { status: "done" });
    await waitForChildCompletionToCoalesce(f, parent.runId, normal);

    expect(childSnapshot(await readRun(parent.runId))).toEqual({
      completedChildIssueId: normal,
      childIssueIds: [quarantined, normal],
      summaryIds: [quarantined, normal],
      summaries: [
        { id: quarantined, summary: LOW_TRUST_QUARANTINED_BODY },
        { id: normal, summary: "Trusted report." },
      ],
    });
  }, 60_000);
});
