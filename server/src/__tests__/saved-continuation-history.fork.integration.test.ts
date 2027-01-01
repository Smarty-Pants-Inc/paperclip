import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { agentRoutes } from "../routes/agents.js";
import { beforeEach, expect, it } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { preparedContextSnapshot, storedContinuationProjection, storedRevisionSha256 } from "../services/withheld-answers.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a long task's saved continuation", () => {
  const ctx = useEmbeddedPostgres("saved-continuation-history-");
  beforeEach(() => {
    const home = createIsolatedTestHome();
    const previous = process.env.PAPERCLIP_HOME;
    const sharing = process.env.PAPERCLIP_SHARE_SAVED_HISTORY;
    process.env.PAPERCLIP_HOME = home.home;
    process.env.PAPERCLIP_SHARE_SAVED_HISTORY = "true";
    return () => {
      if (sharing === undefined) delete process.env.PAPERCLIP_SHARE_SAVED_HISTORY;
      else process.env.PAPERCLIP_SHARE_SAVED_HISTORY = sharing;
      if (previous === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    };
  });

  async function task() {
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Saved history");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), first = randomUUID(), prior = randomUUID();
    const scope = { companyId, issueId, agentId, runId };
    const nativeSessionId = randomUUID(), nativeProviderSessionId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "running", adapterType: "paperclip_runner" });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Report", description: "Write a report.",
      status: "in_progress", assigneeAgentId: agentId }).returning();
    const base = { companyId, agentId, nativeSessionId, nativeIssueId: issueId, issueId, scopeKind: "issue" as const,
      invocationSource: "on_demand" as const, runtimeMode: "native" as const, contextSnapshot: { issueId } };
    const late = randomUUID(), receiptId = randomUUID();
    const result = { text: "Results ".repeat(8000) + late };
    const body = "Progress ".repeat(8000) + late;
    const old = new Date(Date.now() - 100_000);
    const [request, report] = await db.insert(issueComments).values([
      { companyId, issueId, authorUserId: userId, body: "The first request, still owed in full.", createdAt: old },
      { companyId, issueId, authorAgentId: agentId, body },
    ]).returning();
    await db.insert(heartbeatRuns).values({ ...base, id: first, createdAt: old, finishedAt: old, status: "succeeded",
      resultJson: { apiToolReceipts: { [receiptId]: { operationId: "GET /api/issues/{id}", state: "completed", result } } } });
    await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: first, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", continuationPolicy: "wake_assignee",
      resolvedByUserId: userId, resolvedAt: old, payload: { version: 1, questions: [] },
      result: { version: 1, answers: [{ questionId: "format", optionIds: [], otherText: "Write it in blue." }] } });
    const build = (context: Record<string, unknown>, previousContextRunId?: string, native = false) =>
      buildExecutionContinuation({ db, ...scope, context, summary: null, exposeLowTrustRaw: false, previousContextRunId,
        ...(native ? { nativeSessionId, nativeProviderSessionId } : {}) });
    const full = await build({ issueId });
    const nativeContinuationReadState = { nativeSessionId, providerSessionId: nativeProviderSessionId, readCommentIds: [] };
    const legacy = { issueId, nativeContinuationReadState, executionContinuation: { ...full, storedRevisions: {
      messages: Object.fromEntries(full.messages.map(m => [m.id, storedRevisionSha256(m.body)])),
    } } };
    const save = (id: string, contextSnapshot: Record<string, unknown>) =>
      db.update(heartbeatRuns).set({ contextSnapshot }).where(eq(heartbeatRuns.id, id));
    await save(first, legacy);
    await db.insert(heartbeatRuns).values({ ...base, id: prior, status: "succeeded", finishedAt: new Date(),
      runnerProfileJson: { nativeDeliveredContinuationMessages: { [report!.id]: report!.updatedAt.toISOString() } } });
    await db.insert(heartbeatRunEvents).values([
      { companyId, agentId, runId: prior, seq: 1, eventType: "session.started", payload: { prpEvent: { payload: { providerSessionId: nativeProviderSessionId } } } },
      { companyId, agentId, runId: prior, seq: 2, eventType: "turn.accepted" },
    ]);
    await db.insert(heartbeatRuns).values({ ...base, id: runId, status: "running", startedAt: new Date() });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const snapshot = await preparedContextSnapshot(db, { issueId, nativeContinuationReadState, executionContinuation: full }, { ...scope, runId: prior });
    await save(prior, snapshot);
    const compact = async () => {
      const selected = await storedContinuationProjection(db, full, scope);
      expect(JSON.stringify(selected).length).toBeLessThan(10_000);
      await save(runId, { issueId, executionContinuation: selected });
    };
    return { db, scope, actor, issue: issue!, legacy, first, prior, runId, full, snapshot, compact, save, build, late,
      request: request!, report: report!, nativeSessionId };
  }

  it("keeps both writes complete for older readers unless sharing is explicitly enabled", async () => {
    delete process.env.PAPERCLIP_SHARE_SAVED_HISTORY;
    const t = await task();
    const selected = await storedContinuationProjection(t.db, t.full, t.scope);
    for (const copy of [(t.snapshot as Record<string, unknown>).executionContinuation, selected]) {
      expect(JSON.stringify(copy).includes("historyRef")).toBe(false);
      expect(copy).toEqual(t.legacy.executionContinuation);
    }
  });

  it("serves complete history over HTTP and re-saves it whole after writes are disabled", async () => {
    const t = await task();
    await t.compact();
    process.env.PAPERCLIP_SHARE_SAVED_HISTORY = "false";
    const app = routeApp(t.db, t.actor, agentRoutes);
    const response = await request(app).get(`/api/heartbeat-runs/${t.runId}`).expect(200);
    const served = response.body.contextSnapshot.executionContinuation;
    expect(served.messages.find((m: { id: string }) => m.id === t.report.id).body === t.report.body).toBe(true);
    expect(served.completedActions).toEqual(t.full.completedActions);
    const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    const copy = await preparedContextSnapshot(t.db, run!.contextSnapshot!, t.scope);
    expect(JSON.stringify(copy).includes("historyRef")).toBe(false);
    expect((copy as Record<string, unknown>).executionContinuation).toEqual(t.legacy.executionContinuation);
    const selected = await storedContinuationProjection(t.db, run!.contextSnapshot!.executionContinuation, t.scope);
    expect(selected).toEqual(t.legacy.executionContinuation);
  });

  it("stores the original only once across whole-context and selection writes", async () => {
    const t = await task();
    expect(JSON.stringify(t.legacy).length).toBeGreaterThan(130_000);
    expect(JSON.stringify(t.snapshot).length).toBeLessThan(10_000);
    await t.compact();
    const [original] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.first));
    expect(original!.contextSnapshot).toEqual(t.legacy);
    // New text is saved, even when the row id and timestamp still match.
    const updated = "An updated report ".repeat(4000);
    await t.db.update(issueComments).set({ body: updated }).where(eq(issueComments.id, t.report.id));
    const fresh = await t.build({ issueId: t.scope.issueId });
    const copy = await storedContinuationProjection(t.db, fresh, t.scope);
    expect(JSON.stringify(copy).includes(updated)).toBe(true);
  });

  it("carries an old undelivered request and a person's answers whole into the returning conversation", async () => {
    const t = await task();
    const resumed = await t.build({ issueId: t.scope.issueId }, t.prior, true);
    expect(resumed.resumeDelta?.messages.map(m => m.body)).toEqual([t.request.body]);
    expect(resumed.humanResponses).toEqual(t.full.humanResponses);
    expect(JSON.stringify(resumed.humanResponses)).toContain("Write it in blue.");
  });

  it.each(["fresh", "return", "task_retry", "issue_commented"])("sends the identical native prompt on %s", async reason => {
    const t = await task();
    const { companyId, issueId, agentId, runId } = t.scope;
    const context = { issueId, wakeReason: reason, ...(reason === "task_retry" ? { retryOfRunId: t.prior } : {}),
      ...(reason === "issue_commented" ? { wakeCommentId: t.request.id, wakeCommentIds: [t.request.id] } : {}) };
    const shape = { id: issueId, identifier: t.issue.identifier, title: t.issue.title, description: t.issue.description, workMode: "standard" };
    const input = async (saveBeforeRendering: boolean) => {
      const resumed = reason !== "fresh";
      const envelope = await t.build(context, resumed ? t.prior : undefined, resumed);
      const wakePayload = await buildPaperclipWakePayload({ db: t.db, ...t.scope, contextSnapshot: context,
        executionContinuationPromise: Promise.resolve(envelope) });
      if (saveBeforeRendering) {
        const copy = await preparedContextSnapshot(t.db, { ...context, executionContinuation: envelope, paperclipWake: wakePayload }, t.scope);
        expect(JSON.stringify(copy).length).toBeLessThan(32_000);
      }
      const native = buildNativeExecutionInput({ companyId, agentId, runId, issue: shape, taskPrompt: "Write a report.",
        resumedSession: resumed, ...(resumed ? { previousTurn: { runId: t.prior, task: shape } } : {}),
        wakePayload, normalizedSessionId: t.nativeSessionId, provider: "codex",
        workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        completionContract: { id: runId, sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Write a report.", criteria: [{ id: "objective", requirement: "Write a report." }] } },
        runtimeContext: nativeRuntimeContextFixture() });
      return [native.task.prompt, native.continuationPrompt];
    };
    const current = await input(true);
    expect(current[0]).toContain(t.request.body);
    await t.save(t.prior, t.legacy);
    expect(await input(false)).toEqual(current);
  });

  it("reads the exact original history through every full-context page, with late secrets masked", async () => {
    const t = await task();
    await t.compact();
    // Disabling writes must never disable the reader for runs already in progress.
    delete process.env.PAPERCLIP_SHARE_SAVED_HISTORY;
    await t.db.update(issueComments).set({ body: "An edit after admission" }).where(eq(issueComments.id, t.report.id));
    await createRunOutputSecretStore(t.db).registerAll(t.scope.companyId, t.first, [t.late]);
    const authority = new PaperclipRunnerToolAuthority(t.db, t.scope);
    const read = async () => {
      let text = "", offset: number | null = 0, contextDigest: string | undefined;
      while (offset !== null) {
        const page = await authority.execute({ tool: "get_task_context", callId: randomUUID(),
          arguments: { view: "full", offset, contextDigest } }) as { jsonText: string; contextDigest: string; nextOffset: number | null };
        expect(page.jsonText).toBeTypeOf("string");
        text += page.jsonText;
        offset = page.nextOffset;
        contextDigest = page.contextDigest;
      }
      expect(text.includes(t.late)).toBe(false);
      return JSON.parse(text).executionContinuation as ExecutionContinuationEnvelope;
    };
    const served = await read();
    expect(served.messages.find(m => m.id === t.report.id)?.body.startsWith("Progress ")).toBe(true);
    const stranger = new PaperclipRunnerToolAuthority(t.db, { ...t.scope, agentId: randomUUID() });
    await expect(stranger.execute({ tool: "get_task_context", callId: randomUUID(), arguments: { view: "full" } }))
      .rejects.toThrow("paperclip_runner_tool_binding_not_authorized");
    await t.save(t.runId, t.legacy);
    expect(served).toEqual(await read());
  }, 60_000);

  it.each(["different task", "changed text"])("refuses a mismatched saved source: %s", async fault => {
    const t = await task();
    await t.compact();
    if (fault === "different task") {
      const [other] = await t.db.insert(issues).values({ companyId: t.scope.companyId, title: "Other" }).returning();
      await t.save(t.first, { ...t.legacy, executionContinuation: { ...t.full, issueId: other!.id } });
    } else {
      await t.save(t.first, { ...t.legacy, executionContinuation: { ...t.full,
        messages: t.full.messages.map(m => ({ ...m, body: "A different revision" })) } });
    }
    const authority = new PaperclipRunnerToolAuthority(t.db, t.scope);
    await expect(authority.execute({ tool: "get_task_context", callId: randomUUID(), arguments: { view: "full" } }))
      .rejects.toThrow(/saved_(message|action)_unavailable/);
  });

  it.each(["changed", "out of scope", "missing"])("saves inline instead of propagating a bad source: %s", async fault => {
    const t = await task();
    expect(JSON.stringify(t.snapshot)).toContain("historyRef");
    const changed = { ...t.full, messages: t.full.messages.map(m => ({ ...m, body: "Changed" })),
      completedActions: t.full.completedActions!.map(a => ({ ...a, result: "Changed" })) };
    await t.save(t.first, { ...t.legacy, executionContinuation: fault === "missing" ? null
      : fault === "out of scope" ? { ...t.full, issueId: randomUUID() } : changed });
    const copy = await storedContinuationProjection(t.db, t.full, t.scope);
    expect(JSON.stringify(copy).includes("historyRef")).toBe(false);
    expect(copy).toEqual(t.legacy.executionContinuation);
  });

  it("keeps the original when a later run already points to the run being saved", async () => {
    const t = await task();
    expect(JSON.stringify(t.snapshot)).toContain("historyRef");
    const copy = await preparedContextSnapshot(t.db, { issueId: t.scope.issueId, executionContinuation: t.full },
      { ...t.scope, runId: t.first });
    expect(JSON.stringify(copy).includes("historyRef")).toBe(false);
    await t.save(t.first, copy);
    await t.compact();
    const authority = new PaperclipRunnerToolAuthority(t.db, t.scope);
    const page = await authority.execute({ tool: "get_task_context", callId: randomUUID(), arguments: { view: "full" } });
    expect(page).toHaveProperty("jsonText");
  });

  it("delivers an edit equal to the storage placeholder even at the same timestamp", async () => {
    const t = await task();
    const body = "[See saved run]";
    expect(JSON.stringify(t.snapshot)).toContain("historyRef");
    await t.db.update(issueComments).set({ body, updatedAt: t.report.updatedAt }).where(eq(issueComments.id, t.report.id));
    const resumed = await t.build({ issueId: t.scope.issueId }, t.prior);
    expect(resumed.resumeDelta?.messages.map(m => m.body)).toEqual([body]);
  });

  it("retains the v1 revision evidence used by the old reader and still reads old runs", async () => {
    const t = await task();
    const saved = (t.snapshot as Record<string, unknown>).executionContinuation as typeof t.legacy.executionContinuation;
    expect(saved.version).toBe(1);
    expect(saved.storedRevisions).toEqual(t.legacy.executionContinuation.storedRevisions);
    expect(saved.messages.map(m => m.id)).toEqual(t.full.messages.map(m => m.id));
    const delta = async (previous: string) => (await t.build({ issueId: t.scope.issueId }, previous)).resumeDelta?.messages;
    expect(await delta(t.first)).toEqual([]);
    expect(await delta(t.prior)).toEqual([]);
    await t.db.update(issueComments).set({ body: "Edited", updatedAt: t.report.updatedAt }).where(eq(issueComments.id, t.report.id));
    expect((await delta(t.prior))?.map(m => m.body)).toEqual(["Edited"]);
  });
});
