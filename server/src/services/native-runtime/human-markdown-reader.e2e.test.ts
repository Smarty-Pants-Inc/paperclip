import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { eq } from "drizzle-orm";
import type { Request, Response } from "express";
import { issueRoutes } from "../../routes/issues.js";
import { documentService } from "../documents.js";
import { expect, it, vi } from "vitest";
import * as chat from "chat";
import { logger } from "../../middleware/logger.js";
import * as secretRedaction from "../run-secret-redaction.js";
import { REDACTED_EVENT_VALUE } from "../../redaction.js";
import { claimFirstTurnQueuedInput } from "./first-turn-queued-input.js";

// Keep the real parser for every delivery; only the explicit throw probe below
// substitutes its failure. This also records any parser work under DB locks.
vi.mock("chat", async importOriginal => {
  const actual = await importOriginal<typeof import("chat")>();
  return { ...actual, parseMarkdown: vi.fn(actual.parseMarkdown) };
});
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { prepareHeartbeatTaskContext } from "../heartbeat/task-context.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { buildNativeModelEnvelope, type NativeSession, type NativeSessionBackend } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { assertCurrentWakeCommentsRead, readCurrentWakeComments, resolveCurrentWakeCommentsBinding } from "./current-wake-comments.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { PaperclipRunnerSemanticAuthority } from "./runner-semantic-authority.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { readUnreadSteeredMessages } from "./unread-steered-messages.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { buildNativeSessionHandoff } from "./native-session-handoff.js";
import { createQueuedCommentSteeringAdapter, readBoardQueuedComments } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { createSteerQueuedComment } from "../../modules/wake-queue/application/queued-comment-use-cases.js";

// smarty-dev#4605: the composer must escape literal Markdown for the page, not for the agent.
// Real DB -> production task/wake readers -> native execution input -> Runner's model envelope.
// No HTTP app server, live model or replacement prompt renderer is involved.
// Queued/steered delivery uses the executor's provider-backend seam ONLY to capture
// actual turn.start / turn.steer messages. All reader, queue and Runner code is real.
it("delivers composer-stored human literals to the Runner without changing code, formatting, storage or agent messages", async () => {
  const temporary = await startEmbeddedPostgresTestDatabase("human-markdown-reader-");
  const db = createDb(temporary.connectionString);
  let activeTransactions = 0;
  const parseInTransaction: Array<{ chars: number; stack?: string }> = [];
  const transact = db.transaction.bind(db);
  db.transaction = ((apply: (tx: any) => Promise<any>, options: any) => transact(async tx => {
    activeTransactions++;
    try { return await apply(tx); } finally { activeTransactions--; }
  }, options)) as typeof db.transaction;
  const realParse = (await vi.importActual<typeof import("chat")>("chat")).parseMarkdown;
  vi.mocked(chat.parseMarkdown).mockImplementation(body => {
    if (activeTransactions) parseInTransaction.push({ chars: body.length, stack: new Error("parse under transaction probe").stack });
    return realParse(body);
  });
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const samples = [
    ["*not bold*", "\\*not bold\\*"],
    ["# not a heading", "\\# not a heading"],
    ["[x]", "\\[x]"],
    ["2 * 3 = 6", "2 \\* 3 = 6"],
    ["`\\*`", "`\\*`"],
    ["**x**", "**x**"],
    ["```text\n\\* \\# \\[x] \\=\n```", "```text\n\\* \\# \\[x] \\=\n```"],
    ["    \\* indented code\n", "    \\* indented code\n"],
    ["> ~~~text\n> \\* quoted code\n> ~~~", "> ~~~text\n> \\* quoted code\n> ~~~"],
    ["- ```text\n  \\* list code\n  ```", "- ```text\n  \\* list code\n  ```"],
    ["`` `\\*` `` and *literal*", "`` `\\*` `` and \\*literal\\*"],
    ["unmatched ` and *literal*", "unmatched ` and \\*literal\\*"],
    ["\\q non-punctuation \\é", "\\q non-punctuation \\é"],
    ["&amp; **real bold**", "&amp; **real bold**"],
    ["<code>\\*</code>", "<code>\\*</code>"],
    ['<span title="\\*">\\* <i>\\#</i></span> and *outside*', '<span title="\\*">\\* <i>\\#</i></span> and \\*outside\\*'],
    ["<div>\n\\* \\# \\[x]\n</div>", "<div>\n\\* \\# \\[x]\n</div>"],
    ["typed backslash \\ remains one", "typed backslash \\\\ remains one"],
    ['[literal *label*](http://a.b/c\\)d "a\\\"b") and ![image *label*](http://a.b/c\\)d "a\\\"b")', '[literal \\*label\\*](http://a.b/c\\)d "a\\\"b") and ![image \\*label\\*](http://a.b/c\\)d "a\\\"b")'],
    ['[ref]: http://a.b/c\\)d "a\\\"b"\n\n[use *label*][ref]', '[ref]: http://a.b/c\\)d "a\\\"b"\n\n[use \\*label\\*][ref]'],
    ["\\&amp; \\&#35; \\&#x2A; &notAnEntity;", "\\&amp; \\&#35; \\&#x2A; \\&notAnEntity;"],
  ] as const;
  const punctuation = Array.from({ length: 94 }, (_, index) => String.fromCharCode(index + 33))
    .filter(character => !/[A-Za-z0-9]/.test(character));
  const expected = samples.map(([typed]) => typed).join("\n\n") + "\n\n" + punctuation.join(" ");
  const stored = samples.map(([, markdown]) => markdown).join("\n\n") + "\n\n" + punctuation.map(character => `\\${character}`).join(" ");
  const record: Record<string, unknown> = { stored, expected, samples };
  try {
    await db.insert(companies).values({ id: companyId, name: "Markdown reader", issuePrefix: "MDR" });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Reader", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).returning();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Read the person's message", identifier: "MDR-1",
      status: "in_progress", workMode: "standard", priority: "medium", issueNumber: 1, assigneeAgentId: agentId }).returning();
    const [human, agentComment] = await db.insert(issueComments).values([
      { companyId, issueId, authorType: "user", authorUserId: "board", bodyFormat: "board_markdown", body: stored, createdAt: new Date(1000) },
      { companyId, issueId, authorType: "agent", authorAgentId: agentId, body: stored, createdAt: new Date(2000) },
    ]).returning();
    const snapshot = { issueId, wakeReason: "issue_commented", wakeCommentId: human.id, wakeCommentIds: [human.id] };
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "assignment", contextSnapshot: snapshot }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const context: Record<string, unknown> = { ...snapshot };
    await prepareHeartbeatTaskContext(db, { run, agent, task: { issueRef: issue, issueContext: issue as never, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {} },
      services: { issuesSvc: { getAncestors: async () => [] }, getPinnedSkillTestContext: async () => null } });
    record.preparedContext = context;
    expect.soft(context.paperclipWakeComment).toMatchObject({ body: expected });
    expect.soft(context.executionContinuation).toMatchObject({ messages: [
      { id: human.id, body: expected }, { id: agentComment.id, body: stored },
    ] });
    const wake = await buildPaperclipWakePayload({ db, companyId, contextSnapshot: snapshot, issueSummary: issue, retainFullCommentBodies: true });
    const args = { companyId, agentId, runId, issue, taskPrompt: String(context.paperclipTaskMarkdownAssignment), provider: "pi_rpc" as const,
      normalizedSessionId: "reader-session", workspace: { id: randomUUID(), cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      runtimeContext: nativeRuntimeContextFixture(), completionContract: { id: "read", sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Read the message", criteria: [{ id: "read", requirement: "Read the message" }] } } };
    const fresh = buildNativeModelEnvelope(buildNativeExecutionInput({ ...args, wakePayload: wake }));
    const resumed = buildNativeModelEnvelope(buildNativeExecutionInput({ ...args, wakePayload: wake, resumedSession: true,
      previousTurn: { runId: randomUUID(), task: issue } }), { resumedSession: true });
    record.freshModelEnvelope = fresh;
    record.resumedModelEnvelope = resumed;
    expect.soft(fresh.task.prompt).toContain(expected.trim());
    expect.soft(resumed).toMatchObject({ schema: "paperclip.native-continuation.v1", events: expected });
    const agentWake = await buildPaperclipWakePayload({ db, companyId, issueSummary: issue,
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentIds: [agentComment.id] }, retainFullCommentBodies: true });
    record.agentWake = agentWake;
    expect.soft(agentWake).toMatchObject({ comments: [{ body: stored, fullBody: stored }] });

    // Overflow retrieval and both native task-history tools must agree with inline delivery.
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...snapshot, paperclipWake: { ...wake, externalChatProvider: "slack", checkedOutByHarness: true, fallbackFetchNeeded: true } } })
      .where(eq(heartbeatRuns.id, runId));
    const binding = { companyId, issueId, runId, agentId };
    const readerBinding = await resolveCurrentWakeCommentsBinding(db, binding);
    expect(readerBinding).not.toBeNull();
    const page = await readCurrentWakeComments(db, readerBinding!, {});
    record.currentWakePage = page;
    expect.soft(page.comments).toMatchObject([{ bodyChunk: expected, bodyComplete: true }]);
    await assertCurrentWakeCommentsRead(db, binding, readerBinding);
    const tool = await new PaperclipRunnerToolAuthority(db, binding).execute({ tool: "get_task_history", callId: randomUUID(), arguments: {} });
    record.toolHistory = tool;
    expect.soft(tool).toMatchObject({ comments: [{ body: expected }, { body: stored }] });
    const semantic = await new PaperclipRunnerSemanticAuthority(db, binding).dispatch({ callId: randomUUID(), operationId: "get_task_history", input: {},
      correlation: { runId, normalizedSessionId: "reader-session", turnId: "history", itemId: "history" } });
    record.semanticHistory = semantic;
    expect.soft(semantic).toMatchObject({ ok: true, value: { comments: [{ body: expected }, { body: stored }] } });
    const saved = await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.id, human.id));
    record.saved = saved;
    expect.soft(saved).toEqual([{ body: stored }]);

    // First-turn queued drain and mid-run steering share a real active native run.
    // No input renderer, queue adapter, delivery function or Runner runtime is mocked.
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Reader owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });

    // Agent-key and board route reads: inject only the authenticated actor
    // shape, never a real token. Execute real route authorization/read logic,
    // without opening an HTTP listener or substituting the comment service.
    const docs = documentService(db);
    const [humanDoc, agentDoc] = await Promise.all([
      docs.upsertIssueDocument({ issueId, key: "literal-user", format: "markdown", bodyFormat: "board_markdown", body: stored, createdByUserId: userId } as any),
      docs.upsertIssueDocument({ issueId, key: "literal-agent", format: "markdown", body: stored, createdByAgentId: agentId, createdByRunId: runId }),
    ]);
    const router = issueRoutes(db, {} as never);
    const readApi = async (path: string, reader: "agent" | "mcp" | "board" | "api", params: Record<string, string> = {}, query: Record<string, string> = {}, method = "GET", data: Record<string, unknown> = {}) => {
      const route = router.stack.find(layer => layer.route?.path === path
        && (layer.route as unknown as { methods: Record<string, boolean> }).methods[method.toLowerCase()])?.route;
      if (!route) throw new Error(`Missing production route: ${path}`);
      const membership = { companyId, status: "active", membershipRole: "member" };
      const actor: Request["actor"] = reader === "agent"
        ? { type: "agent", source: "agent_key", companyId, agentId, runId, onBehalfOfUserId: userId, onBehalfOfMemberships: [membership] }
        : { type: "board", source: reader === "mcp" ? "mcp_oauth" : reader === "api" ? "board_key" : "session", userId, companyIds: [companyId], memberships: [membership] };
      let body: any, status = 200;
      const req = { method, params: { id: issueId, ...params }, query, body: data, actor, headers: {}, get: () => undefined } as unknown as Request;
      const res = { status(code: number) { status = code; return this; }, json(value: unknown) { body = value; return this; } } as unknown as Response;
      await route.stack.at(-1)!.handle(req, res, (error: unknown) => { if (error) throw error; });
      expect(status).toBe(method === "POST" ? 201 : 200);
      return body;
    };
    record.apiReads = [];
    for (const reader of ["agent", "mcp", "board"] as const) {
      const comments = await readApi("/issues/:id/comments", reader, {}, { order: "asc" });
      const recent = await readApi("/issues/:id/recent-comments", reader);
      const single = await readApi("/issues/:id/comments/:commentId", reader, { commentId: human.id });
      const heartbeat = await readApi("/issues/:id/heartbeat-context", reader, {}, { wakeCommentId: human.id });
      const document = await readApi("/issues/:id/documents/:key", reader, { key: "literal-user" });
      const agentDocument = await readApi("/issues/:id/documents/:key", reader, { key: "literal-agent" });
      (record.apiReads as unknown[]).push({ reader, comments, recent, single, heartbeat, document, agentDocument });
      const body = reader === "board" ? stored : expected;
      expect.soft(comments).toMatchObject([{ id: human.id, body }, { id: agentComment.id, body: stored }]);
      expect.soft(recent.comments).toEqual(expect.arrayContaining([expect.objectContaining({ id: human.id, body }), expect.objectContaining({ id: agentComment.id, body: stored })]));
      expect.soft(single).toMatchObject({ id: human.id, body });
      expect.soft(heartbeat.wakeComment).toMatchObject({ id: human.id, body });
      expect.soft(document).toMatchObject({ body: stored });
      expect.soft(agentDocument).toMatchObject({ body: stored });
    }
    for (const key of ["literal-user", "literal-agent"]) {
      const body = stored;
      const nativeDoc = await new PaperclipRunnerToolAuthority(db, binding).execute({ tool: "read_document", callId: randomUUID(), arguments: { key } });
      const semanticDoc = await new PaperclipRunnerSemanticAuthority(db, binding).dispatch({ callId: randomUUID(), operationId: "read_document", input: { key },
        correlation: { runId, normalizedSessionId: "reader-session", turnId: "documents", itemId: key } });
      record[key] = { nativeDoc, semanticDoc };
      expect.soft(nativeDoc).toMatchObject({ document: { body } });
      expect.soft(semanticDoc).toMatchObject({ ok: true, value: { document: { body } } });
      expect((await docs.getIssueDocumentByKey(issueId, key))!.body).toBe(stored);
    }
    // Review: an editing reader must never receive a lossy projection.
    const editable = await readApi("/issues/:id/documents/:key", "agent", { key: "literal-user" });
    await docs.upsertIssueDocument({ issueId, key: "literal-user", format: "markdown", body: editable.body,
      baseRevisionId: editable.latestRevisionId, createdByAgentId: agentId, createdByRunId: runId });
    const savedBack = (await docs.getIssueDocumentByKey(issueId, "literal-user"))!.body;
    record.documentSaveBack = { read: editable.body, stored: savedBack, byteIdentical: savedBack === stored };
    expect.soft(savedBack).toBe(stored);
    // Restore a board-editor revision so prompt-only document context remains exercised.
    const latest = (await docs.getIssueDocumentByKey(issueId, "literal-user"))!;
    await docs.upsertIssueDocument({ issueId, key: "literal-user", format: "markdown", bodyFormat: "board_markdown", body: stored,
      baseRevisionId: latest.latestRevisionId, createdByUserId: userId } as any);
    record.documentStore = [humanDoc.document, agentDoc.document];
    const channelText = String.raw`sed 's/\./,/g'; C:\Users\me\.ssh`;
    const rawWriters = ["telegram", "slack", "discord", "teams", "imessage", "api", "cli", "history"];
    const rawRows = await db.insert(issueComments).values(rawWriters.map((source, index) => ({ companyId, issueId,
      authorType: "user" as const, authorUserId: userId, body: `${source}: ${channelText}`, createdAt: new Date(3000 + index) }))).returning();
    record.rawWriters = [];
    for (const row of rawRows) {
      const received = await readApi("/issues/:id/comments/:commentId", "agent", { commentId: row.id });
      (record.rawWriters as unknown[]).push({ stored: row.body, received: received.body });
      expect.soft(received.body).toBe(row.body);
    }
    // Exercise the actual write-side route: an explicit editor flag is accepted
    // only on board sessions. API keys and omitted flags never establish encoding.
    const [writerIssue] = await db.insert(issues).values({ companyId, title: "Writer provenance", status: "backlog", workMode: "standard",
      issueNumber: 3, responsibleUserId: userId }).returning();
    record.writeSide = [];
    for (const [writer, flag] of [["board", true], ["board", false], ["api", true], ["api", false]] as const) {
      const comment = await readApi("/issues/:id/comments", writer, { id: writerIssue.id }, {}, "POST", {
        body: "\\*literal\\*", ...(flag ? { bodyFormat: "board_markdown" } : {}), clientRequestId: randomUUID(),
      });
      const [saved] = await db.select().from(issueComments).where(eq(issueComments.id, comment.id));
      const wake = await buildPaperclipWakePayload({ db, companyId, issueSummary: writerIssue,
        contextSnapshot: { issueId: writerIssue.id, wakeReason: "issue_commented", wakeCommentIds: [comment.id] }, retainFullCommentBodies: true });
      const expectedFormat = writer === "board" && flag ? "board_markdown" : null;
      (record.writeSide as unknown[]).push({ writer, flag, stored: saved.body, bodyFormat: saved.bodyFormat ?? null, wake });
      expect.soft(saved.bodyFormat ?? null).toBe(expectedFormat);
      expect.soft(wake?.comments?.[0]?.body).toBe(expectedFormat ? "*literal*" : "\\*literal\\*");
    }
    const stallShapes = ["<div " + " ".repeat(200_000) + ">\n\\*\n</div>", "- \\*\n".repeat(8000)];
    record.largeBodies = [];
    for (const body of stallShapes) {
      const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
        bodyFormat: "board_markdown", body }).returning();
      const start = performance.now();
      const received = await readApi("/issues/:id/comments/:commentId", "agent", { commentId: row.id });
      const ms = performance.now() - start;
      (record.largeBodies as unknown[]).push({ chars: body.length, ms, unchanged: received.body === body });
      expect.soft(received.body).toBe(body);
      expect.soft(ms).toBeLessThan(500);
      await db.delete(issueComments).where(eq(issueComments.id, row.id));
    }
    // Cutting a code span before parsing would turn its interior into ordinary text.
    const cutBody = "`" + "x".repeat(2896) + "\\*" + "x".repeat(300) + "`" + "y".repeat(1600);
    const [cutComment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      bodyFormat: "board_markdown", body: cutBody }).returning();
    const cutHandoff = await buildNativeSessionHandoff({ db, companyId, issueId, agentId, before: new Date(), mode: "bounded" });
    const cutPacket = JSON.parse(cutHandoff!.slice(cutHandoff!.lastIndexOf("\n") + 1));
    const cutEntry = cutPacket.entries.find((entry: any) => entry.id === cutComment.id);
    record.handoffCut = { stored: cutBody, entry: cutEntry };
    expect.soft(cutEntry).toMatchObject({ body: cutBody.slice(0, 2900) + "\n[content omitted]\n" + cutBody.slice(-900), truncated: true });
    await db.delete(issueComments).where(eq(issueComments.id, cutComment.id));
    for (const row of rawRows) await db.delete(issueComments).where(eq(issueComments.id, row.id));
    const [deliveryIssue] = await db.insert(issues).values({ companyId, title: "Read queued and steered messages", identifier: "MDR-2",
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 2 }).returning();
    const [deliveryRun] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: deliveryIssue.id, responsibleUserId: userId, invocationSource: "assignment", contextSnapshot: { issueId: deliveryIssue.id } }).returning();
    await db.update(issues).set({ executionRunId: deliveryRun.id }).where(eq(issues.id, deliveryIssue.id));
    const native = await prepareNativeHeartbeatRun({ db, run: deliveryRun, issue: deliveryIssue, environmentLeaseId: randomUUID() });
    await db.insert(nativeRunFinalizations).values({ runId: deliveryRun.id, companyId, issueId: deliveryIssue.id, phase: "observed" });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, deliveryIssue.id));
    const execution = buildNativeExecutionInput({ ...args, runId: deliveryRun.id, issue: deliveryIssue, taskPrompt: "Read the opening request.",
      normalizedSessionId: native.normalizedSessionId, workspace: { ...args.workspace, cwd: process.env.TMPDIR ?? "/tmp" },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(deliveryIssue, { revision: contract.revision }) } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, deliveryRun.id));
    const queueMessage = async () => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: deliveryIssue.id, authorType: "user", authorUserId: userId, bodyFormat: "board_markdown", body: stored }).returning();
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: deliveryIssue.id, commentId: comment.id, mutation: "comment", _paperclipWakeContext: {
          issueId: deliveryIssue.id, wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] } } }).returning();
      return { comment, wake };
    };
    const queued = await queueMessage();
    let release!: () => void, started!: () => void;
    const end = new Promise<void>(resolve => { release = resolve; });
    const submitted = new Promise<void>(resolve => { started = resolve; });
    const identity = { companyId, agentId, issueId: deliveryIssue.id, runId: deliveryRun.id, sessionId: native.normalizedSessionId };
    let activeTurnId: string | null = null;
    let startedTurn: Parameters<NativeSession["startTurn"]>[0] | undefined;
    let steeredTurn: Parameters<NonNullable<NativeSession["steer"]>>[0] | undefined;
    const capabilities = { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity, capabilities: async () => capabilities,
      async *events() { await end; }, async result() { return null; },
      async close() { activeTurnId = null; release(); },
      async snapshot() { return { backendKind: "mock", sessionId: "reader-capture", identity, providerSessionId: "reader-provider",
        cursor: "0", activeTurnId, pendingRuntimeRequests: [], lineage: [], workingDirectory: execution.workspace.cwd }; },
      async startTurn(turn) { startedTurn = turn; activeTurnId = "reader-turn"; started(); return { turnId: activeTurnId }; },
      async steer(turn) { steeredTurn = turn; },
    };
    const backend = {
      async descriptor() { return { kind: "mock", name: "reader-input-capture", version: "1", capabilities,
        runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
      async openSession() { return session; },
      // This capture backend adds no provider-specific fields, skills or wrapping.
      nativeTurnBudgetAdditions: () => ({}),
    } satisfies NativeSessionBackend & { nativeTurnBudgetAdditions(): object };
    const running = executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId, sessionContinuity: "paperclip" });
    // Keep the rejection observed while waiting; finally always joins the owned run.
    const settled = running.then(value => ({ value }), error => ({ error: String(error) }));
    try {
      await Promise.race([submitted, settled.then(value => { throw new Error(`Native run ended before turn.start: ${JSON.stringify(value)}`); })]);
      const queuedEnvelope = JSON.parse(startedTurn!.message.text);
      record.queuedDrain = { commentId: queued.comment.id, modelEnvelope: queuedEnvelope };
      expect.soft(queuedEnvelope.task.prompt).toContain(expected);
      expect.soft(queuedEnvelope.task.prompt).not.toContain(stored);
      const [claimed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, deliveryRun.id));
      expect(claimed.contextSnapshot).toMatchObject({ firstTurnQueuedInput: { commentIds: [queued.comment.id] } });

      const steered = await queueMessage();
      const actor = { actorType: "user" as const, actorId: userId, agentId: null, runId: null, agentApiKeyId: null };
      const [activeRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, deliveryRun.id));
      const queue = await readBoardQueuedComments({ executor: db, issue: deliveryIssue, activeRun, actor,
        queueState: { wake: steered.wake, state: "deferred", queueRun: null } });
      expect(queue.entries).toMatchObject([{ comment: { id: steered.comment.id, body: stored } }]); // page keeps Markdown
      const ack = await createSteerQueuedComment(createQueuedCommentSteeringAdapter(db))({ issue: deliveryIssue, actor,
        queueId: steered.wake.id, revision: queue.revision, commentId: steered.comment.id, targetRunId: deliveryRun.id });
      record.steering = { commentId: steered.comment.id, message: steeredTurn, acknowledgement: ack };
      expect.soft(steeredTurn).toMatchObject({ turnId: "reader-turn", message: { role: "user", text: expected } });
      expect(ack).toMatchObject({ turnId: "reader-turn", duplicate: false });
      const [storedSteer] = await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.id, steered.comment.id));
      expect(storedSteer.body).toBe(stored);
    } finally {
      release();
      record.nativeRunSettlement = await settled;
    }

    // Restart recovery re-reads the authoritative stored comment, not the earlier projection.
    await appendHeartbeatRunEvent(db, { companyId, runId, agentId, eventType: "item.completed",
      nativeSource: { sourceInstanceId: "interrupted-reader", sourceEventId: randomUUID(), sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: {} },
      payload: { prpEvent: { turnId: "interrupted", itemId: `interrupted:steer:${human.id}`, payload: { kind: "steering_acknowledgement" } } } });
    const unread = await readUnreadSteeredMessages(db, { companyId, runId, issueId });
    record.unreadSteering = unread;
    expect.soft(unread).toEqual([{ id: human.id, text: expected }]);
    record.parseInTransaction = parseInTransaction;
    expect.soft(parseInTransaction).toEqual([]);
    // Explicit parser-failure boundary: both reads return stored bytes, one
    // process warning, and no comment contents or exception payload in the log.
    const [throwRow] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      bodyFormat: "board_markdown", body: "\\*fallback\\*" }).returning();
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
    const failures: unknown[] = [];
    try {
      for (let i = 0; i < 2; i++) {
        vi.mocked(chat.parseMarkdown).mockImplementationOnce(() => { throw new Error("parser failure probe"); });
        try {
          const received = await readApi("/issues/:id/comments/:commentId", "agent", { commentId: throwRow.id });
          failures.push({ body: received.body });
          expect.soft(received.body).toBe(throwRow.body);
        } catch (error) {
          failures.push({ threw: String(error) });
          expect.soft(String(error)).toBe("no parser exception may escape");
        }
      }
      record.parseFallback = { reads: failures, warnings: warn.mock.calls };
      expect.soft(warn).toHaveBeenCalledTimes(1);
    } finally {
      warn.mockRestore();
      vi.mocked(chat.parseMarkdown).mockImplementation(realParse);
      await db.delete(issueComments).where(eq(issueComments.id, throwRow.id));
    }
    for (const mode of ["whole", "bounded"] as const) {
      const handoff = await buildNativeSessionHandoff({ db, companyId, issueId, agentId, before: new Date(), mode });
      const packet = JSON.parse(handoff!.slice(handoff!.lastIndexOf("\n") + 1));
      record[`${mode}Handoff`] = packet;
      expect.soft(packet.entries).toEqual(expect.arrayContaining([
        expect.objectContaining({ id: human.id, body: expected }), expect.objectContaining({ id: agentComment.id, body: stored }),
        expect.objectContaining({ id: humanDoc.document.id, kind: "document", body: expected }), expect.objectContaining({ id: agentDoc.document.id, kind: "document", body: stored }),
      ]));
    }
  } finally {
    const artifactDir = process.env.PAPERCLIP_TEST_ARTIFACT_DIR;
    if (artifactDir) {
      await mkdir(artifactDir, { recursive: true });
      await writeFile(join(artifactDir, "agent-input.json"), JSON.stringify(record, null, 2));
    }
    await db.$client.end({ timeout: 0 });
    await temporary.cleanup();
  }
}, 120_000);

it("keeps synthetic registered values redacted after queued-input and handoff decoding", async () => {
  const temporary = await startEmbeddedPostgresTestDatabase("markdown-redaction-order-");
  const db = createDb(temporary.connectionString);
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), userId = randomUUID();
  const synthetic = '*synthetic-"quoted"-redaction*';
  const stored = String.raw`\*synthetic-\"quoted\"-redaction\*`;
  const redact = <T>(value: T): T => secretRedaction.redactRegisteredSecretValues(value, [synthetic]);
  const originalRegistry = secretRedaction.createRunSecretRedactionRegistry;
  // Only the secret-provider/registry seam is synthetic; use the real exact-value
  // redactor and production DB, claim, handoff, parser and rendering paths.
  const registry = vi.spyOn(secretRedaction, "createRunSecretRedactionRegistry").mockImplementation(connection => ({
    ...originalRegistry(connection),
    redactForIssue: async <T>(_company: string, _issue: string, value: T) => redact(value),
    redactorForIssue: async () => redact,
  }));
  const record: Record<string, unknown> = { synthetic: true, stored };
  try {
    await db.insert(companies).values({ id: companyId, name: "Synthetic redaction ordering", issuePrefix: "MDS" });
    await db.insert(authUsers).values({ id: userId, name: "Synthetic owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", status: "running", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Synthetic redaction order", identifier: "MDS-1", issueNumber: 1,
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      responsibleUserId: userId, invocationSource: "assignment", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", bodyFormat: "board_markdown", body: stored }).returning();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: comment.id, mutation: "comment",
        _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] } } });
    const queued = await claimFirstTurnQueuedInput(db, { companyId, agentId, issueId, runId });
    const replay = await claimFirstTurnQueuedInput(db, { companyId, agentId, issueId, runId });
    const handoff = await buildNativeSessionHandoff({ db, companyId, agentId, issueId, before: new Date(), mode: "whole" });
    const packet = JSON.parse(handoff!.split("\n").at(-1)!);
    record.queued = queued; record.replay = replay; record.handoff = packet;
    expect.soft(queued).toContain(REDACTED_EVENT_VALUE);
    expect.soft(queued).not.toContain(synthetic);
    expect.soft(replay).toBe(queued);
    expect.soft(packet.entries.find((entry: { id: string }) => entry.id === comment.id)?.body).toBe(REDACTED_EVENT_VALUE);
    expect.soft((await db.select().from(issueComments).where(eq(issueComments.id, comment.id)))[0].body).toBe(stored);
  } finally {
    registry.mockRestore();
    if (process.env.PAPERCLIP_TEST_ARTIFACT_DIR) {
      await mkdir(process.env.PAPERCLIP_TEST_ARTIFACT_DIR, { recursive: true });
      await writeFile(join(process.env.PAPERCLIP_TEST_ARTIFACT_DIR, "redaction-order.json"), JSON.stringify(record, null, 2));
    }
    await db.$client.end({ timeout: 0 });
    await temporary.cleanup();
  }
}, 120_000);
