import { createHash, randomUUID } from "node:crypto";
import { desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, assets, cases, companies, createDb, documentAnnotationThreads, documentRevisions, documents, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issueDocuments, issues, issueThreadInteractions } from "@paperclipai/db";
import { caseFactsFingerprint, type CaseExecutionContext } from "../case-context.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { documentService } from "../documents.js";
import { buildPlanReviewContext } from "../plan-review-context.js";
import { buildNativeModelEnvelope } from "../../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { buildPaperclipTaskMarkdown } from "../heartbeat/task-markdown.js";
import { prepareHeartbeatTaskContext } from "../heartbeat/task-context.js";
import { nativeAssignmentDigest, nativeAssignmentDigestToRecord, nativeRunSubmittedTurn, previousNativeTurn } from "../heartbeat/runtime-selection.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { claimFirstTurnQueuedInput } from "./first-turn-queued-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// A KEPT native session already holds the task's history. Its next turn opens with only what the session lacks (the
// compact continuation), not the task's full bounded history again. Built here on the real path: the wake input the
// server builds from the task's rows, then the native input the Runner receives.
describe("the opening of a kept native session's next turn", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID();
  const previousRunId = randomUUID(), runId = randomUUID(), normalizedSessionId = randomUUID();
  const FULL_HISTORY = "FULL_BOUNDED_TASK_HISTORY ".repeat(4_000);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-kept-session-continuation-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Kept session", issuePrefix: "KPT" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", adapterType: "paperclip_runner" });
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function task(workMode: "standard" | "planning" = "standard") {
    const issueId = randomUUID();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, workMode, title: "Bridge", description: "Keep the bridge running.",
      status: "in_progress", priority: "medium", assigneeAgentId: agentId }).returning();
    return issue!;
  }

  /** The native input of the kept session's next turn, from the wake the server builds for this context. */
  async function nextTurn(issue: Awaited<ReturnType<typeof task>>, contextSnapshot: Record<string, unknown>,
    newMessages: Array<{ id: string; body: string; authorType?: string; authorId?: string; createdByRunId?: string | null }>,
    extraWake: Record<string, unknown> = {}, cases: { previous: CaseExecutionContext; current: CaseExecutionContext } | null = null) {
    const messages = newMessages.map(message => ({ id: message.id, body: message.body, authorType: message.authorType ?? "user",
      authorId: message.authorId ?? owner, createdByRunId: message.createdByRunId ?? null, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), deleted: false }));
    // On this line the wake input takes the continuation run preparation built from the run's context snapshot.
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: { issueId: issue.id, ...contextSnapshot,
      executionContinuation: { version: 1, objective: "Keep the bridge running.", messages,
        resumeDelta: { baseRunId: previousRunId, messages } } } });
    const taskShape = { id: issue.id, identifier: issue.identifier, title: issue.title, description: issue.description, workMode: "standard" };
    const shared = {
      companyId, agentId, issue: taskShape, taskPrompt: FULL_HISTORY,
      workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId,
      provider: "codex" as const,
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    };
    // A workflow case's kept session: the previous run's opening carried the case it was handed.
    const previousInput = cases ? buildNativeExecutionInput({ ...shared, runId: previousRunId, caseContext: cases.previous }) : null;
    const input = buildNativeExecutionInput({
      ...shared, runId, resumedSession: true,
      ...(cases ? { caseContext: cases.current } : {}),
      previousTurn: { runId: previousRunId, task: taskShape, ...(previousInput ? { nativeExecutionInput: previousInput } : {}) },
      wakePayload: { ...(wake as Record<string, unknown>), ...extraWake },
    });
    return { wake: wake as Record<string, unknown>, input };
  }
  /** The opening the kept session receives (the compact continuation, else the full bootstrap), against the bootstrap. */
  const recordOpening = (label: string, input: { continuationPrompt?: string | null; task: { prompt: string } }) => {
    const opening = Buffer.byteLength(input.continuationPrompt ?? input.task.prompt, "utf8");
    const bootstrap = Buffer.byteLength(input.task.prompt, "utf8");
    process.stderr.write(`[opening] ${label}: ${opening} bytes; full bootstrap ${bootstrap} bytes\n`);
    expect(opening).toBeLessThan(bootstrap / 10);
  };

  it("opens with the compact continuation when a wake comment is longer than the wake input keeps", async () => {
    const issue = await task();
    const body = `Bridge post: ${"x".repeat(5_000)} END_OF_LONG_COMMENT`;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner, body }).returning();
    const { wake, input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body }]);
    // The wake input cut the comment (so the full wake framing asks for a fallback fetch).
    expect(wake.fallbackFetchNeeded).toBe(true);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    // The whole comment is in it: the continuation carries the comment's own row, not the cut wake copy.
    expect(input.continuationPrompt).toContain("END_OF_LONG_COMMENT");
    expect(input.continuationPrompt).not.toContain("FULL_BOUNDED_TASK_HISTORY");
    recordOpening("long comment", input);
  }, 60_000);

  it("opens a workflow case's hand-over with the compact continuation when the wake input cut its comment", async () => {
    const issue = await task();
    const caseContext = (handoffId: string, instructions: string, phase: string): CaseExecutionContext => {
      const facts = { summary: "Bridge case", fields: {}, documents: [], relatedTasks: [], workProducts: [] };
      return { id: "case", identifier: "KPT-C1", title: issue.title, phase, handoffVersion: phase === "triage" ? 1 : 2,
        taskId: issue.id, issueStatusVersion: 1, factsSha256: caseFactsFingerprint(facts), data: JSON.stringify(facts),
        incomingHandoff: { id: handoffId, commentId: handoffId, fromAgentId: "sender", fromAgentName: "Sender", instructions },
        omitted: false, readPath: "/api/cases/case" };
    };
    const body = `Hand-over: ${"x".repeat(5_000)} END_OF_HANDOVER_COMMENT`;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner, body }).returning();
    const { wake, input } = await nextTurn(issue, { wakeReason: "case_handoff", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body }], {},
      { previous: caseContext("handoff-1", "TRIAGE_INSTRUCTIONS", "triage"), current: caseContext(comment!.id, "VERIFY_INSTRUCTIONS", "verification") });
    expect(wake.fallbackFetchNeeded).toBe(true);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(input.continuationPrompt).toContain("END_OF_HANDOVER_COMMENT");
    expect(input.continuationPrompt).toContain("VERIFY_INSTRUCTIONS");
    expect(input.continuationPrompt).not.toContain("FULL_BOUNDED_TASK_HISTORY");
    recordOpening("case hand-over, long comment", input);
  }, 60_000);

  it("opens with the compact continuation carrying a monitor-due wake's own framing", async () => {
    const issue = await task();
    const { input } = await nextTurn(issue, { wakeReason: "issue_monitor_due", source: "issue.monitor",
      nextCheckAt: new Date().toISOString(), monitorNotes: "Check the bridge's last heartbeat." }, []);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    const opening = JSON.parse(input.continuationPrompt!) as Record<string, unknown>;
    expect(opening.wake).toMatchObject({ reason: "issue_monitor_due" });
    expect(input.continuationPrompt).not.toContain("FULL_BOUNDED_TASK_HISTORY");
    recordOpening("monitor due", input);
  }, 60_000);

  // The compact turn carries no file: a wake comment with an attached file keeps the full framing, which tells the
  // session how to read the file, whether or not the wake input cut the comment.
  it.each([
    ["a short comment", "Here is the receipt."],
    ["a comment longer than the wake input keeps", `Here is the receipt: ${"x".repeat(5_000)} END`],
  ])("keeps the full framing for %s with an attached file", async (_label, body) => {
    const issue = await task();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner, body }).returning();
    const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: `receipts/${randomUUID()}.txt`,
      contentType: "text/plain", byteSize: 12, sha256: "b".repeat(64), originalFilename: "receipt.txt" }).returning();
    await db.insert(issueAttachments).values({ companyId, issueId: issue.id, assetId: asset!.id,
      issueCommentId: comment!.id });
    const { wake, input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body }]);
    expect((wake.comments as Array<{ attachments?: unknown[] }>)[0]!.attachments).toHaveLength(1);
    // The run opens with its task prompt, whose wake section names the file and how to read it (task-markdown).
    expect(input.continuationPrompt).toBeNull();
  }, 60_000);

  // A wake whose batch left a comment out keeps the full framing, which names the cut comment to fetch: the compact turn
  // would carry the comment's text but not its file, which the wake input never looked up.
  it("keeps the full framing when the wake's batch left out a comment that has a file", async () => {
    const issue = await task();
    const posted: Array<{ id: string; body: string }> = [];
    for (let index = 0; index < 9; index += 1) {
      const at = new Date(Date.now() - (9 - index) * 60_000);
      const body = `Short note ${index}`;
      posted.push({ id: (await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner,
        body, createdAt: at, updatedAt: at }).returning())[0]!.id, body });
    }
    const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: `receipts/${randomUUID()}.txt`,
      contentType: "text/plain", byteSize: 12, sha256: "c".repeat(64), originalFilename: "oldest.txt" }).returning();
    await db.insert(issueAttachments).values({ companyId, issueId: issue.id, assetId: asset!.id, issueCommentId: posted[0]!.id });
    const { wake, input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: posted.map(comment => comment.id) }, posted);
    expect((wake.commentWindow as { cutCount: number }).cutCount).toBeGreaterThan(0);
    expect(input.continuationPrompt).toBeNull();
  }, 60_000);

  // Paths that need the full framing for a reason keep it.
  it.each([
    ["an agent-instructions update", { agentInstructionsUpdate: "Your instructions changed." }],
    ["a recovery wake", { recovery: { cause: "process_lost", attemptCount: 1 } }],
  ])("keeps the full framing for %s", async (_label, extraWake) => {
    const issue = await task();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner,
      body: "Short follow-up." }).returning();
    const { input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body: "Short follow-up." }], extraWake);
    expect(input.continuationPrompt).toBeNull();
  }, 60_000);

  // A kept session over several runs: each run's delta holds only what the session has not received, whether the run
  // before it opened with the compact delta or with the full history. Pi's runs record their accepted turn and the
  // session they resumed (checkpoint and read state), but no session.* event and no provider id in the coverage.
  // What a run delivered is what its submitted opening carried WHOLE (its receipt), not everything its snapshot held:
  // a comment the bootstrap history clipped is still owed.
  async function keptSessionRuns(issue: Awaited<ReturnType<typeof task>>, posts: Array<{ body: string; atMinute: number }[]>,
    controlTurns: Record<number, Record<string, unknown>> = {},
    options: { sessionEvents?: boolean; warmAttach?: boolean; resumedTurns?: number[]; firstTurnJoins?: Record<number, string[]>;
      editJoinedAfterSeal?: Record<number, number> } = {}) {
    const sessionId = randomUUID(), providerSessionId = randomUUID();
    const start = Date.now() - 6 * 60 * 60_000;
    let previousRunId: string | null = null;
    const deltas: string[][] = [];
    const postedIds: string[][] = [];
    const compactOpenings: boolean[] = [];
    const joinedIds: string[][] = [];
    for (let turn = 0; turn < posts.length; turn += 1) {
      const ids: string[] = [];
      for (const { body, atMinute } of posts[turn]!) {
        const at = new Date(start + atMinute * 60_000);
        ids.push((await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner,
          body, createdAt: at, updatedAt: at }).returning())[0]!.id);
      }
      postedIds.push(ids);
      const turnRunId = randomUUID(), createdAt = new Date(start + (posts[turn]!.at(-1)!.atMinute + 1) * 60_000);
      // A session control run (Compact now, a goal control or heartbeat) resumes the session only for that control: its
      // posts arrive between runs, not as its wake.
      const context: Record<string, unknown> = controlTurns[turn]
        ? { issueId: issue.id, ...controlTurns[turn] }
        : { issueId: issue.id, wakeReason: "issue_commented", wakeCommentIds: [ids.at(-1)!] };
      let readState: unknown = null;
      const envelope = await buildExecutionContinuation({ db, companyId, issueId: issue.id, agentId, context,
        previousContextRunId: previousRunId, nativeSessionId: sessionId, nativeProviderSessionId: providerSessionId,
        runId: turnRunId, summary: null, exposeLowTrustRaw: false, onNativeReadState: state => { readState = state; } });
      if (previousRunId) deltas.push((envelope.resumeDelta?.messages ?? []).map(message => message.id));
      // The opening this run submits, and its receipt of what it carried whole (as runtime selection records it).
      // On this line the wake input takes the continuation run preparation stored in the run's context snapshot.
      const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId: turnRunId,
        contextSnapshot: { ...context, executionContinuation: envelope } });
      let receipt: { delivered: Record<string, string>; bootstrap: Record<string, string> } = { delivered: {}, bootstrap: {} };
      const taskShape = { id: issue.id, identifier: issue.identifier, title: issue.title, description: issue.description, workMode: "standard" };
      const built = buildNativeExecutionInput({ companyId, runId: turnRunId, agentId, issue: taskShape, taskPrompt: "Keep the bridge running.",
        resumedSession: previousRunId !== null, ...(previousRunId ? { previousTurn: { runId: previousRunId, task: taskShape } } : {}),
        wakePayload: wake, workspace: { id: turnRunId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId, provider: "codex",
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
        runtimeContext: nativeRuntimeContextFixture(),
        onDeliveredContinuationMessages: (_prompt, delivered, bootstrap) => { receipt = { delivered, bootstrap }; } });
      compactOpenings.push(typeof built.continuationPrompt === "string");
      // Messages posted while the run was starting join its first turn: the running run seals them with the product's
      // own claim (first-turn-queued-input.ts) and sends them appended to its opening, outside the continuation it carried.
      const joins = options.firstTurnJoins?.[turn] ?? [];
      const joined: string[] = [];
      const runRow = { id: turnRunId, companyId, agentId, runtimeMode: "native", nativeIssueId: issue.id, issueId: issue.id,
        nativeSessionId: sessionId, invocationSource: "automation", createdAt, startedAt: createdAt, responsibleUserId: owner,
        runnerProfileJson: { sessionCheckpoint: { sessionId: providerSessionId, providerSessionId }, nativeExecutionInput: built,
          nativeDeliveredContinuationMessages: receipt.delivered, nativeBootstrapDeliveredContinuationMessages: receipt.bootstrap } };
      if (joins.length) {
        await db.insert(heartbeatRuns).values({ ...runRow, status: "running",
          contextSnapshot: { ...context, executionContinuation: envelope, nativeContinuationReadState: readState } });
        await db.update(issues).set({ executionRunId: turnRunId }).where(eq(issues.id, issue.id));
        for (const [index, body] of joins.entries()) {
          const at = new Date(createdAt.getTime() + 1_000 + index);
          joined.push((await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner,
            body, createdAt: at, updatedAt: at }).returning())[0]!.id);
        }
        await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
          reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: owner,
          payload: { issueId: issue.id, commentId: joined.at(-1), _paperclipWakeContext: { issueId: issue.id, taskId: issue.id,
            wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: joined.at(-1), wakeCommentIds: joined } } });
        expect(await claimFirstTurnQueuedInput(db, { companyId, runId: turnRunId, issueId: issue.id, agentId })).toEqual(expect.any(String));
        const [sealed] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turnRunId));
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(createdAt.getTime() + 30_000),
          contextSnapshot: sealed!.contextSnapshot }).where(eq(heartbeatRuns.id, turnRunId));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issue.id));
      } else {
        await db.insert(heartbeatRuns).values({ ...runRow, status: "succeeded", finishedAt: new Date(createdAt.getTime() + 30_000),
          contextSnapshot: { ...context, executionContinuation: envelope, nativeContinuationReadState: readState } });
      }
      joinedIds.push(joined);
      // Codex records the provider session each run started or resumed (session.started, then session.resumed); Pi none.
      await db.insert(heartbeatRunEvents).values([
        ...(options.sessionEvents || options.resumedTurns?.includes(turn) ? [{ eventType: previousRunId ? "session.resumed" : "session.started",
          payload: { prpEvent: { payload: { providerSessionId } } } }] : []),
        // A warm process the run attached to (local Codex): the run.attached event, and no session event.
        ...(options.warmAttach && previousRunId && !options.resumedTurns?.includes(turn) ? [{ eventType: "run.attached",
          payload: { prpEvent: { payload: { runId: turnRunId, sameSession: true } } } }] : []),
        { eventType: "turn.started" }, { eventType: "turn.accepted" },
      ].map((event, index) => ({ companyId, agentId, runId: turnRunId, seq: index + 1, ...event })));
      // A person edits a joined message after the run sealed it: the session has only its earlier text.
      const edited = options.editJoinedAfterSeal?.[turn];
      if (edited !== undefined) await db.update(issueComments).set({ body: "Edited after the seal",
        updatedAt: new Date(Date.now() + 1_000) }).where(eq(issueComments.id, joined[edited]!));
      previousRunId = turnRunId;
    }
    return { deltas, postedIds, compactOpenings, joinedIds };
  }

  it("keeps each run's delta to the comments posted since the run before it", async () => {
    const issue = await task();
    const { deltas, postedIds, compactOpenings } = await keptSessionRuns(issue, [
      [0, 1, 2, 3, 4, 10].map(minute => ({ body: `Post at ${minute}`, atMinute: minute })),
      [{ body: "Bridge post 1", atMinute: 20 }],
      [{ body: "Bridge post 2", atMinute: 30 }],
    ]);
    expect(deltas).toEqual([postedIds[1], postedIds[2]]);
    // The second and third runs opened with the compact continuation (their receipts then need both forms).
    expect(compactOpenings).toEqual([false, true, true]);
  }, 60_000);

  // A person's long instruction that the first opening's bootstrap history clipped was not delivered whole: the next
  // run's delta still carries it. One the history carried whole is not sent again.
  // The same whichever witness proves the session: a session event proves the session, not what the opening carried.
  it.each([false, true])("keeps a comment the bootstrap history clipped in the next run's delta, and not one it carried whole (session events: %s)", async (sessionEvents) => {
    const issue = await task();
    const { deltas, postedIds } = await keptSessionRuns(issue, [
      [{ body: `Long pasted instruction: ${"y".repeat(500_000)} END`, atMinute: 0 }, { body: "Short note", atMinute: 1 }],
      [{ body: "Bridge post 1", atMinute: 20 }],
    ], {}, { sessionEvents });
    const [clipped, whole] = postedIds[0]!;
    expect(deltas[0]).toContain(clipped);
    expect(deltas[0]).not.toContain(whole);
    expect(deltas[0]).toContain(postedIds[1]![0]);
  }, 120_000);

  // A session control run between two task runs (Compact now, a goal control, a goal heartbeat) submits only the
  // control, never the task's comments, though its opening was built (and its receipt recorded) before dispatch and
  // its turn is accepted, whichever witness proves its session. A comment posted before it, that no task turn carried,
  // is still owed to the next task run.
  it.each([
    ["Compact now", { wakeReason: "context_compaction", contextCompactionRequestId: randomUUID() }],
    ["a goal control", { wakeReason: "goal_control", goalControlRequestId: randomUUID() }],
    ["a goal heartbeat", { wakeReason: "goal_control", resumeSessionGoalHeartbeat: true, skipIssueComment: true }],
  ].flatMap(([label, control]) => [false, true].map(sessionEvents => [label, sessionEvents, control] as const)))(
    "keeps a comment posted before %s in the next task run's delta (session events: %s)", async (_label, sessionEvents, control) => {
      const issue = await task();
      const { deltas, postedIds } = await keptSessionRuns(issue, [
        [{ body: "First instruction", atMinute: 0 }],
        [{ body: "Short decision note", atMinute: 10 }],
        [{ body: "Bridge post after the control", atMinute: 20 }],
      ], { 1: control as Record<string, unknown> }, { sessionEvents });
      const [decisionNote] = postedIds[1]!;
      expect(deltas[1]).toContain(decisionNote);
      expect(deltas[1]).toContain(postedIds[2]![0]);
      expect(deltas[1]).not.toContain(postedIds[0]![0]);
    }, 60_000);

  // The compact turn carries events, not the assignment. A kept session holds the assignment of the last run that
  // delivered one; each run records its digest (a session control run only carries its predecessor's). The next opening
  // is compact only while the assignment's digest is unchanged; any change to any part of it takes the full framing.
  const planDocumentId = randomUUID(), parentId = randomUUID();
  const assignment = (issue: Awaited<ReturnType<typeof task>>,
    change: { criteria?: string; parentStatus?: string; title?: string; wakeCommentIds?: string[] } = {}) =>
    buildPaperclipTaskMarkdown({ nativeRunner: true, includeWakeComments: false,
      // As task-context renders the assignment: the wake's comments by id only (their bodies travel on the wake).
      wakeComments: (change.wakeCommentIds ?? []).map(id => ({ id, body: "A short post." })),
      issue: { id: issue.id, identifier: issue.identifier, title: change.title ?? issue.title, description: issue.description, workMode: "standard" },
      ancestors: [{ id: parentId, identifier: "KPT-0", title: "Bridge programme", status: change.parentStatus ?? "in_progress" }],
      taskPlan: { documentId: planDocumentId, revisionId: change.criteria ? "revision-2" : "revision-1", revisionNumber: change.criteria ? 2 : 1,
        body: `Plan\n\nAcceptance criteria: ${change.criteria ?? "publish the report on Friday"}` } }) ?? "";

  /** Runs over one kept session, each with its assignment, then a monitor wake's native input under the last one. */
  async function monitorAfter(issue: Awaited<ReturnType<typeof task>>,
    runs: Array<{ assignment: string; brief?: string; control?: boolean; noDigest?: boolean; unsubmitted?: boolean; startedOnly?: boolean }>, current: string,
    issueEdit: Partial<{ status: string; priority: string }> = {}, currentBrief = current,
    between: { rejection?: string; itemRejection?: string } = {}) {
    // The brief's digest as task-context records it (paperclipTaskBriefSha256): the assignment without the wake's comments.
    const briefSha = (brief: string) => createHash("sha256").update(brief).digest("hex");
    const sessionId = randomUUID(), providerSessionId = randomUUID();
    const brief = { id: issue.id, identifier: issue.identifier, title: issue.title, description: issue.description, workMode: "standard" };
    const inputFor = (turnRunId: string, taskPrompt: string, extra: Partial<Parameters<typeof buildNativeExecutionInput>[0]> = {}) =>
      buildNativeExecutionInput({ companyId, runId: turnRunId, agentId, issue: brief, taskPrompt,
        workspace: { id: turnRunId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: sessionId,
        provider: "codex", runtimeContext: nativeRuntimeContextFixture(),
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
        ...extra });
    let previous: { run: { runnerProfileJson: unknown }; submitted: boolean } | null = null;
    for (const [index, run] of runs.entries()) {
      const turnRunId = randomUUID();
      const context = run.control ? { issueId: issue.id, wakeReason: "context_compaction", contextCompactionRequestId: randomUUID() }
        : { issueId: issue.id, wakeReason: "issue_commented" };
      // As runtime selection records it (nativeAssignmentDigestToRecord), over the assignment and the wake's task fields.
      const runWake = await buildPaperclipWakePayload({ db, companyId, agentId, runId: turnRunId, contextSnapshot: context });
      const recorded: string | null = run.noDigest ? null : nativeAssignmentDigestToRecord({ context, previous,
        assignmentDigest: nativeAssignmentDigest({ brief: briefSha(run.brief ?? run.assignment), sections: "",
          wakeIssue: (runWake as { issue?: unknown }).issue }) });
      const [saved]: Array<{ id: string; companyId: string; runnerProfileJson: unknown }> = await db.insert(heartbeatRuns).values({ id: turnRunId, companyId, agentId, status: "succeeded", runtimeMode: "native",
        nativeIssueId: issue.id, issueId: issue.id, nativeSessionId: sessionId, invocationSource: "automation",
        createdAt: new Date(Date.now() - (runs.length - index) * 10 * 60_000),
        contextSnapshot: context,
        runnerProfileJson: { nativeExecutionInput: inputFor(turnRunId, run.assignment), nativeDeliveredAssignmentDigest: recorded,
          sessionCheckpoint: { sessionId: providerSessionId, providerSessionId } } }).returning();
      if (!run.unsubmitted) await db.insert(heartbeatRunEvents).values((run.startedOnly ? ["turn.started"] : ["turn.started", "turn.accepted"]).map((eventType, seq) =>
        ({ companyId, agentId, runId: turnRunId, seq: seq + 1, eventType })));
      previous = { run: saved!, submitted: await nativeRunSubmittedTurn(db, saved!) };
    }
    // A person's edit to the task itself between the turns (no wake of its own).
    if (Object.keys(issueEdit).length) await db.update(issues).set(issueEdit).where(eq(issues.id, issue.id));
    // A person's decision on a confirmation between the turns: under the default policy it wakes no one.
    if (between.rejection) await db.insert(issueThreadInteractions).values({ companyId, issueId: issue.id, kind: "request_confirmation",
      status: "rejected", continuationPolicy: "none", payload: { version: 1, prompt: "Publish the report now?" } as never,
      result: { version: 1, outcome: "rejected", reason: between.rejection } as never, resolvedByUserId: owner, resolvedAt: new Date() });
    // A person's completed item verdicts with no continuation: an item rejected with its reason. It wakes no one either.
    if (between.itemRejection) await db.insert(issueThreadInteractions).values({ companyId, issueId: issue.id, kind: "request_item_verdicts",
      status: "answered", continuationPolicy: "none",
      payload: { version: 1, prompt: "Review the release items", items: [{ id: "notes", label: "Release notes" }], verdicts: ["approve", "reject"] } as never,
      result: { version: 1, outcome: "resolved", complete: true,
        items: [{ id: "notes", verdict: "reject", reason: between.itemRejection, resolvedByUserId: owner }] } as never,
      resolvedByUserId: owner, resolvedAt: new Date() });
    const runId = randomUUID();
    const previousRun = await findNativeSessionResumeRun(db, { companyId, agentId, issueId: issue.id, normalizedSessionId: sessionId,
      currentRunId: runId, beforeCreatedAt: new Date() });
    const monitorContext = { issueId: issue.id, wakeReason: "issue_monitor_due", source: "issue.monitor" };
    // The server's envelope for the wake (its decisions read from the task's rows); nothing new in the thread since the
    // previous run, so its delta is empty (these runs saved no snapshot of their own to measure it against).
    const resumeDelta = { baseRunId: previousRun!.id, messages: [] };
    const envelope = between.rejection || between.itemRejection
      ? { ...await buildExecutionContinuation({ db, companyId, issueId: issue.id, agentId, context: monitorContext,
        previousContextRunId: previousRun!.id, nativeSessionId: sessionId, nativeProviderSessionId: providerSessionId, runId,
        summary: null, exposeLowTrustRaw: false }), resumeDelta }
      : { version: 1, objective: "Keep the bridge running.", messages: [], resumeDelta };
    // On this line the wake input takes the continuation run preparation stored in the run's context snapshot.
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId,
      contextSnapshot: { ...monitorContext, executionContinuation: envelope } });
    const wakeContinuation = (wake as { executionContinuation?: { humanResponses?: unknown; interactionOutcomes?: unknown } }).executionContinuation;
    const previousTurn = previousNativeTurn(previousRun!, { issueId: issue.id, currentExternalChat: false,
      assignmentDigest: nativeAssignmentDigest({ brief: briefSha(currentBrief), sections: "", wakeIssue: (wake as { issue?: unknown }).issue,
        wakeDecisions: wakeContinuation?.humanResponses, wakeOutcomes: wakeContinuation?.interactionOutcomes } as Parameters<typeof nativeAssignmentDigest>[0]),
      previousSubmitted: await nativeRunSubmittedTurn(db, previousRun!) });
    return inputFor(runId, current, { resumedSession: true, previousTurn, wakePayload: wake });
  }

  it.each([false, true])("opens a monitor wake compact while the assignment is unchanged (Compact now between: %s)", async (control) => {
    const issue = await task();
    const unchanged = assignment(issue);
    const input = await monitorAfter(issue, [{ assignment: unchanged }, ...(control ? [{ assignment: unchanged, control }] : [])], unchanged);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
  }, 60_000);

  it.each([
    ["the plan's acceptance criteria", false, { criteria: "draft only, do not publish" }],
    ["the plan's acceptance criteria", true, { criteria: "draft only, do not publish" }],
    ["the parent task's status", false, { parentStatus: "cancelled" }],
    ["the task's title", true, { title: "Draft only, do not publish" }],
  ] as const)("keeps the full framing for a monitor wake after %s changed (Compact now after the edit: %s)", async (_label, control, change) => {
    const issue = await task();
    const before = assignment(issue), after = assignment(issue, change);
    // Compact now after the edit prepares the edited assignment but submits only the compaction.
    const input = await monitorAfter(issue, [{ assignment: before }, ...(control ? [{ assignment: after, control }] : [])], after);
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
    expect(input.task.prompt).toContain("criteria" in change ? change.criteria : "title" in change ? change.title : change.parentStatus);
  }, 60_000);

  // Fail closed: a previous run that recorded no assignment digest, or that submitted no turn, proves no brief.
  it.each([["recorded no assignment digest", { noDigest: true }], ["submitted no turn", { unsubmitted: true }],
    ["recorded only an autonomous turn.started", { startedOnly: true }]] as const)(
    "keeps the full framing when the previous run %s", async (_label, previousRun) => {
      const issue = await task();
      const unchanged = assignment(issue);
      const input = await monitorAfter(issue, [{ assignment: unchanged, ...previousRun }], unchanged);
      expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
    }, 60_000);

  // The task's own status and priority travel on the wake, not in the assignment: a person's change to either between
  // two no-comment monitor turns (with or without a Compact now) takes the full framing, which prints them.
  it.each([
    ["its status", false, { status: "in_review" }],
    ["its status", true, { status: "in_review" }],
    ["its priority", false, { priority: "high" }],
  ] as const)("keeps the full framing for a monitor wake after a person changed %s (Compact now between: %s)", async (_label, control, edit) => {
    const issue = await task();
    const unchanged = assignment(issue);
    const input = await monitorAfter(issue, [{ assignment: unchanged }, ...(control ? [{ assignment: unchanged, control }] : [])], unchanged, edit);
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
    expect(input.task.prompt).toContain("status" in edit ? `issue status: ${edit.status}` : `issue priority: ${edit.priority}`);
  }, 60_000);

  // A new short comment changes only the wake: the next turn stays compact. The assignment task-context renders names
  // the wake's comments by id, so those ids are not part of the brief.
  it("opens a short comment's wake compact after an earlier comment's run", async () => {
    const issue = await task();
    const brief = assignment(issue);
    const input = await monitorAfter(issue, [{ assignment: assignment(issue, { wakeCommentIds: [randomUUID()] }), brief }],
      assignment(issue, { wakeCommentIds: [randomUUID()] }), {}, brief);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
  }, 60_000);

  // A workflow case's kept session on the real path: the case row, the task's plan document, task-context's brief and
  // case projection for each run, and runtime selection's digest. The case projection delivers case changes (facts,
  // hand-overs, phase); the rest of the brief (the plan among it) is the digest's, as for any task.
  async function caseTask() {
    const issue = await task();
    const [caseRow] = await db.insert(cases).values({ companyId, workIssueId: issue.id, phase: "triage", handoffVersion: 1,
      caseNumber: Math.floor(Math.random() * 1_000_000), identifier: `KPT-C${randomUUID().slice(0, 6)}`, caseType: "bridge",
      title: "Bridge case", summary: "Keep the bridge running", status: "in_progress" }).returning();
    const [document] = await db.insert(documents).values({ companyId, title: "Plan", format: "markdown",
      latestBody: "Plan\n\nAcceptance criteria: publish the report on Friday" } as never).returning();
    await db.insert(issueDocuments).values({ companyId, issueId: issue.id, documentId: document!.id, key: "plan" } as never);
    return { issue, caseId: caseRow!.id, planDocumentId: document!.id };
  }
  async function writePlan(documentId: string, body: string) {
    const [current] = await db.select({ count: documentRevisions.revisionNumber }).from(documentRevisions)
      .where(eq(documentRevisions.documentId, documentId)).orderBy(desc(documentRevisions.revisionNumber)).limit(1);
    const [revision] = await db.insert(documentRevisions).values({ companyId, documentId, revisionNumber: (current?.count ?? 0) + 1,
      body } as never).returning();
    await db.update(documents).set({ latestRevisionId: revision!.id, latestRevisionNumber: revision!.revisionNumber,
      latestBody: body }).where(eq(documents.id, documentId));
  }
  /** Runs of a task over one kept session, each prepared by task-context, then the next wake's native input (a monitor
   * wake, or a person's comment). */
  async function preparedRunsThen(issue: Awaited<ReturnType<typeof task>>,
    runs: Array<{ before?: () => Promise<void>; control?: boolean; commentId?: string }>, beforeMonitor: () => Promise<void>,
    next: { comment?: string; beforePin?: () => Promise<void> } = {}) {
    const sessionId = randomUUID(), providerSessionId = randomUUID();
    const prepare = async (turnRunId: string, context: Record<string, unknown>) => {
      const [row] = await db.select().from(issues).where(eq(issues.id, issue.id));
      await db.insert(heartbeatRuns).values({ id: turnRunId, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issue.id, issueId: issue.id, nativeSessionId: sessionId, invocationSource: "automation",
        createdAt: new Date(), contextSnapshot: context });
      const prepared = { ...context };
      await prepareHeartbeatTaskContext(db, { run: { id: turnRunId }, agent: { id: agentId, companyId, adapterType: "paperclip_runner" },
        task: { issueRef: { id: row!.id, identifier: row!.identifier, title: row!.title, status: row!.status, priority: row!.priority,
          workMode: row!.workMode, conversationAgentId: null, description: row!.description, projectId: null } as never,
          issueContext: null, context: prepared, taskSession: null },
        policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: { enableCases: true } },
        services: { issuesSvc: { getAncestors: async () => [] } as never, getPinnedSkillTestContext: async () => null } });
      return prepared as Record<string, unknown> & { paperclipCase?: CaseExecutionContext; paperclipTaskMarkdownAssignment?: string };
    };
    const inputFor = async (turnRunId: string, prepared: Awaited<ReturnType<typeof prepare>>, extra: Partial<Parameters<typeof buildNativeExecutionInput>[0]> = {}) => {
      const plan = issue.workMode === "planning" ? await documentService(db).getIssueDocumentByKey(issue.id, "plan") : null;
      const markdown = plan?.body ?? "";
      return buildNativeExecutionInput({ companyId, runId: turnRunId, agentId, issue, taskPrompt: prepared.paperclipTaskMarkdownAssignment ?? "",
        wakePayload: prepared.paperclipWake,
        caseContext: prepared.paperclipCase ?? null,
        workspace: { id: turnRunId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: sessionId,
        provider: "codex", runtimeContext: nativeRuntimeContextFixture(),
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
        planningContext: plan ? { documentId: plan.id, baseRevisionId: plan.latestRevisionId,
          baseRevisionNumber: plan.latestRevisionNumber, markdown, sha256: createHash("sha256").update(markdown).digest("hex"),
          reviewContext: { ...await buildPlanReviewContext({ db, companyId, issueId: issue.id, issueWorkMode: issue.workMode }) } } : null,
        ...extra });
    };
    const digestOf = async (turnRunId: string, prepared: Awaited<ReturnType<typeof prepare>>) => nativeAssignmentDigest({
      brief: prepared.paperclipTaskBriefSha256, sections: "",
      wakeIssue: (await buildPaperclipWakePayload({ db, companyId, agentId, runId: turnRunId, contextSnapshot: prepared }) as { issue?: unknown }).issue });
    let previous: { run: { runnerProfileJson: unknown }; submitted: boolean } | null = null;
    for (const run of runs) {
      await run.before?.();
      const turnRunId = randomUUID();
      const context = run.control ? { issueId: issue.id, wakeReason: "context_compaction", contextCompactionRequestId: randomUUID() }
        : { issueId: issue.id, wakeReason: "issue_commented", wakeCommentIds: run.commentId ? [run.commentId] : [] };
      const prepared = await prepare(turnRunId, context);
      const recorded = nativeAssignmentDigestToRecord({ context, previous, assignmentDigest: await digestOf(turnRunId, prepared) });
      const [saved] = await db.update(heartbeatRuns).set({ status: "succeeded", contextSnapshot: prepared,
        runnerProfileJson: { nativeExecutionInput: await inputFor(turnRunId, prepared), nativeDeliveredAssignmentDigest: recorded,
          sessionCheckpoint: { sessionId: providerSessionId, providerSessionId } } }).where(eq(heartbeatRuns.id, turnRunId)).returning();
      await db.insert(heartbeatRunEvents).values(["turn.started", "turn.accepted"].map((eventType, seq) =>
        ({ companyId, agentId, runId: turnRunId, seq: seq + 1, eventType })));
      previous = { run: saved!, submitted: await nativeRunSubmittedTurn(db, saved!) };
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    await beforeMonitor();
    const runId = randomUUID();
    const [comment] = next.comment ? await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user",
      authorUserId: owner, body: next.comment }).returning() : [];
    const prepared = await prepare(runId, comment
      ? { issueId: issue.id, wakeReason: "issue_commented", wakeCommentIds: [comment.id] }
      : { issueId: issue.id, wakeReason: "issue_monitor_due", source: "issue.monitor" });
    const previousRun = await findNativeSessionResumeRun(db, { companyId, agentId, issueId: issue.id, normalizedSessionId: sessionId,
      currentRunId: runId, beforeCreatedAt: new Date() });
    const messages = comment ? [{ id: comment.id, body: comment.body, authorType: "user", authorId: owner, createdByRunId: null,
      createdAt: comment.createdAt.toISOString(), updatedAt: comment.updatedAt.toISOString(), deleted: false }] : [];
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: { ...prepared,
      executionContinuation: { version: 1, objective: "Keep the bridge running.", messages,
        resumeDelta: { baseRunId: previousRun!.id, messages } } } });
    const previousTurn = previousNativeTurn(previousRun!, { issueId: issue.id, currentExternalChat: false,
      assignmentDigest: await digestOf(runId, prepared), previousSubmitted: await nativeRunSubmittedTurn(db, previousRun!) });
    await next.beforePin?.();
    return { input: await inputFor(runId, prepared, { resumedSession: true, previousTurn, wakePayload: wake }), prepared,
      previousTurn, wake: wake as Record<string, unknown> };
  }
  async function caseRunsThenMonitor(issue: Awaited<ReturnType<typeof task>>,
    runs: Array<{ before?: () => Promise<void>; control?: boolean }>, beforeMonitor: () => Promise<void>) {
    const { input, prepared } = await preparedRunsThen(issue, runs, beforeMonitor);
    expect(prepared.paperclipCase, "the case task-context projects").toMatchObject({ phase: expect.any(String) });
    return input;
  }

  it.each([false, true])("keeps the full framing for a case run's monitor wake after its plan changed (Compact now between: %s)", async (control) => {
    const { issue, planDocumentId } = await caseTask();
    await writePlan(planDocumentId, "Plan\n\nAcceptance criteria: publish the report on Friday");
    const edit = () => writePlan(planDocumentId, "Plan\n\nAcceptance criteria: draft only, do not publish");
    const input = await caseRunsThenMonitor(issue, control ? [{}, { before: edit, control: true }] : [{}], control ? async () => {} : edit);
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
    expect(input.task.prompt).toContain("draft only, do not publish");
  }, 60_000);

  it("opens a case run compact when only the case's phase changed, and carries the change", async () => {
    const { issue, caseId, planDocumentId } = await caseTask();
    await writePlan(planDocumentId, "Plan\n\nAcceptance criteria: publish the report on Friday");
    const input = await caseRunsThenMonitor(issue, [{}], async () => {
      await db.update(cases).set({ phase: "verification", handoffVersion: 2 }).where(eq(cases.id, caseId));
    });
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(JSON.parse(input.continuationPrompt!).workflowCase).toMatchObject({ phase: "verification" });
  }, 60_000);

  // A case's document list can become incomplete without any fact changing (a 21st document sorts after the 20 the
  // case shows): the compact turn still tells the session that the list is now incomplete.
  it("tells a kept case session that its document list became incomplete with unchanged facts", async () => {
    const issue = await task();
    const facts = { summary: "Bridge case", fields: {}, documents: [], relatedTasks: [], workProducts: [] };
    const caseContext = (omitted: boolean): CaseExecutionContext => ({ id: "case", identifier: "KPT-C1", title: issue.title,
      phase: "triage", handoffVersion: 1, taskId: issue.id, issueStatusVersion: 1, factsSha256: caseFactsFingerprint(facts),
      data: JSON.stringify(facts), incomingHandoff: null, omitted, readPath: "/api/cases/case" } as unknown as CaseExecutionContext);
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner,
      body: "Short follow-up." }).returning();
    const { input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body: "Short follow-up." }], {}, { previous: caseContext(false), current: caseContext(true) });
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(JSON.parse(input.continuationPrompt!).workflowCase).toMatchObject({ omitted: true });
  }, 60_000);

  // A person's decision between two turns (a rejected confirmation, which under the default policy wakes no one) is
  // not an event of the next monitor wake: the compact turn would drop it and its reason. It takes the full framing,
  // which renders every decision.
  it("keeps the full framing for a monitor wake after a person rejected a confirmation between the turns", async () => {
    const issue = await task();
    const unchanged = assignment(issue);
    const input = await monitorAfter(issue, [{ assignment: unchanged }], unchanged, {}, unchanged,
      { rejection: "Not this week: the numbers are wrong" });
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
  }, 60_000);

  // A person's completed item verdicts between two turns (an item rejected, no continuation) wake no one and are not
  // a verified human response: only the full framing renders the card's outcome, so the next monitor wake takes it.
  it("keeps the full framing for a monitor wake after a person rejected an item between the turns", async () => {
    const issue = await task();
    const unchanged = assignment(issue);
    const input = await monitorAfter(issue, [{ assignment: unchanged }], unchanged, {}, unchanged,
      { itemRejection: "The notes still name the old version" });
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
    expect(JSON.stringify(input)).toContain("The notes still name the old version");
  }, 60_000);

  // A compact turn is model-facing: an agent comment's internal run id is hidden from it, as the full framing hides it.
  it("hides an agent comment's run id from a monitor wake's compact turn", async () => {
    const issue = await task();
    const authorRunId = randomUUID();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "agent", authorAgentId: agentId,
      createdByRunId: null, body: "Progress: half of the bridge checks pass." }).returning();
    const { input } = await nextTurn(issue, { wakeReason: "issue_monitor_due", source: "issue.monitor" },
      [{ id: comment!.id, body: comment!.body, authorType: "agent", authorId: agentId, createdByRunId: authorRunId }]);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(input.continuationPrompt).toContain("half of the bridge checks pass");
    expect(input.continuationPrompt).not.toContain(authorRunId);
  }, 60_000);

  // A run that attached to the session's warm process (run.attached, no session event) submitted its compact prompt:
  // a long post that prompt carried whole is delivered, though the bootstrap would have clipped it, and is not sent
  // again on every later wake.
  it("does not send again a long post a warm-attached run's compact turn carried whole", async () => {
    const issue = await task();
    const { deltas, postedIds, compactOpenings } = await keptSessionRuns(issue, [
      [{ body: "First instruction", atMinute: 0 }],
      [{ body: `Long instruction: ${"y".repeat(180_000)} END`, atMinute: 10 }],
      [{ body: "Short superseding note", atMinute: 20 }],
      [{ body: "Bridge post", atMinute: 30 }],
    ], {}, { warmAttach: true });
    expect(compactOpenings).toEqual([false, true, true, true]);
    const [long] = postedIds[1]!;
    expect(deltas[0]).toContain(long);
    expect(deltas[1]).not.toContain(long);
    expect(deltas[2]).not.toContain(long);
  }, 120_000);

  // Compact now after the warm process expired resumes the session (session.resumed) for the control only. The run
  // before it, attached to the warm process, delivered its post: the walk-back past the control credits what that
  // run's own receipt proves, so the post is not sent again with the next one.
  it("does not send again a warm-attached run's post after Compact now resumed the session", async () => {
    const issue = await task();
    const { deltas, postedIds } = await keptSessionRuns(issue, [
      [{ body: "First instruction", atMinute: 0 }],
      [{ body: "Short post B", atMinute: 10 }],
      [{ body: "Note before the compaction", atMinute: 20 }],
      [{ body: "Short post C", atMinute: 30 }],
    ], { 2: { wakeReason: "context_compaction", contextCompactionRequestId: randomUUID() } }, { warmAttach: true, resumedTurns: [2] });
    const [postB] = postedIds[1]!;
    expect(deltas[2]).not.toContain(postB);
    expect(deltas[2]).toContain(postedIds[2]![0]);
    expect(deltas[2]).toContain(postedIds[3]![0]);
  }, 60_000);

  // A burst of nine messages in under a second: the first four reach the run's compact continuation, and the burst's
  // later messages arrive while it starts and join its first turn, appended after that continuation
  // (first-turn-queued-input.ts). The session received all nine in that turn, so the next turn carries none again.
  it("does not send again the messages that joined a run's first turn while it was starting", async () => {
    const issue = await task();
    const { deltas, postedIds, joinedIds, compactOpenings } = await keptSessionRuns(issue, [
      [{ body: "First instruction", atMinute: 0 }],
      [1, 2, 3, 4].map(n => ({ body: `Burst message ${n}`, atMinute: 10 })),
      [{ body: "Later post", atMinute: 20 }],
    ], {}, { firstTurnJoins: { 1: [5, 6, 7, 8, 9].map(n => `Burst message ${n}`) } });
    expect(compactOpenings).toEqual([false, true, true]);
    for (const posted of postedIds[1]!) expect(deltas[0]).toContain(posted);
    expect(deltas[1]).toEqual([postedIds[2]![0]]);
    expect(joinedIds[1]).toHaveLength(5);
  }, 60_000);

  // The first turn cuts a long joined message at its limit; the session never received the rest, so it is carried again.
  it("carries again a joined message the first turn cut at its limit", async () => {
    const issue = await task();
    const { deltas, joinedIds } = await keptSessionRuns(issue, [
      [{ body: "First instruction", atMinute: 0 }],
      [{ body: "Burst message 1", atMinute: 10 }],
      [{ body: "Later post", atMinute: 20 }],
    ], {}, { firstTurnJoins: { 1: [`Long joined message ${"z".repeat(20_000)} TAIL`, "Short joined message"] } });
    const [long, short] = joinedIds[1]!;
    expect(deltas[1]).toContain(long);
    expect(deltas[1]).not.toContain(short);
  }, 60_000);

  // A joined message edited after the run sealed it is a newer revision the session never received: it is carried again.
  it("carries again a joined message edited after its first turn sealed it", async () => {
    const issue = await task();
    const { deltas, postedIds, joinedIds } = await keptSessionRuns(issue, [
      [{ body: "First instruction", atMinute: 0 }],
      [{ body: "Burst message 1", atMinute: 10 }],
      [{ body: "Later post", atMinute: 20 }],
    ], {}, { firstTurnJoins: { 1: ["Burst message 2", "Burst message 3"] }, editJoinedAfterSeal: { 1: 0 } });
    const [edited, untouched] = joinedIds[1]!;
    expect(deltas[1]).toContain(edited);
    expect(deltas[1]).not.toContain(untouched);
    expect(deltas[1]).toContain(postedIds[2]![0]);
  }, 60_000);

  // A comment wake carries the Plan's review state even when it has no open threads.
  async function documentedTask(workMode: "standard" | "planning" = "standard") {
    const issue = await task(workMode);
    const [plan] = await db.insert(documents).values({ companyId, title: "Plan", format: "markdown", latestBody: "" } as never).returning();
    await db.insert(issueDocuments).values({ companyId, issueId: issue.id, documentId: plan!.id, key: "plan" } as never);
    await writePlan(plan!.id, "Plan\n\nAcceptance criteria: publish the report on Friday");
    const [notes] = await db.insert(documents).values({ companyId, title: "Bridge notes", format: "markdown", latestBody: "" } as never).returning();
    await db.insert(issueDocuments).values({ companyId, issueId: issue.id, documentId: notes!.id, key: "notes" } as never);
    await writePlan(notes!.id, "Bridge notes: the east span is closed.");
    return { issue, planId: plan!.id, notesId: notes!.id };
  }
  it("opens a short comment's wake compact on a task with a Plan and another document and no open thread", async () => {
    const { issue } = await documentedTask();
    const { input, wake } = await preparedRunsThen(issue, [{}], async () => {}, { comment: "Short follow-up on the bridge." });
    expect(wake.planReviewContext, "the comment wake carries the plan context").toBeTruthy();
    // (A document without an open thread adds no document review context.)
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(input.continuationPrompt).toContain("Short follow-up on the bridge.");
  }, 60_000);

  it("keeps the full framing for a comment's wake after a person edited the Plan between the turns", async () => {
    const { issue, planId } = await documentedTask();
    const { input } = await preparedRunsThen(issue, [{}],
      () => writePlan(planId, "Plan\n\nAcceptance criteria: draft only, do not publish"), { comment: "Short follow-up on the bridge." });
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
    expect(input.task.prompt).toContain("draft only, do not publish");
  }, 60_000);

  async function openThread(issueId: string, documentId: string) {
    const [thread] = await db.insert(documentAnnotationThreads).values({ companyId, issueId, documentId, documentKey: "plan",
      originalRevisionNumber: 1, currentRevisionNumber: 1, selectedText: "publish the report", normalizedStart: 25,
      normalizedEnd: 43, markdownStart: 25, markdownEnd: 43, anchorSelector: {}, createdByUserId: owner } as never).returning();
    return thread!.id;
  }

  it("keeps the full framing for a comment's wake on a task whose Plan has an open thread", async () => {
    const { issue, planId } = await documentedTask();
    const { input, wake } = await preparedRunsThen(issue, [{}], async () => {
      await openThread(issue.id, planId);
    }, { comment: "Short follow-up on the bridge." });
    expect((wake.planReviewContext as { threads?: unknown[] } | undefined)?.threads, "the open thread").toHaveLength(1);
    expect(input.continuationPrompt ?? null, "the full framing").toBeNull();
  }, 60_000);

  // The session's last turn showed the Plan's open thread. A person resolved it with no Plan revision: the compact turn
  // states the review state (no open thread), as the full framing does, so the earlier feedback is not read as outstanding.
  it("tells a kept session that the Plan has no open thread after a person resolved the last one between the turns", async () => {
    const { issue, planId } = await documentedTask();
    const threadId = await openThread(issue.id, planId);
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user",
      authorUserId: owner, body: "Please review my annotation." }).returning();
    const { input, wake, previousTurn } = await preparedRunsThen(issue, [{ commentId: comment!.id }], async () => {
      await db.update(documentAnnotationThreads).set({ status: "resolved", resolvedAt: new Date(), resolvedByUserId: owner })
        .where(eq(documentAnnotationThreads.id, threadId));
    }, { comment: "Short follow-up on the bridge." });
    expect(previousTurn?.nativeExecutionInput?.task.prompt).toContain(threadId);
    expect((wake.planReviewContext as { totals?: { openThreadCount?: number } } | undefined)?.totals?.openThreadCount,
      "no open thread now").toBe(0);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(JSON.parse(input.continuationPrompt!).reviewState, "the review state").toMatchObject({ plan: { openThreadCount: 0 } });
  }, 60_000);

  it("shows the Plan edit pinned after the planning task's brief was prepared", async () => {
    const { issue, planId } = await documentedTask("planning");
    const markdown = "Plan\n\nAcceptance criteria: draft only, do not publish";
    const { input, prepared, previousTurn } = await preparedRunsThen(issue, [{}], async () => {}, {
      comment: "Short follow-up on the bridge.", beforePin: () => writePlan(planId, markdown),
    });
    expect(prepared.paperclipTaskMarkdownAssignment).toContain("publish the report on Friday");
    expect(previousTurn, "the earlier brief still matches").not.toBeNull();
    expect(buildNativeModelEnvelope(input, { resumedSession: true })).toMatchObject({
      executionMode: "plan", planningContext: { baseRevisionNumber: 2, markdown },
    });
  }, 60_000);
});
