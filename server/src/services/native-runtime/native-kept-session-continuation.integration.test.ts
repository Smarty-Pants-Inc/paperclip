import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, assets, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { documentAnnotationService } from "../document-annotations.js";
import { documentService } from "../documents.js";
import { issueService } from "../issues.js";
import { buildPlanReviewContext } from "../plan-review-context.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { REDACTED_EVENT_VALUE } from "../../redaction.js";
import { buildNativeModelEnvelope } from "../../vendor/paperclip-runner/index.js";
import { buildPaperclipWakePayload, createHeartbeatRunPreparation } from "../heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "../heartbeat/task-context.js";
import { buildPaperclipTaskMarkdown } from "../heartbeat/task-markdown.js";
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
    extraWake: Record<string, unknown> = {}) {
    const messages = newMessages.map(message => ({ id: message.id, body: message.body, authorType: message.authorType ?? "user",
      authorId: message.authorId ?? owner, createdByRunId: message.createdByRunId ?? null, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), deleted: false }));
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: { issueId: issue.id, ...contextSnapshot },
      executionContinuationPromise: Promise.resolve({ version: 1, objective: "Keep the bridge running.", messages,
        resumeDelta: { baseRunId: previousRunId, messages } }) });
    const taskShape = { id: issue.id, identifier: issue.identifier, title: issue.title, description: issue.description, workMode: "standard" };
    const input = buildNativeExecutionInput({
      companyId, runId, agentId, issue: taskShape,
      taskPrompt: FULL_HISTORY,
      resumedSession: true,
      previousTurn: { runId: previousRunId, task: taskShape },
      wakePayload: { ...(wake as Record<string, unknown>), ...extraWake },
      workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId,
      provider: "codex",
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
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
    ["a refused change of the agent's own files", { agentFilesNotice: "Your change was put back." }],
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
      const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId: turnRunId, contextSnapshot: context,
        executionContinuationPromise: Promise.resolve(envelope) });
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
  // These runs recorded no statuses beside the digest, as a run of an older server did: then a changed status is a change
  // like any other. kept-conversation-short-turn-causes.fork.integration.test.ts has the runs that recorded them.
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
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: monitorContext,
      executionContinuationPromise: Promise.resolve(envelope as never) });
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
  // two no-comment monitor turns (with or without a Compact now) takes the full framing, which prints them. A run that
  // recorded its statuses beside the digest names a changed status in the compact turn instead (the fork test above).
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

  // Comment and monitor wakes on one native session. Pin planning input after the brief, as in runtime selection.
  async function keptTaskSession(workMode: "standard" | "planning" = "standard") {
    const issue = await task(workMode);
    const sessionId = randomUUID(), providerSessionId = randomUUID();
    const preparation = createHeartbeatRunPreparation(db);
    const docs = documentService(db), annotations = documentAnnotationService(db);
    const actor = { actorType: "user" as const, actorId: owner, userId: owner };
    const writePlan = (body = "Publish the report on Friday.", baseRevisionId?: string | null) =>
      docs.upsertIssueDocument({ issueId: issue.id, key: "plan", title: "Plan", format: "markdown", body, baseRevisionId, createdByUserId: owner });
    const openThread = async () => {
      const { document } = await writePlan();
      return annotations.createThread(issue.id, "plan", {
        baseRevisionId: document.latestRevisionId!, baseRevisionNumber: document.latestRevisionNumber,
        selector: { quote: { exact: "Publish", prefix: "", suffix: " the report on Friday." },
          position: { normalizedStart: 0, normalizedEnd: 7, markdownStart: 0, markdownEnd: 7 } },
        body: "Check the figures before release.",
      }, actor);
    };
    let lastRunId: string | null = null;
    async function turn(body?: string, beforePin?: () => Promise<unknown>) {
      const [comment] = body ? await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner, body }).returning() : [];
      const id = randomUUID();
      const context: Record<string, unknown> = comment
        ? { issueId: issue.id, wakeReason: "issue_commented", wakeCommentIds: [comment.id] }
        : { issueId: issue.id, wakeReason: "issue_monitor_due", source: "issue.monitor" };
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issue.id, issueId: issue.id, nativeSessionId: sessionId, invocationSource: "automation", contextSnapshot: context }).returning();
      const issueContext = await preparation.getIssueExecutionContext(companyId, issue.id);
      const { paperclipWakePayload: wake } = await prepareHeartbeatTaskContext(db, {
        run: run!, agent: { id: agentId, companyId, adapterType: "paperclip_runner" },
        task: { issueRef: issue, issueContext, context, taskSession: lastRunId
          ? { lastRunId, sessionParamsJson: { sessionId }, sessionDisplayId: providerSessionId } : null },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {} },
        services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
      });
      const digest = nativeAssignmentDigest({ brief: context.paperclipTaskBriefSha256, sections: "", wakeIssue: wake?.issue });
      const prior = lastRunId && await findNativeSessionResumeRun(db, { companyId, agentId, issueId: issue.id,
        normalizedSessionId: sessionId, currentRunId: id, beforeCreatedAt: run!.createdAt });
      const previousTurn = prior ? previousNativeTurn(prior, { issueId: issue.id, currentExternalChat: false,
        assignmentDigest: digest, previousSubmitted: await nativeRunSubmittedTurn(db, prior) }) : null;
      await beforePin?.();
      const plan = workMode === "planning" ? await docs.getIssueDocumentByKey(issue.id, "plan") : null;
      const markdown = plan?.body ?? "";
      const receipt: Record<string, Record<string, string>> = {};
      const input = buildNativeExecutionInput({ companyId, runId: id, agentId, issue, normalizedSessionId: sessionId,
        taskPrompt: String(context.paperclipTaskMarkdownAssignment), wakePayload: context.paperclipWake, resumedSession: !!lastRunId, previousTurn,
        onDeliveredContinuationMessages: (_prompt, delivered, bootstrap) => {
          receipt.nativeDeliveredContinuationMessages = delivered;
          receipt.nativeBootstrapDeliveredContinuationMessages = bootstrap;
        },
        planningContext: workMode === "planning" ? { documentId: plan?.id ?? null, baseRevisionId: plan?.latestRevisionId ?? null,
          baseRevisionNumber: plan?.latestRevisionNumber ?? 0, markdown, sha256: createHash("sha256").update(markdown).digest("hex"),
          reviewContext: { ...await buildPlanReviewContext({ db, companyId, issueId: issue.id, issueWorkMode: workMode }) } } : null,
        workspace: { id, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        provider: "codex", runtimeContext: nativeRuntimeContextFixture(),
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
      });
      await db.update(heartbeatRuns).set({ status: "succeeded", contextSnapshot: context, runnerProfileJson: {
        ...receipt, nativeExecutionInput: input, nativeDeliveredAssignmentDigest: digest, sessionCheckpoint: { sessionId, providerSessionId },
      } }).where(eq(heartbeatRuns.id, id));
      await db.insert(heartbeatRunEvents).values([
        { companyId, agentId, runId: id, seq: 1, eventType: lastRunId ? "session.resumed" : "session.started",
          payload: { prpEvent: { payload: { providerSessionId } } } },
        { companyId, agentId, runId: id, seq: 2, eventType: "turn.accepted" },
      ]);
      lastRunId = id;
      return { input, wake, previousTurn, digest, context };
    }
    return { issue, turn, writePlan, openThread,
      addNotes: () => docs.upsertIssueDocument({ issueId: issue.id, key: "notes", format: "markdown", body: "The east span is closed." }),
      resolve: (id: string) => annotations.updateThread(issue.id, "plan", id, { status: "resolved" }, actor) };
  }

  it("updates and clears other live tasks on compact turns without repeating a long assignment", async () => {
    const session = await keptTaskSession();
    const other = await task();
    const hold = async () => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId: other.id, nativeIssueId: other.id,
        status: "running", runtimeMode: "native", invocationSource: "automation" });
      await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, other.id));
      return id;
    };
    await db.insert(issueComments).values(Array.from({ length: 80 }, (_, i) => ({ companyId, issueId: session.issue.id,
      authorType: "user" as const, authorUserId: owner, body: `Earlier post ${i}: ${"x".repeat(320)}` })));
    const opening = await session.turn();
    expect(opening.input.task.prompt).toContain("Earlier post 0:");
    const first = await hold();
    const busy = await session.turn();
    expect(busy.input.task.prompt).toContain(other.id); // The full bootstrap still lists the held task.
    expect(busy.context.paperclipPromptSectionsBeyondTask).toContain("tasksHeldByOtherRuns");
    expect(busy.input.continuationPrompt, "a new sibling run must not invalidate the brief").toEqual(expect.any(String));
    expect(busy.digest).toBe(opening.digest);
    const unchanged = await session.turn();
    for (const turn of [unchanged, busy]) {
      const submitted = buildNativeModelEnvelope(turn.input, { resumedSession: true });
      if (!("events" in submitted)) throw new Error("Expected a compact monitor turn");
      const notice = JSON.parse(submitted.events).tasksHeldByOtherRuns;
      expect(notice.advisory).toContain(other.id);
      expect(notice.advisory).toContain("read the task again");
      expect(submitted.events).not.toContain(first);
    }

    // Replace just the holder. Its task identifier is a synthetic registered value: the compact advisory must be masked too.
    await createRunSecretRedactionRegistry(db).register(companyId, busy.input.binding.runId, other.id);
    const second = await hold();
    const changed = await session.turn(`Short request ${"z".repeat(5_000)} END_OF_REQUEST`);
    expect(changed.wake?.fallbackFetchNeeded).toBe(true);
    expect(changed.digest).toBe(opening.digest);
    const envelope = buildNativeModelEnvelope(changed.input, { resumedSession: true });
    if (!("events" in envelope)) throw new Error("Expected a compact turn after the other run changed");
    const events = JSON.parse(envelope.events);
    expect(events.messages).toMatchObject([{ body: expect.stringContaining("END_OF_REQUEST") }]);
    expect(envelope.events).not.toContain(second);
    expect(events.tasksHeldByOtherRuns.advisory).toContain(REDACTED_EVENT_VALUE);
    expect(envelope.events).not.toContain(other.id);
    expect(envelope.events).not.toContain(first);
    expect(envelope.events).not.toContain("Earlier post 0:");

    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, other.id));
    const cleared = await session.turn();
    expect(cleared.digest).toBe(opening.digest);
    expect(JSON.parse(cleared.input.continuationPrompt!).tasksHeldByOtherRuns).toEqual({ state: "cleared" });
    expect(cleared.input.continuationPrompt).not.toContain(second);

    await session.writePlan("Revised assignment: do not publish.");
    const edited = await session.turn();
    expect(edited.input.continuationPrompt ?? null).toBeNull();
    expect(edited.input.task.prompt).toContain("Revised assignment: do not publish.");
  }, 60_000);

  it("keeps a comment compact with an unchanged Plan and another document without feedback", async () => {
    const session = await keptTaskSession();
    await session.writePlan();
    await session.addNotes();
    await session.turn("Read the Plan.");
    const { input, wake } = await session.turn("Short follow-up on the bridge.");
    expect(wake?.planReviewContext?.totals.openThreadCount).toBe(0);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    expect(JSON.parse(input.continuationPrompt!).messages).toMatchObject([{ body: "Short follow-up on the bridge." }]);
  }, 60_000);

  it("keeps the full framing when a person edits the Plan between comment wakes", async () => {
    const session = await keptTaskSession();
    const { document } = await session.writePlan();
    await session.turn("Read the Plan.");
    await session.writePlan("Draft only, do not publish.", document.latestRevisionId);
    const { input } = await session.turn("Read it again.");
    expect(input.continuationPrompt ?? null).toBeNull();
    expect(input.task.prompt).toContain("Draft only, do not publish.");
  }, 60_000);

  it("shows an open Plan thread in full, then reports zero after resolution without a revision", async () => {
    const session = await keptTaskSession();
    const thread = await session.openThread();
    await session.turn("Read the Plan.");
    const open = await session.turn("Review my annotation.");
    expect(open.input.continuationPrompt ?? null).toBeNull();
    expect(open.input.task.prompt).toContain(thread.id);
    await session.resolve(thread.id);
    const { input, wake } = await session.turn("Short follow-up on the bridge.");
    expect(wake?.planReviewContext?.latestRevisionId).toBe(open.wake?.planReviewContext?.latestRevisionId);
    expect(input.continuationPrompt).toEqual(expect.any(String));
    expect(JSON.parse(input.continuationPrompt!).reviewState).toMatchObject({
      plan: { latestRevisionId: open.wake?.planReviewContext?.latestRevisionId, openThreadCount: 0 },
    });
  }, 60_000);

  it.each([false, true])("shows a Plan pinned after brief preparation on a planning turn (existing Plan: %s)", async existing => {
    const session = await keptTaskSession("planning");
    const prior = existing ? (await session.writePlan()).document : null;
    await session.turn("Prepare the proposal.");
    const markdown = "Draft only, do not publish.";
    const { input, previousTurn } = await session.turn("Short follow-up.", () => session.writePlan(markdown, prior?.latestRevisionId));
    expect(previousTurn, "the earlier brief still matches").not.toBeNull();
    expect(input.task.prompt).not.toContain(markdown);
    expect(buildNativeModelEnvelope(input, { resumedSession: true })).toMatchObject({
      executionMode: "plan", planningContext: { baseRevisionNumber: existing ? 2 : 1, markdown },
    });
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
});
