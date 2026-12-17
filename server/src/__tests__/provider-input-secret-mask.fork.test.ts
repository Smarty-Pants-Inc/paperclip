// Ours (fork-only): two more ways a person's input reaches a live provider outside a wake, masked like the steer
// (provider-input-redaction.ts: both registries of the issue's runs and the live run, longest first; refuse when that
// cannot be done). (a) A comment on a task whose session goal is active is steered into the live turn as a runner
// turn.steer (routes/issues.ts -> automatic-goal-comment-steering.ts): it carried the stored body as is. (b) A native
// question's saved answers are queued to the provider as request.resolve (native-question-bridge.ts): they carried the
// person's written text as is. When the values cannot be read, (a) sends nothing and takes its boundary wake, and (b)
// keeps the saved answer for the session recovery. (c) A wake's own comments (heartbeat/run-preparation.ts) and (d) the
// messages a run's first turn takes (first-turn-queued-input.ts) were masked with the issue's run registry only: a value
// in a run's OUTPUT registry (its resolved environment secrets) reached the provider. They take the same union, read
// strictly: an unreadable registry fails the preparation rather than sending an unmasked copy.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";

// The live runner boundary: its command queue is observed where the text is queued (no runner in a database test).
const queued = vi.hoisted(() => [] as Array<{ type: string; payload: Record<string, unknown> }>);
vi.mock("../realtime/runner-prp-ws.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("../realtime/runner-prp-ws.js")>(),
  queueLiveRunnerPrpCommand: vi.fn((input: { type: string; payload: Record<string, unknown>; commandId: string }) => {
    queued.push({ type: input.type, payload: input.payload });
    return { runId: "live", commandId: input.commandId, controllerSeq: 1, completion: Promise.resolve(null) };
  }),
}));
// The task's session goal is active and its turn is working (read from the runner's goal projection in production).
vi.mock("../services/runner-goals.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/runner-goals.js")>();
  return { ...actual, runnerGoalService: (...args: Parameters<typeof actual.runnerGoalService>) => ({
    ...actual.runnerGoalService(...args),
    projection: async () => ({ goal: { status: "active" }, workingNow: true }),
  }) };
});

const { issueRoutes } = await import("../routes/issues.js");
const { createRunOutputSecretStore, createRunSecretRedactionRegistry } = await import("../services/run-secret-redaction.js");
const { deliverNativeQuestionResponse, registerNativeQuestionCommandTarget } = await import("../services/native-runtime/native-question-bridge.js");
const { buildPaperclipWakePayload } = await import("../services/heartbeat.js");
const { claimFirstTurnQueuedInput } = await import("../services/native-runtime/first-turn-queued-input.js");
const { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } = await import("./helpers/route-test-harness.js");

// A value registered for the task's run, and one its environment resolved to (the run's output registry only).
const REGISTERED = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const OUTPUT_ONLY = "ZXWVTSRQPNMLKJHGZXWVTSRQPN";

describeEmbeddedPostgres("a person's input sent to a live provider outside a wake", () => {
  const ctx = useEmbeddedPostgres("paperclip-provider-input-mask-");
  afterEach(() => { queued.length = 0; });

  /** A task with a running native run that holds both kinds of registered values. */
  async function task() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Provider input");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agent!.id });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", startedAt: new Date(), runtimeModeResolvedAt: new Date(),
      responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await createRunSecretRedactionRegistry(ctx.db).register(companyId, runId, REGISTERED);
    await createRunOutputSecretStore(ctx.db).registerAll(companyId, runId, [OUTPUT_ONLY]);
    const breakRegistry = async () => {
      const [row] = await ctx.db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { ...(row!.context as Record<string, unknown>),
        paperclipOutputSecretRedactions: [{ fingerprintSha256: "0".repeat(64) }] } }).where(eq(heartbeatRuns.id, runId));
    };
    return { companyId, userId, agentId: agent!.id, issueId, runId, breakRegistry, app: routeApp(ctx.db, actor, issueRoutes) };
  }

  it("(a) a goal-comment steer reaches the runner masked", async () => {
    const f = await task();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`)
      .send({ body: `deploy with ${REGISTERED} and ${OUTPUT_ONLY} now` });
    expect(res.status).toBe(201);
    const steers = queued.filter(command => command.type === "turn.steer").map(command => String(command.payload.text));
    expect(steers).toHaveLength(1);
    expect({ registered: steers[0]!.includes(REGISTERED), outputOnly: steers[0]!.includes(OUTPUT_ONLY),
      keepsTheRest: steers[0]!.startsWith("deploy with ") }).toEqual({ registered: false, outputOnly: false, keepsTheRest: true });
  }, 60_000);

  it("(a) a goal-comment steer sends nothing when the values cannot be read", async () => {
    const f = await task();
    await f.breakRegistry();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body: `use ${REGISTERED}` });
    expect(res.status).toBe(201);
    expect(queued.filter(command => command.type === "turn.steer")).toEqual([]);
  }, 60_000);

  /** A native question of the run, answered by the person with written text. */
  async function answeredQuestion(f: Awaited<ReturnType<typeof task>>, text: string) {
    const questionSet = { schema: "paperclip.question_set.v1" as const, questions: [{ id: "why", prompt: "Why?", required: true, answerMode: "text" as const }] };
    const [interaction] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "none",
      idempotencyKey: `paperclip-runner-question:${f.runId}:question-1`,
      payload: { version: 1, questions: [{ id: "why", prompt: "Why?", selectionMode: "single", required: true, allowOther: true, options: [] }],
        questionSet, runtimeRequestId: "question-1" },
      result: { version: 1, answers: [{ questionId: "why", optionIds: [], otherText: text }] } }).returning();
    const sent: Array<Record<string, unknown>> = [];
    const unregister = registerNativeQuestionCommandTarget({
      binding: { companyId: f.companyId, issueId: f.issueId, runId: f.runId, agentId: f.agentId },
      queueCommand: (type, payload) => { if (type === "request.resolve") sent.push(payload ?? {}); return { commandId: "c", controllerSeq: 1 }; },
    });
    return { interaction: interaction!, sent, unregister };
  }

  it("(b) a native question's written answer reaches the provider masked", async () => {
    const f = await task();
    const q = await answeredQuestion(f, `the key is ${OUTPUT_ONLY} (and ${REGISTERED})`);
    try {
      expect(await deliverNativeQuestionResponse(ctx.db, q.interaction as never)).toBe("queued");
    } finally { q.unregister(); }
    const text = JSON.stringify(q.sent);
    expect({ sent: q.sent.length, registered: text.includes(REGISTERED), outputOnly: text.includes(OUTPUT_ONLY), keepsTheRest: text.includes("the key is ") })
      .toEqual({ sent: 1, registered: false, outputOnly: false, keepsTheRest: true });
  }, 60_000);

  it("(b) a native question's answer is held, not sent, when the values cannot be read", async () => {
    const f = await task();
    const q = await answeredQuestion(f, `the key is ${OUTPUT_ONLY}`);
    await f.breakRegistry();
    let outcome: string;
    try { outcome = await deliverNativeQuestionResponse(ctx.db, q.interaction as never); } finally { q.unregister(); }
    expect({ outcome, sent: q.sent.length }).toEqual({ outcome: "pending", sent: 0 });
  }, 60_000);

  it("(c) a wake's own comment is masked with the run's output registry too", async () => {
    const f = await task();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorUserId: f.userId, body: `env printed ${OUTPUT_ONLY} and ${REGISTERED}` }).returning();
    const payload = await buildPaperclipWakePayload({ db: ctx.db, companyId: f.companyId, runId: f.runId,
      contextSnapshot: { issueId: f.issueId, wakeCommentIds: [comment!.id] } });
    const text = JSON.stringify(payload?.comments ?? []);
    expect({ outputOnly: text.includes(OUTPUT_ONLY), registered: text.includes(REGISTERED), keepsTheRest: text.includes("env printed ") })
      .toEqual({ outputOnly: false, registered: false, keepsTheRest: true });
  }, 60_000);

  it("(d) a message the run's first turn takes is masked with the run's output registry too", async () => {
    const f = await task();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: f.userId, body: `also use ${OUTPUT_ONLY}` }).returning();
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { issueId: f.issueId, commentId: comment!.id, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] } } });
    const firstTurn = await claimFirstTurnQueuedInput(ctx.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId: f.runId });
    expect(firstTurn).not.toBeNull();
    expect({ outputOnly: firstTurn!.includes(OUTPUT_ONLY), keepsTheRest: firstTurn!.includes("also use ") })
      .toEqual({ outputOnly: false, keepsTheRest: true });
  }, 60_000);
});
