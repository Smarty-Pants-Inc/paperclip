// Ours (fork-only): two more ways a person's input reaches a live provider outside a wake, masked like the steer
// (provider-input-redaction.ts: both registries of the issue's runs and the live run, longest first; refuse when that
// cannot be done). (a) A comment on a task whose session goal is active is steered into the live turn as a runner
// turn.steer (routes/issues.ts -> automatic-goal-comment-steering.ts): it carried the stored body as is. (b) A native
// question's saved answers are queued to the provider as request.resolve (native-question-bridge.ts): they carried the
// person's written text as is. When the values cannot be read, (a) sends nothing and takes its boundary wake, and (b)
// sends nothing either: its delivery fails and is retried a bounded number of times, then the person is told the answer
// was not sent (it stays on its card). (c) A wake's own comments (heartbeat/run-preparation.ts) and (d) the
// messages a run's first turn takes (first-turn-queued-input.ts) were masked with the issue's run registry only: a value
// in a run's OUTPUT registry (its resolved environment secrets) reached the provider. They take the same union, read
// strictly: an unreadable registry fails the preparation rather than sending an unmasked copy. (c) also covers the other
// copies of a wake's text: the full wake comment a Pi chat receives whole when its preview was clipped, and a value this
// run's environment resolved to after the wake was built. (e) A goal-comment steer
// refused for an unreadable registry is not sent later by the automatic steering worker: it waits for the next run.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues, issueThreadInteractions } from "@paperclipai/db";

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

// The live session's steer: the text a steer would put in the running turn, and its steering state (no live session in a
// database test).
const steered = vi.hoisted(() => [] as string[]);
vi.mock("../services/native-runtime/native-session-executor.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  steerNativeSession: vi.fn(async (input: { message: string }) => { steered.push(input.message); return { turnId: "turn-1" }; }),
  // The live session accepts steering (a connected runner in production).
  getNativeSessionSteeringState: vi.fn(async () => ({ disposition: "available", activeTurnId: "turn-1" })),
}));

const { issueRoutes } = await import("../routes/issues.js");
const { createRunOutputSecretStore, createRunSecretRedactionRegistry } = await import("../services/run-secret-redaction.js");
const { deliverNativeQuestionResponse, registerNativeQuestionCommandTarget } = await import("../services/native-runtime/native-question-bridge.js");
const { buildPaperclipWakePayload } = await import("../services/heartbeat.js");
const { claimFirstTurnQueuedInput } = await import("../services/native-runtime/first-turn-queued-input.js");
const { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } = await import("./helpers/route-test-harness.js");
const { prepareHeartbeatTaskContext } = await import("../services/heartbeat/task-context.js");
const { steerCommittedQueuedComment } = await import("../modules/wake-queue/adapters/automatic-comment-steering.js");
const providerInputRedaction = await import("../services/provider-input-redaction.js") as Record<string, unknown>;
const { nativeCompletionRequestsWithSources } = await import("../services/native-runtime/completion-contracts.js");
const { questionResponseDeliveryService, questionResponseDeliveryValues } = await import("../services/question-response-delivery.js");
const { hasConsumedInteractionResponse, INTERACTION_RESPONSE_READ_EVENT } = await import("../services/queued-interaction-response.js");
const { maskProviderInputAfterEnvironment } = await import("../services/provider-input-redaction.js");
const { withholdAfterEnvironment } = await import("../services/withheld-answers.js");

// A value registered for the task's run, and one its environment resolved to (the run's output registry only).
const REGISTERED = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const OUTPUT_ONLY = "ZXWVTSRQPNMLKJHGZXWVTSRQPN";

describeEmbeddedPostgres("a person's input sent to a live provider outside a wake", () => {
  const ctx = useEmbeddedPostgres("paperclip-provider-input-mask-");
  afterEach(() => { queued.length = 0; steered.length = 0; });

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
  async function answeredQuestion(f: Awaited<ReturnType<typeof task>>, text: string, questionId = "why") {
    const questionSet = { schema: "paperclip.question_set.v1" as const, questions: [{ id: questionId, prompt: "Why?", required: true, answerMode: "text" as const }] };
    const [interaction] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "none",
      idempotencyKey: `paperclip-runner-question:${f.runId}:question-1`,
      payload: { version: 1, questions: [{ id: questionId, prompt: "Why?", selectionMode: "single", required: true, allowOther: true, options: [] }],
        questionSet, runtimeRequestId: "question-1" },
      result: { version: 1, answers: [{ questionId: questionId, optionIds: [], otherText: text }] } }).returning();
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

  it("(b) only an answer's text is masked: a question id the redaction treats as special keeps its answer", async () => {
    const f = await task();
    const q = await answeredQuestion(f, "the second option, please", "credentialAccess");
    try {
      expect(await deliverNativeQuestionResponse(ctx.db, q.interaction as never)).toBe("queued");
    } finally { q.unregister(); }
    const response = q.sent[0]?.response as { answers?: Record<string, { text?: string; customText?: string }> } | undefined;
    const answer = response?.answers?.credentialAccess;
    expect(answer?.text ?? answer?.customText).toBe("the second option, please");
  }, 60_000);

  it("(b) a native question's answer is not sent when the values cannot be read: its delivery fails, to be retried", async () => {
    const f = await task();
    const q = await answeredQuestion(f, `the key is ${OUTPUT_ONLY}`);
    await f.breakRegistry();
    let outcome: string;
    try {
      outcome = await deliverNativeQuestionResponse(ctx.db, q.interaction as never).then(String, (error: Error) => `error:${error.message}`);
    } finally { q.unregister(); }
    expect({ outcome, sent: q.sent.length }).toEqual({ outcome: "error:provider_input_unmaskable", sent: 0 });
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

  /** The task context a run's preparation builds for its wake comment (heartbeat/task-context.ts). */
  async function taskContext(f: Awaited<ReturnType<typeof task>>, commentId: string) {
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [agent] = await ctx.db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      source: "issue.comment", wakeCommentId: commentId, wakeCommentIds: [commentId] };
    const prepared = await prepareHeartbeatTaskContext(ctx.db, { run: run!, agent: agent!,
      task: { issueRef: issue as never, issueContext: issue as never, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} as never, recovering: false },
      services: { issuesSvc: { getAncestors: async () => [] } as never, getPinnedSkillTestContext: async () => null } });
    return Object.assign(context, { prepared });
  }

  it("(c) the full wake comment a Pi chat receives past its clipped preview is masked with the output registry too", async () => {
    const f = await task();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: `${"long notes ".repeat(500)}and at the end the key ${OUTPUT_ONLY} with ${REGISTERED}` }).returning();
    const context = await taskContext(f, comment!.id);
    const full = String((context.paperclipWakeComment as { body?: unknown } | undefined)?.body ?? "");
    expect({ outputOnly: full.includes(OUTPUT_ONLY), registered: full.includes(REGISTERED), keepsTheEnd: full.includes("at the end the key ") })
      .toEqual({ outputOnly: false, registered: false, keepsTheEnd: true });
  }, 60_000);

  it("(c) a value this run's environment resolved to after its wake was built is masked before dispatch", async () => {
    const f = await task();
    const NEW_TO_RUN = "PLKMJNHBGVFCDXSZPLKMJNHBGV";
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: `rotate ${NEW_TO_RUN} please` }).returning();
    const context = await taskContext(f, comment!.id);
    // The environment resolves (heartbeat.ts prepareHeartbeatExecutionConfiguration) and its values are registered.
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.runId, [NEW_TO_RUN]);
    const maskProviderContext = providerInputRedaction.maskProviderContext as undefined |
      ((db: unknown, scope: { companyId: string; issueId: string; runId: string }, context: Record<string, unknown>) => Promise<void>);
    expect(typeof maskProviderContext).toBe("function");
    await maskProviderContext!(ctx.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId }, context);
    const text = JSON.stringify(context.paperclipWakeComment ?? null);
    expect({ newValue: text.includes(NEW_TO_RUN), keepsTheRest: text.includes("rotate ") }).toEqual({ newValue: false, keepsTheRest: true });
  }, 60_000);

  it("(e) a goal-comment steer refused for an unreadable registry is not steered later by the automatic worker", async () => {
    const f = await task();
    // The live run's runner announced its turn (a steer needs one).
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    await f.breakRegistry();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body: `use ${REGISTERED} now` });
    expect(res.status).toBe(201);
    expect(queued.filter(command => command.type === "turn.steer")).toEqual([]);
    // The route queues the comment's wake after it answers; the live run defers it to the queue.
    const wake = await vi.waitFor(async () => {
      const [row] = await ctx.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.agentId, f.agentId));
      if (!row) throw new Error("no wake yet");
      return row;
    }, { timeout: 15_000, interval: 100 });
    await steerCommittedQueuedComment(ctx.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId });
    expect({ wake: wake.status, steered: steered.length, raw: steered.some(text => text.includes(REGISTERED)) })
      .toEqual({ wake: "deferred_issue_execution", steered: 0, raw: false });
  }, 60_000);

  it("(c) a value this run's environment resolved to is masked in the completion contract built from its wake", async () => {
    const f = await task();
    const NEW_TO_RUN = "PLKMJNHBGVFCDXSZPLKMJNHBGV";
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: `deploy with ${NEW_TO_RUN} today` }).returning();
    const context = await taskContext(f, comment!.id);
    const { prepared } = context as unknown as { prepared: { safeWakeComments: Array<{ id?: string; body: string }>;
      safeWakeCommentContext: { id: string; body: string } | null; paperclipWakePayload: unknown } };
    // The environment resolves after the task context is built (heartbeat.ts), and its values are registered.
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.runId, [NEW_TO_RUN]);
    type Locals = typeof prepared;
    const scope = { companyId: f.companyId, issueId: f.issueId, runId: f.runId };
    // What the run's preparation hands the runtime selection after the environment resolved.
    const afterEnvironment = providerInputRedaction.maskProviderInputAfterEnvironment as undefined |
      ((db: unknown, scope: unknown, context: Record<string, unknown>, locals: Locals) => Promise<Locals>);
    const locals = afterEnvironment
      ? await afterEnvironment(ctx.db, scope, context, prepared)
      : (await (providerInputRedaction.maskProviderContext as (db: unknown, scope: unknown, context: Record<string, unknown>) => Promise<void>)(
        ctx.db, scope, context), prepared);
    // The completion contract's requirements are built from these (runtime-selection.ts -> completion-contracts.ts).
    const { requests } = nativeCompletionRequestsWithSources(locals.safeWakeComments.length > 0 ? locals.safeWakeComments as never
      : locals.safeWakeCommentContext ? [locals.safeWakeCommentContext] as never : []);
    const text = JSON.stringify({ requests, wake: locals.paperclipWakePayload, comment: locals.safeWakeCommentContext });
    expect({ requests: requests.length > 0, newValue: text.includes(NEW_TO_RUN), keepsTheRest: requests.join(" ").includes("deploy with ") })
      .toEqual({ requests: true, newValue: false, keepsTheRest: true });
  }, 60_000);

  // The 4,000-byte cap is the Codex provider's (the Runner's Codex question response); OpenCode takes the portable contract's longer answers.
  it("(b) the answer cap is the bound provider's: a 4,500-byte OpenCode answer is sent, the same answer to Codex is not", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const kind of ["opencode", "codex"] as const) {
      const f = await task();
      await ctx.db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind } } } }).where(eq(heartbeatRuns.id, f.runId));
      const q = await answeredQuestion(f, `${"é".repeat(2_000)}${"a".repeat(500)}`);
      try {
        outcomes[kind] = await deliverNativeQuestionResponse(ctx.db, q.interaction as never).then(String, (error: Error) => `error:${error.message}`);
      } finally { q.unregister(); }
      outcomes[`${kind}Sent`] = q.sent.length;
    }
    expect(outcomes).toEqual({ opencode: "queued", opencodeSent: 1, codex: "error:provider_input_masked_too_long", codexSent: 0 });
  }, 60_000);

  it("(b) a valid 4,000-character answer whose mask makes it longer is never sent over the limit: it fails bounded, and the person is told", async () => {
    const f = await task();
    // An 8-character value: its mask (***REDACTED***) is 6 characters longer than the value itself.
    const short = "PQ7XK2ZM";
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, f.runId, short);
    const q = await answeredQuestion(f, `${"a".repeat(4_000 - short.length)}${short}`);
    const [hydrated] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, q.interaction.id));
    await ctx.db.insert(issueQuestionResponseDeliveries).values(questionResponseDeliveryValues(hydrated as never));
    const service = questionResponseDeliveryService(ctx.db, { heartbeat: { wakeup: vi.fn(async () => null) } as never,
      resolveNativeQuestion: (candidate) => deliverNativeQuestionResponse(ctx.db, candidate as never) });
    try {
      for (let attempt = 0; attempt < 8; attempt += 1) await service.deliver(q.interaction.id);
    } finally { q.unregister(); }
    const [delivery] = await ctx.db.select({ status: issueQuestionResponseDeliveries.status, errorCount: issueQuestionResponseDeliveries.errorCount })
      .from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, q.interaction.id));
    const told = (await ctx.db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, f.issueId)))
      .filter(row => row.body.includes("not sent to the agent"));
    const texts = q.sent.flatMap(payload => Object.values((payload.response as { answers?: Record<string, { text?: string }> } | undefined)?.answers ?? {})
      .map(answer => answer.text ?? ""));
    // The provider takes at most 4,000 bytes of answer text: anything sent must fit, or nothing is sent and the person is told.
    expect({ sent: q.sent.length, overLimit: texts.filter(text => Buffer.byteLength(text, "utf8") > 4_000).length, leaked: texts.some(text => text.includes(short)),
      status: delivery?.status, errorCount: delivery?.errorCount, told: told.length, saysTooLong: told.some(row => /too long/.test(row.body)) })
      .toEqual({ sent: 0, overLimit: 0, leaked: false, status: "failed", errorCount: 5, told: 1, saysTooLong: true });
  }, 60_000);

  it("(b) an answer that cannot be masked stops retrying after a bounded number of tries, and the person is told", async () => {
    const f = await task();
    const q = await answeredQuestion(f, `the key is ${OUTPUT_ONLY}`);
    // The answer's durable delivery, as the answer route saves it (issue-thread-interactions.ts).
    const [hydrated] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, q.interaction.id));
    await ctx.db.insert(issueQuestionResponseDeliveries).values(questionResponseDeliveryValues(hydrated as never));
    await f.breakRegistry();
    const service = questionResponseDeliveryService(ctx.db, { heartbeat: { wakeup: vi.fn(async () => null) } as never,
      resolveNativeQuestion: (candidate) => deliverNativeQuestionResponse(ctx.db, candidate as never) });
    try {
      for (let attempt = 0; attempt < 8; attempt += 1) await service.deliver(q.interaction.id);
    } finally { q.unregister(); }
    const [delivery] = await ctx.db.select({ status: issueQuestionResponseDeliveries.status, errorCount: issueQuestionResponseDeliveries.errorCount })
      .from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, q.interaction.id));
    const notices = await ctx.db.select({ body: issueComments.body }).from(issueComments)
      .where(eq(issueComments.issueId, f.issueId));
    const told = notices.filter(row => row.body.includes("not sent to the agent"));
    expect({ sent: q.sent.length, status: delivery?.status, errorCount: delivery?.errorCount, told: told.length,
      leaks: told.some(row => row.body.includes(OUTPUT_ONLY)) }).toEqual({ sent: 0, status: "failed", errorCount: 5, told: 1, leaks: false });
    // Nothing resends it after a repair: the notice says what to do.
    expect(told[0]?.body).toContain("Send your answer again");
  }, 60_000);

  it("(1) an id that holds a registered value is never sent: the answer's delivery fails closed", async () => {
    const f = await task();
    const q = await answeredQuestion(f, "the plain answer", `q-${OUTPUT_ONLY}`);
    let outcome: string;
    try {
      outcome = await deliverNativeQuestionResponse(ctx.db, q.interaction as never).then(String, (error: Error) => `error:${error.message}`);
    } finally { q.unregister(); }
    expect({ outcome, sent: q.sent.length, leaked: JSON.stringify(q.sent).includes(OUTPUT_ONLY) })
      .toEqual({ outcome: "error:provider_input_unmaskable", sent: 0, leaked: false });
  }, 60_000);

  it("(1) an id that holds a SHORT registered value (a 6-character PIN) is never sent either, and the saved answer is untouched", async () => {
    const f = await task();
    const pin = "K7Q2X9";
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, f.runId, pin);
    const q = await answeredQuestion(f, "the plain answer", `pin-${pin}`);
    let outcome: string;
    try {
      outcome = await deliverNativeQuestionResponse(ctx.db, q.interaction as never).then(String, (error: Error) => `error:${error.message}`);
    } finally { q.unregister(); }
    const [stored] = await ctx.db.select({ result: issueThreadInteractions.result }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, q.interaction.id));
    expect({ outcome, sent: q.sent.length, leaked: JSON.stringify(q.sent).includes(pin), stored: stored!.result })
      .toEqual({ outcome: "error:provider_input_unmaskable", sent: 0, leaked: false, stored: q.interaction.result });
  }, 60_000);

  it("(1) a fixed field name equal to a registered value blocks nothing: only ids and keys that carry data are checked", async () => {
    const f = await task();
    // An agent registers values equal to the response's own field names (and a short one).
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, f.runId, "answers");
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, f.runId, "text");
    const q = await answeredQuestion(f, "the plain answer", "why");
    try {
      expect(await deliverNativeQuestionResponse(ctx.db, q.interaction as never)).toBe("queued");
    } finally { q.unregister(); }
    const response = q.sent[0]?.response as { answers?: Record<string, unknown> } | undefined;
    expect(Object.keys(response?.answers ?? {})).toEqual(["why"]);
  }, 60_000);

  it("(2) a value cut by a clipped Pi preview leaves none of its characters, and the preview stays a prefix of the full copy", async () => {
    const f = await task();
    // The 4,000-character preview ends four characters into the value.
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: `${"x".repeat(4_000 - 4)}${OUTPUT_ONLY} and the end of the message` }).returning();
    const context = await taskContext(f, comment!.id);
    const wake = context.paperclipWake as { comments?: Array<{ id?: string; body?: string; bodyTruncated?: boolean }> } | undefined;
    const preview = wake?.comments?.find(item => item.id === comment!.id);
    const full = String((context.paperclipWakeComment as { body?: unknown } | undefined)?.body ?? "");
    expect({ truncated: preview?.bodyTruncated, dangling: (preview?.body ?? "").endsWith(OUTPUT_ONLY.slice(0, 4)),
      prefix: full.startsWith(preview?.body ?? "\u0000"), fullMasked: !full.includes(OUTPUT_ONLY), keepsTheEnd: full.includes("the end of the message") })
      .toEqual({ truncated: true, dangling: false, prefix: true, fullMasked: true, keepsTheEnd: true });
  }, 60_000);

  // (B) A card's question and choice ids are never rewritten, and the task's continuation carries every answered card to
  // every later run. An id that holds one of the task's values would refuse every later run, whatever the person sends.
  /** A card the agent asked, answered by the person, whose choice id holds `value`. */
  async function answeredCard(f: Awaited<ReturnType<typeof task>>, value: string) {
    const [interaction] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "which-key", prompt: "Which key?", selectionMode: "single", required: true, allowOther: false,
        options: [{ id: `key-${value}`, label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: "which-key", optionIds: [`key-${value}`] }] } }).returning();
    return interaction!;
  }
  /** A plain message from the person, and the task context of the run it wakes. */
  async function plainMessage(f: Awaited<ReturnType<typeof task>>) {
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId,
      body: "Use the first one, please." }).returning();
    return taskContext(f, comment!.id).then(context => ({ started: true, sent: JSON.stringify({
      continuation: context.prepared.executionContinuation, wake: context.prepared.paperclipWakePayload }) }),
    (error: Error) => ({ started: false, error: error.message, sent: "" }));
  }
  // Both notices: an answer this run carried and failed ("Answer not sent"), and one a later run leaves out ("Answer not
  // passed to the agent").
  const notices = async (issueId: string) => (await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
    .filter(comment => ["Answer not sent", "Answer not passed to the agent"]
      .includes((comment.presentation as { title?: string } | null)?.title ?? ""));

  it("(B) an answered card whose choice id holds a registered value leaves the task running: the run carrying it fails its delivery once and tells the person, and a plain message's run carries an id-free marker, not the ids", async () => {
    const f = await task();
    const card = await answeredCard(f, REGISTERED);
    // The answer's wake delivery, carried by the task's run.
    const [delivery] = await ctx.db.insert(issueQuestionResponseDeliveries).values({ companyId: f.companyId, issueId: f.issueId,
      interactionId: card.id, sourceRunId: f.runId, targetRunId: f.runId, correlationId: randomUUID(), payloadSha256: "0".repeat(64),
      status: "fallback_queued", deliveryMode: "wake_fallback", attemptCount: 1, acknowledgedAt: new Date() }).returning();
    const first = await plainMessage(f);
    const second = await plainMessage(f);
    const [after] = await ctx.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, delivery!.id));
    const told = await notices(f.issueId);
    expect({ started: [first.started, second.started], error: "error" in first ? first.error : null,
      ids: [first.sent, second.sent].some(sent => sent.includes(`key-${REGISTERED}`) || sent.includes(REGISTERED)),
      marker: [first.sent, second.sent].every(sent => sent.includes("An answer was withheld")),
      delivery: { status: after!.status, code: after!.lastErrorCode }, notices: told.length,
      tellsWhatToDo: told[0]?.body.includes("Send your answer as a plain message.") ?? false,
      // A conversation's run gets no marker, so the notice never promises one.
      promisesMarker: told[0]?.body.includes("the agent is told") ?? true })
      .toEqual({ started: [true, true], error: null, ids: false, marker: true,
        delivery: { status: "failed", code: "provider_input_id_holds_registered_value" }, notices: 1, tellsWhatToDo: true, promisesMarker: false });
  }, 60_000);

  it("(B) an answer already sent, whose choice id holds a value registered afterwards, is left out of later runs, and the person is told once", async () => {
    const f = await task();
    const late = "LATEVALUEMNPQRSTLATEVALUE";
    await answeredCard(f, late);
    const before = await plainMessage(f);
    // A value the task's run resolves to after the answer was sent.
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.runId, [late]);
    const after = await plainMessage(f);
    expect({ before: before.started, beforeHadIds: before.sent.includes(`key-${late}`), after: after.started,
      error: "error" in after ? after.error : null, afterHasIds: after.sent.includes(`key-${late}`) || after.sent.includes(late),
      marker: after.sent.includes("An answer was withheld"), notices: (await notices(f.issueId)).length,
      // It may have been sent before: the notice says so neutrally.
      neutral: (await notices(f.issueId)).map(notice => [(notice.presentation as { title?: string } | null)?.title,
        notice.body.startsWith("This answer isn't passed to the agent any more")]) })
      .toEqual({ before: true, beforeHadIds: true, after: true, error: null, afterHasIds: false, marker: true, notices: 1, neutral: [["Answer not passed to the agent", true]] });
  }, 60_000);

  // (A) Answers a run carries without naming it on their delivery: one whose wake was deferred while a turn held the task
  // (its delivery names no run; the run took the wake when it was promoted), and one coalesced into the queued run.
  it.each([
    ["an answer whose wake was deferred while a turn held the task, and the run took it when it was promoted", "deferred"],
    ["an answer coalesced into the queued run", "coalesced"],
  ] as const)("(A) %s fails once, and the person is told, when the run leaves it out", async (_name, how) => {
    const f = await task();
    const card = await answeredCard(f, REGISTERED);
    const [delivery] = await ctx.db.insert(issueQuestionResponseDeliveries).values({ companyId: f.companyId, issueId: f.issueId,
      interactionId: card.id, sourceRunId: f.runId, correlationId: randomUUID(), payloadSha256: "0".repeat(64), attemptCount: 1,
      acknowledgedAt: new Date(), ...(how === "deferred"
        ? { targetRunId: null, status: "fallback_queued", deliveryMode: "wake_fallback" }
        : { targetRunId: f.runId, status: "delivered", deliveryMode: "coalesced" }) }).returning();
    if (how === "deferred") {
      // The deferred wake, as promotion leaves it: bound to the run it started.
      await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
        reason: "issue_commented", status: "claimed", idempotencyKey: `question-response:${card.id}`, runId: f.runId });
    }
    const run = await plainMessage(f);
    const [after] = await ctx.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, delivery!.id));
    expect({ started: run.started, delivery: { status: after!.status, code: after!.lastErrorCode, run: after!.targetRunId },
      notices: (await notices(f.issueId)).length })
      .toEqual({ started: true, delivery: { status: "failed", code: "provider_input_id_holds_registered_value", run: f.runId }, notices: 1 });
  }, 60_000);

  it("(B) an agent reading the task's cards never reads back an id that holds a registered value; its other cards stay", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    const safe = await answeredCard(f, "plain-choice");
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/interactions`);
    const ids = (res.body as Array<{ id: string }>).map(card => card.id);
    expect({ status: res.status, raw: JSON.stringify(res.body).includes(REGISTERED), refused: ids.includes(refused.id), safe: ids.includes(safe.id) })
      .toEqual({ status: 200, raw: false, refused: false, safe: true });
  }, 60_000);

  it("(B) a run that reads the task's cards while one is left out never counts that answer as read: it stays owed after the run replies and succeeds", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    const safe = await answeredCard(f, "plain-choice");
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/interactions`);
    // The run's read receipts, written once the response has gone (one transaction for the whole result).
    const receipts = async () => (await ctx.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT))))
      .map(event => (event.payload as { interactionId?: string }).interactionId);
    await expect.poll(async () => (await receipts()).includes(safe.id), { timeout: 10_000 }).toBe(true);
    // The run replies on the task and succeeds.
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorAgentId: f.agentId, createdByRunId: f.runId,
      authorType: "agent", body: "Done." });
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const consumed = (card: { id: string }) => hasConsumedInteractionResponse(ctx.db, { companyId: f.companyId, issueId: f.issueId,
      runId: f.runId, agentId: f.agentId, payload: { mutation: "interaction", interactionId: card.id, interactionStatus: "answered" } });
    expect({ status: res.status, readReceipts: { refused: (await receipts()).includes(refused.id), safe: true },
      consumed: { refused: await consumed(refused), safe: await consumed(safe) } })
      .toEqual({ status: 200, readReceipts: { refused: false, safe: true }, consumed: { refused: false, safe: true } });
  }, 60_000);

  it("(A) an answer coalesced into this run whose own wake was bound to another run since is that run's: this run leaves its delivery alone, and tells the person once", async () => {
    const f = await task();
    const card = await answeredCard(f, REGISTERED);
    const [delivery] = await ctx.db.insert(issueQuestionResponseDeliveries).values({ companyId: f.companyId, issueId: f.issueId,
      interactionId: card.id, sourceRunId: f.runId, targetRunId: f.runId, correlationId: randomUUID(), payloadSha256: "0".repeat(64),
      attemptCount: 1, acknowledgedAt: new Date(), status: "delivered", deliveryMode: "coalesced" }).returning();
    // The answer's own wake, started later by another run of the task.
    const otherRunId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: otherRunId, companyId: f.companyId, agentId: f.agentId, status: "queued",
      invocationSource: "on_demand", contextSnapshot: { issueId: f.issueId } });
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      reason: "issue_commented", status: "queued", idempotencyKey: `question-response:${card.id}`, runId: otherRunId });
    const run = await plainMessage(f);
    const [after] = await ctx.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, delivery!.id));
    expect({ started: run.started, delivery: after!.status, notices: (await notices(f.issueId)).length })
      .toEqual({ started: true, delivery: "delivered", notices: 1 });
  }, 60_000);

  it("(B) an agent's chat bootstrap never carries back an id that holds a registered value; its other cards stay", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    // A value only the run's environment resolved to (its output registry).
    const outputOnly = await answeredCard(f, OUTPUT_ONLY);
    const safe = await answeredCard(f, "plain-choice");
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const app = routeApp(ctx.db, agent as never, issueRoutes);
    const one = await request(app).get(`/api/issues/${f.issueId}/chat-bootstrap`);
    const many = await request(app).get(`/api/companies/${f.companyId}/issues/chat-bootstrap`).query({ ids: f.issueId });
    const cards = (payload: { interactions?: Array<{ id: string }> } | undefined) => (payload?.interactions ?? []).map(card => card.id);
    const seen = [cards(one.body), cards((many.body as { items?: Array<{ interactions?: Array<{ id: string }> }> }).items?.[0])];
    const sent = JSON.stringify([one.body, many.body]);
    expect({ status: [one.status, many.status], raw: sent.includes(REGISTERED) || sent.includes(OUTPUT_ONLY),
      refused: seen.map(ids => ids.includes(refused.id) || ids.includes(outputOnly.id)), safe: seen.map(ids => ids.includes(safe.id)) })
      .toEqual({ status: [200, 200], raw: false, refused: [false, false], safe: [true, true] });
  }, 60_000);

  it("(B) an answer coalesced into another queued run, then left out by this run, still tells the person once", async () => {
    const f = await task();
    const card = await answeredCard(f, REGISTERED);
    const queuedRunId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: queuedRunId, companyId: f.companyId, agentId: f.agentId, status: "queued",
      invocationSource: "on_demand", contextSnapshot: { issueId: f.issueId } });
    await ctx.db.insert(issueQuestionResponseDeliveries).values({ companyId: f.companyId, issueId: f.issueId, interactionId: card.id,
      sourceRunId: f.runId, targetRunId: queuedRunId, correlationId: randomUUID(), payloadSha256: "0".repeat(64), attemptCount: 1,
      acknowledgedAt: new Date(), status: "delivered", deliveryMode: "coalesced" });
    const run = await plainMessage(f);
    expect({ started: run.started, marker: run.sent.includes("An answer was withheld"), notices: (await notices(f.issueId)).length })
      .toEqual({ started: true, marker: true, notices: 1 });
  }, 60_000);

  it("(B) an agent reading the task's queue never reads back a queued card's id that holds a registered value", async () => {
    const f = await task();
    // A value only the run's environment resolved to (its output registry), in the card's choice id.
    const card = await answeredCard(f, OUTPUT_ONLY);
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId: f.issueId, mutation: "interaction", interactionId: card.id, interactionStatus: "answered" } });
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const board = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect({ boardSeesTheCard: JSON.stringify(board.body).includes(card.id), status: res.status, raw: JSON.stringify(res.body).includes(OUTPUT_ONLY) })
      .toEqual({ boardSeesTheCard: true, status: 200, raw: false });
  }, 60_000);

  // An answer left out before the run's environment resolved, and one left out after (a value its environment resolved to):
  // the marker counts both.
  it("(B) the marker counts the answers left out before and after the environment resolved", async () => {
    const f = await task();
    const late = "LATEMIXEDVALUEQWRTZPLMNB";
    await answeredCard(f, REGISTERED);
    await answeredCard(f, late);
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId,
      body: "Use the first one, please." }).returning();
    const early = (await taskContext(f, comment!.id)).prepared.executionContinuation;
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.runId, [late]);
    const after = await withholdAfterEnvironment(ctx.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId },
      { continuation: early, context: {}, wakePayload: null });
    expect({ early: early?.withheldAnswers?.count, after: after.continuation?.withheldAnswers?.count }).toEqual({ early: 1, after: 2 });
  }, 60_000);

  // A checkbox confirmation's wake carries the selected options beside the card (checkboxSelection, issues.ts). When the card is
  // left out, so is its selection: the run starts, and nothing it is sent names the refused option id.
  it("(B) a checkbox confirmation whose selected option id holds a registered value: the run starts and is sent no selection", async () => {
    const f = await task();
    const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "request_checkbox_confirmation", sourceRunId: f.runId, status: "accepted", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, prompt: "Which keys may it use?", options: [{ id: `key-${REGISTERED}`, label: "The first" },
        { id: "key-plain", label: "The plain one" }] },
      result: { version: 1, outcome: "accepted", selectedOptionIds: [`key-${REGISTERED}`] } }).returning();
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [agent] = await ctx.db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    // The wake the confirmation sends (issues.ts), with its selection beside the card.
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      source: "issue.interaction", interactionId: card!.id, interactionKind: "request_checkbox_confirmation", interactionStatus: "accepted",
      checkboxSelection: { prompt: "Which keys may it use?", selectedOptionIds: [`key-${REGISTERED}`],
        selectedOptions: [{ id: `key-${REGISTERED}`, label: "The first", description: null }] } };
    const sent = await prepareHeartbeatTaskContext(ctx.db, { run: run!, agent: agent!,
      task: { issueRef: issue as never, issueContext: issue as never, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} as never, recovering: false },
      services: { issuesSvc: { getAncestors: async () => [] } as never, getPinnedSkillTestContext: async () => null } })
      .then(prepared => maskProviderInputAfterEnvironment(ctx.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId }, context,
        { paperclipWakePayload: prepared.paperclipWakePayload, safeWakeComments: prepared.safeWakeComments,
          safeWakeCommentContext: prepared.safeWakeCommentContext, executionContinuation: prepared.executionContinuation }))
      .then(masked => ({ started: true, sent: JSON.stringify([masked, context]) }), (error: Error) => ({ started: false, sent: error.message }));
    expect({ started: sent.started, carriesId: sent.sent.includes(REGISTERED) }).toEqual({ started: true, carriesId: false });
  }, 60_000);
});
