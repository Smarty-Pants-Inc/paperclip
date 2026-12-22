// Ours (fork-only), never-OK: a person's saved answers reach a reader only as the provider input masks them (withheld-answers.ts:
// the values registered for every run of the task and the reading run, both registries).
// - A run read returns the run's saved continuation masked, even when the answer's text holds a value registered on
//   another run of the task, and whenever the snapshot was saved.
// - An agent reading its run's saved continuation (its task-context tool, the full view) after a card's id came to hold a
//   registered value is told of one left-out answer, not two, and is told the person was asked only once that notice is
//   written.
// Each case was caught RED. Real PostgreSQL, the real heartbeat-run route and the real runner tool; nothing is mocked.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { beforeEach, expect, it } from "vitest";
import { agents, environmentLeases, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { toEnvironmentLease } from "../services/environments.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { selectHeartbeatRuntime } from "../services/heartbeat/runtime-selection.js";
import { issueService } from "../services/issues.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { maskProviderInputAfterEnvironment } from "../services/provider-input-redaction.js";
import { preparedContextSnapshot, storedRevisionSha256, withholdAfterEnvironment } from "../services/withheld-answers.js";
import { agentRoutes } from "../routes/agents.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry, runContextWithRedactionHistory } from "../services/run-secret-redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

// A value registered for the task's live run, one only its environment resolved to, and one registered on an earlier run
// of the same task (that run's tool registry only).
const REGISTERED = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const OUTPUT_ONLY = "ZXWVTSRQPNMLKJHGZXWVTSRQPN";
const EARLIER_RUN = "HJKLMNBVCXZQWERTHJKLMNBVCX";

describeEmbeddedPostgres("a person's saved answers reach a reader only as the provider input masks them", () => {
  const ctx = useEmbeddedPostgres("paperclip-saved-answer-projection-");
  beforeEach(() => {
    // Registration, projection and native instruction bundles share one isolated home.
    const home = createIsolatedTestHome();
    const previous = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home.home;
    return () => {
      if (previous === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    };
  });

  /** A task with a running native run that holds both kinds of registered values, and an earlier finished run that
   * registered another value. */
  async function task() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Saved answers");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const issueId = randomUUID(), runId = randomUUID(), earlierRunId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agent!.id });
    await ctx.db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId: agent!.id, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", startedAt: new Date(Date.now() - 600_000), finishedAt: new Date(Date.now() - 300_000),
      runtimeModeResolvedAt: new Date(Date.now() - 600_000), contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", startedAt: new Date(), runtimeModeResolvedAt: new Date(),
      responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await createRunSecretRedactionRegistry(ctx.db).register(companyId, runId, REGISTERED);
    await createRunOutputSecretStore(ctx.db).registerAll(companyId, runId, [OUTPUT_ONLY]);
    await createRunSecretRedactionRegistry(ctx.db).register(companyId, earlierRunId, EARLIER_RUN);
    return { companyId, userId, actor, agentId: agent!.id, issueId, runId, earlierRunId };
  }

  /** A card the agent asked, answered by the person: a choice whose id is `optionId`, or written text. */
  async function answeredCard(f: Awaited<ReturnType<typeof task>>, answer: { optionId: string } | { otherText: string }) {
    const [interaction] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "which", prompt: "Which?", selectionMode: "single", required: true, allowOther: true,
        options: [{ id: "optionId" in answer ? answer.optionId : "something-else", label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: "which", ...("optionId" in answer ? { optionIds: [answer.optionId] }
        : { optionIds: [], otherText: answer.otherText }) }] } }).returning();
    return interaction!;
  }

  async function prepare(f: Awaited<ReturnType<typeof task>>, recovering = false, body = "Carry on, please.") {
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId,
      body }).returning();
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [agent] = await ctx.db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    const preparation = createHeartbeatRunPreparation(ctx.db);
    const issueContext = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const prepared = await prepareHeartbeatTaskContext(ctx.db, { run: run!, agent: agent!,
      task: { issueRef: issueContext, issueContext, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering },
      services: { issuesSvc: issueService(ctx.db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext } });
    return { run: run!, agent: agent!, issue: issue!, issueContext, context, prepared };
  }

  /** The run's preparation for a plain message, and the continuation it saved on the run (as runtime selection saved it). */
  async function savedContinuation(f: Awaited<ReturnType<typeof task>>) {
    const { run, context } = await prepare(f);
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { ...(run.contextSnapshot as Record<string, unknown>),
      executionContinuation: context.executionContinuation } }).where(eq(heartbeatRuns.id, f.runId));
    return JSON.stringify(context.executionContinuation ?? null);
  }

  it("keeps an aborted reattachment's pre-selection snapshot masked after environment registration", async () => {
    const f = await task();
    const late = `environment-${randomUUID()}`;
    const refused = await answeredCard(f, { optionId: `choice-${REGISTERED}` });
    const sibling = await answeredCard(f, { otherText: `Cedar ${EARLIER_RUN} and ${late}` });
    const { context, prepared } = await prepare(f, true);
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.runId, [late]);
    const { wakePayload, continuation } = await withholdAfterEnvironment(ctx.db, f,
      { context, continuation: prepared.executionContinuation, wakePayload: prepared.paperclipWakePayload });
    await maskProviderInputAfterEnvironment(ctx.db, f, context, { paperclipWakePayload: wakePayload }, prepared.refreshProviderExcerpts);
    // The execution-start write can commit even if the agent gate aborts before selection.
    const startContext = await preparedContextSnapshot(ctx.db, context, f);
    const [saved] = await ctx.db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(startContext) })
      .where(eq(heartbeatRuns.id, f.runId)).returning({ context: heartbeatRuns.contextSnapshot });
    const snapshot = JSON.stringify(saved!.context);
    const [stored] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, sibling.id));
    expect(JSON.stringify(stored!.result).includes(late)).toBe(true);
    expect({ kept: snapshot.includes(sibling.id) && snapshot.includes("Cedar"), omitted: !snapshot.includes(refused.id),
      count: continuation?.withheldAnswers?.count, earlier: snapshot.includes(EARLIER_RUN), environment: snapshot.includes(late),
      provider: JSON.stringify(continuation).includes(late) })
      .toEqual({ kept: true, omitted: true, count: 1, earlier: false, environment: false, provider: false });
  }, 60_000);

  it("rechecks at the snapshot write without replacing the original message revision", async () => {
    const f = await task();
    const late = `late-${randomUUID()}`;
    const body = `Carry on with ${late}.`;
    const { context, prepared } = await prepare(f, true, body);
    const message = prepared.executionContinuation!.messages.find(entry => entry.body === body)!;
    expect(message).toBeDefined();
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.earlierRunId, [late]);
    const copy = await preparedContextSnapshot(ctx.db, context, f);
    const [saved] = await ctx.db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(copy) })
      .where(eq(heartbeatRuns.id, f.runId)).returning({ context: heartbeatRuns.contextSnapshot });
    const envelope = saved!.context!.executionContinuation as { storedRevisions: { messages: Record<string, string> } };
    expect({ original: message.body === body, digest: envelope.storedRevisions.messages[message.id] === storedRevisionSha256(body),
      top: JSON.stringify(envelope).includes(late), wake: JSON.stringify(saved!.context!.paperclipWake).includes(late) })
      .toEqual({ original: true, digest: true, top: false, wake: false });
  }, 60_000);

  async function select(f: Awaited<ReturnType<typeof task>>, beforeNativeRuntimeSelection?: () => Promise<void>) {
    const { run, agent, issue, issueContext, context, prepared } = await prepare(f);
    const [lease] = await ctx.db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId }).returning();
    return selectHeartbeatRuntime(ctx.db, {
      run, agent, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true,
        runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
      task: { issueRef: issue, issueContext, context, ...prepared, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null,
        isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: process.env.PAPERCLIP_HOME!, repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: toEnvironmentLease(lease!) } },
      config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
        issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(ctx.db), runtimeEnv: {},
      beforeNativeRuntimeSelection, onAdapterEvent: async () => {}, onNativeLifecycleSelected() {},
      onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
    });
  }

  it.each([false, true])("preserves the last safe envelope when selection cannot project a replacement (fault: %s)", async fault => {
    const f = await task();
    const answer = await answeredCard(f, { otherText: "Cedar" });
    const previous = { messages: [{ id: randomUUID(), body: "Previous safe message" }] };
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ executionContinuation: previous })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    let reached = false;
    const selected = await select(f, async () => {
      reached = true;
      if (fault) await ctx.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"paperclipOutputSecretRedactions":null}'::jsonb` })
        .where(eq(heartbeatRuns.id, f.earlierRunId));
    }).then(result => result.selected, error => {
      if (error instanceof Error && error.message === "run_secret_registry_unreadable") return false;
      throw error;
    });
    const [saved] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const envelope = saved!.contextSnapshot?.executionContinuation;
    if (fault) expect(envelope).toEqual(previous);
    expect({ reached, selected, prior: JSON.stringify(envelope)?.includes("Previous safe message"),
      current: JSON.stringify(envelope)?.includes(answer.id), admitted: Boolean(saved!.runnerProfileJson?.nativeExecutionInput) })
      .toEqual({ reached: true, selected: !fault, prior: fault, current: !fault, admitted: !fault });
  }, 60_000);

  it.each([true, false])("masks the served wake and native input without changing recovery (top-level envelope: %s)", async topLevel => {
    const f = await task();
    const late = `later-${randomUUID()}`;
    await answeredCard(f, { otherText: `Cedar ${late}` });
    const { context } = await prepare(f);
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(context) }).where(eq(heartbeatRuns.id, f.runId));
    expect((await select(f)).selected).toBe(true);
    if (!topLevel) await ctx.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'executionContinuation'` })
      .where(eq(heartbeatRuns.id, f.runId));
    const saved = async () => (await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
    const before = await saved();
    expect(JSON.stringify(before.contextSnapshot?.paperclipWake).includes(late)).toBe(true);
    expect(JSON.stringify(before.runnerProfileJson?.nativeExecutionInput).includes(late)).toBe(true);
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.earlierRunId, [late]);
    const res = await request(routeApp(ctx.db, f.actor, agentRoutes)).get(`/api/heartbeat-runs/${f.runId}`).expect(200);
    const after = await saved();
    expect(after.runnerProfileJson).toEqual(before.runnerProfileJson);
    expect(after.contextSnapshot).toEqual(before.contextSnapshot);
    const wake = JSON.stringify(res.body.contextSnapshot.paperclipWake);
    const input = JSON.stringify(res.body.runnerProfileJson.nativeExecutionInput);
    expect({ wake: wake.includes(late), native: input.includes(late), any: JSON.stringify(res.body).includes(late),
      kept: wake.includes("Cedar") && input.includes("Cedar") }).toEqual({ wake: false, native: false, any: false, kept: true });
  }, 60_000);

  // The run's saved continuation keeps the task's other answers. One of them holds, in the person's own words, a value
  // registered on an earlier run of the task. A run read masked it with the live run's tool registry only, so the value
  // came back. Now the run read returns the continuation's masked projection (every run of the task, both registries),
  // whenever and however the snapshot was saved, and the answer stays (masked).
  it("never-OK: a run read never returns a saved answer's value registered on another run of the task", async () => {
    const f = await task();
    const written = await answeredCard(f, { otherText: `Because ${EARLIER_RUN} expires` });
    const saved = await savedContinuation(f);
    expect(saved.includes(written.id), "the saved continuation carries the answer").toBe(true);
    const res = await request(routeApp(ctx.db, f.actor, agentRoutes)).get(`/api/heartbeat-runs/${f.runId}`);
    const sent = JSON.stringify(res.body);
    expect({ status: res.status, raw: sent.includes(EARLIER_RUN) || sent.includes(REGISTERED) || sent.includes(OUTPUT_ONLY),
      answer: sent.includes(written.id) }).toEqual({ status: 200, raw: false, answer: true });
  }, 60_000);

  // A card's choice id comes to hold a registered value after the run saved its continuation. The card is both a human
  // response and an outcome of the continuation (same id): one answer is left out, so the marker counts one. Its marker
  // says the person was asked to resend it only once that notice exists: the read arranges the card's one notice.
  it("never-OK: an answer left out on a saved-continuation read is counted once, and the person's notice exists", async () => {
    const f = await task();
    const LATE = "PLMOKNIJBUHVYGCTFXRDZESWAQ";
    const card = await answeredCard(f, { optionId: `key-${LATE}` });
    const saved = await savedContinuation(f);
    expect(saved.includes(card.id), "saved before the value was registered").toBe(true);
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, f.runId, LATE);
    // The run's own binding, as the runner holds it (an assignment run, as the runner tools' own suite binds one).
    await ctx.db.update(heartbeatRuns).set({ responsibleUserId: null }).where(eq(heartbeatRuns.id, f.runId));
    const authority = new PaperclipRunnerToolAuthority(ctx.db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId });
    const read = JSON.stringify(await authority.execute({ tool: "get_task_context", callId: "full-context", arguments: { view: "full", offset: 0 } }));
    const marker = /\\?"withheldAnswers\\?":\{\\?"count\\?":(\d+),\\?"note\\?":\\?"([^"\\]*)/.exec(read);
    const [notice] = await ctx.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, `unmaskable-answer:${card.id}`)));
    expect({ raw: read.includes(LATE), count: marker ? Number(marker[1]) : null, asked: Boolean(marker?.[2].includes("The person was asked")),
      notice: Boolean(notice) }).toEqual({ raw: false, count: 1, asked: true, notice: true });
  }, 60_000);
});
