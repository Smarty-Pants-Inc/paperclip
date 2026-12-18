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
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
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
    return { companyId, userId, actor, agentId: agent!.id, issueId, runId };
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

  /** The run's preparation for a plain message, and the continuation it saved on the run (as runtime selection saved it). */
  async function savedContinuation(f: Awaited<ReturnType<typeof task>>) {
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId,
      body: "Carry on, please." }).returning();
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [agent] = await ctx.db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    await prepareHeartbeatTaskContext(ctx.db, { run: run!, agent: agent!,
      task: { issueRef: issue as never, issueContext: issue as never, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} as never, recovering: false },
      services: { issuesSvc: { getAncestors: async () => [] } as never, getPinnedSkillTestContext: async () => null } });
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { ...(run!.contextSnapshot as Record<string, unknown>),
      executionContinuation: context.executionContinuation } }).where(eq(heartbeatRuns.id, f.runId));
    return JSON.stringify(context.executionContinuation ?? null);
  }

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
