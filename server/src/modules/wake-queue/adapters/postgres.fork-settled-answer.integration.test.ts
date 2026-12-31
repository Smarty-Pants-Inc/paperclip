// test-budget:allow-standalone-db: isolate the long task's run and event statistics for the receipt plan.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { captureClientQueries, flattenRawPlan } from "../../../__tests__/helpers/query-plan.js";
import { useEmbeddedPostgres } from "../../../__tests__/helpers/route-test-harness.js";
import { hasConsumedInteractionResponse, INTERACTION_RESPONSE_READ_EVENT, recordInteractionResponseRead, resultRevisionSql } from "../../../services/queued-interaction-response.js";
import { createReleaseIssueExecution } from "../application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "./postgres.js";

describe("a second card queues a turn before the reader of the first answer releases", () => {
  const ctx = useEmbeddedPostgres("wake-settled-answer-");
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    await ctx.db.insert(companies).values({ id: companyId, name: "Two answers", issuePrefix: "TWO" });
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "process" });
  });

  it.each([
    { mode: "replied", owed: false }, { mode: "successor failed", owed: false },
    { mode: "silent", owed: true }, { mode: "failed", owed: true },
    { mode: "reply before read", owed: true }, { mode: "changed", owed: true },
    { mode: "separate instruction", owed: true },
  ])("first answer: $mode", async ({ mode, owed }) => {
    const { db } = ctx;
    const issueId = randomUUID(), a = randomUUID(), b = randomUUID(), c = randomUUID();
    const issue = { id: issueId, companyId, assigneeAgentId: agentId };
    await db.insert(issues).values({ ...issue, title: "Plan the trip", status: "in_progress" });
    const run = { companyId, agentId, issueId, invocationSource: "automation", responsibleUserId: "owner", contextSnapshot: { issueId } };
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => "owner", resolveSessionBeforeForWakeup: async () => null,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    });
    async function answer(sourceRunId: string, question: string, choice: string, status: string) {
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId, createdByAgentId: agentId,
        kind: "ask_user_questions", status: "answered", resolvedByUserId: "owner", resolvedAt: new Date(),
        payload: { version: 1, questions: [{ id: question, prompt: question, selectionMode: "single", options: [{ id: choice, label: choice }] }] },
        result: { version: 1, answers: [{ questionId: question, optionIds: [choice] }] },
      }).returning({ id: issueThreadInteractions.id, status: issueThreadInteractions.status, resolvedAt: issueThreadInteractions.resolvedAt,
        resultSha256: resultRevisionSql(sql`${issueThreadInteractions.result}`) });
      const context = { issueId, sourceRunId, interactionId: card!.id, interactionKind: "ask_user_questions", interactionStatus: card!.status,
        mutation: "interaction", source: "issue.interaction.respond", wakeReason: "issue_commented" };
      const wakeId = randomUUID();
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", reason: "issue_commented", status,
        requestedByActorType: "user", requestedByActorId: "owner", payload: { ...context, _paperclipWakeContext: context } });
      return { card: card!, wakeId, context };
    }
    async function read(runId: string, { card }: Awaited<ReturnType<typeof answer>>) {
      await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
      await recordInteractionResponseRead(db, { companyId, agentId, issue, runId, interactions: [card] });
      const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      expect(events.filter(event => event.eventType === INTERACTION_RESPONSE_READ_EVENT).map(event => event.payload?.interactionId))
        .toEqual([card.id]);
    }
    const reply = (runId: string, body: string) => db.insert(issueComments).values({ companyId, issueId, authorAgentId: agentId, createdByRunId: runId, body });
    // A process that exited unsuccessfully has no outstanding recovery hold to prevent the drain.
    const end = (id: string, failed = false) => db.update(heartbeatRuns).set({ finishedAt: new Date(), status: failed ? "failed" : "succeeded",
      ...(failed ? { errorCode: "adapter_failed", exitCode: 1, resultJson: { failureCause: "exit_code_1" } } : {}),
    }).where(eq(heartbeatRuns.id, id));

    await db.insert(heartbeatRuns).values({ ...run, id: a, status: "running", startedAt: new Date() });
    const first = await answer(a, "where", "Paris", "deferred_issue_execution");
    await end(a);
    await db.insert(heartbeatRuns).values({ ...run, id: b, status: "running", startedAt: new Date() });
    if (mode === "reply before read") await reply(b, "I'll check the destination.");
    await read(b, first);
    if (mode !== "silent" && mode !== "reply before read") await reply(b, "I'll plan for Paris.");
    // The second answer already owns the next turn when B releases. W1 never gets checked against B here.
    const second = await answer(b, "when", "June", "queued");
    await db.insert(heartbeatRuns).values({ ...run, id: c, status: "queued", wakeupRequestId: second.wakeId, contextSnapshot: second.context });
    await db.update(agentWakeupRequests).set({ runId: c }).where(eq(agentWakeupRequests.id, second.wakeId));
    await end(b, mode === "failed");
    const firstWake = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, first.wakeId)))[0]!;
    expect((await release({ companyId, runId: b, now: new Date() })).outcome.kind).toBe("released");
    expect(await firstWake()).toMatchObject({ status: "deferred_issue_execution", runId: null });

    // C replies, but only reads the second card. Its reply must not make a silent B look successful.
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, c));
    await read(c, second);
    await reply(c, "I'll plan for June.");
    await end(c, mode === "successor failed");
    await db.update(agentWakeupRequests).set({ status: mode === "successor failed" ? "failed" : "completed" }).where(eq(agentWakeupRequests.id, second.wakeId));
    if (mode === "changed") await db.update(issueThreadInteractions).set({
      result: { version: 1, answers: [{ questionId: "where", optionIds: [], otherText: "Rome" }] },
    }).where(eq(issueThreadInteractions.id, first.card.id));
    const note = randomUUID();
    if (mode === "separate instruction") {
      await db.insert(issueComments).values({ id: note, companyId, issueId, authorUserId: "owner", body: "Check train times too." });
      // Promotion also takes a single comment from the payload, even without a batch in the context.
      await db.update(agentWakeupRequests).set({ payload: { ...first.context, commentId: note, _paperclipWakeContext: first.context } })
        .where(eq(agentWakeupRequests.id, first.wakeId));
    }
    const { outcome } = await release({ companyId, runId: c, now: new Date(), suppressImmediateRecovery: true });
    const saved = await firstWake();
    const extra = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, first.wakeId));
    expect({ outcome: outcome.kind, status: saved.status, runs: extra.length }).toEqual(owed
      ? { outcome: "promoted", status: "queued", runs: 1 } : { outcome: "released", status: "cancelled", runs: 0 });
    expect(saved.runId).toBe(owed ? extra[0]!.id : null);
    if (mode === "separate instruction") expect(extra[0]!.contextSnapshot?.wakeCommentIds).toContain(note);
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, second.wakeId))).toEqual([{ id: c }]);
  });

  it("does not read a long task's old turns to check a new answer", async () => {
    const { db } = ctx;
    const issueId = randomUUID(), runId = randomUUID(), interactionId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Long task", assigneeAgentId: agentId });
    await db.execute(sql`with history as (
      insert into heartbeat_runs (company_id, agent_id, issue_id, status, created_at, started_at, finished_at, context_snapshot)
      select ${companyId}, ${agentId}, ${issueId}, 'succeeded', now() - interval '2 days', now() - interval '2 days', now() - interval '1 day',
        jsonb_build_object('issueId', ${issueId}::text) from generate_series(1, 400)
      returning id, company_id, agent_id, issue_id, finished_at
    ), replies as (
      insert into issue_comments (company_id, issue_id, author_agent_id, created_by_run_id, body, created_at)
      select company_id, issue_id, agent_id, id, 'Earlier reply', finished_at from history
    ) insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at)
      select company_id, agent_id, id, n, 'text.delta', finished_at from history cross join generate_series(1, 8) n`);
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, kind: "request_confirmation", status: "accepted",
      resolvedAt: new Date(), payload: { version: 1, prompt: "Proceed?" } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(issueComments).values({ companyId, issueId, authorAgentId: agentId, createdByRunId: runId, body: "Other reply" });
    await db.execute(sql`analyze heartbeat_runs, heartbeat_run_events, issue_comments, issue_thread_interactions`);
    const { queries, result } = await captureClientQueries(db, () => hasConsumedInteractionResponse(db, { companyId, agentId, issueId, runId,
      payload: { mutation: "interaction", interactionId, interactionStatus: "accepted" } }));
    expect(result).toBe(false);
    const receipt = queries.find(q => q.query.includes("response_read"))!;
    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, FORMAT JSON) ${receipt.query}`, receipt.params as never[]);
    const nodes = flattenRawPlan((explain!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan);
    const examined = nodes.filter(n => ["heartbeat_runs", "heartbeat_run_events"].includes(String(n["Relation Name"])))
      .reduce((sum, n) => sum + Number(n["Actual Loops"]) * (Number(n["Actual Rows"]) + Number(n["Rows Removed by Filter"] ?? 0)), 0);
    expect(examined).toBeLessThan(64);
  });
});
