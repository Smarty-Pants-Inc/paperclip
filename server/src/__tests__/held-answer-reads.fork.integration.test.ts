import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  issueThreadInteractions } from "@paperclipai/db";
import { takeHeldAnswers } from "../services/question-response-delivery.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "./helpers/query-plan.js";

describe("taking held answers under the task lock", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), other = randomUUID(), peer = randomUUID();
  const at = new Date("2026-01-01T12:00:00Z");
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("held-answer-reads-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.insert(companies).values([{ id: companyId, name: "One", issuePrefix: "ONE" }, { id: other, name: "Two", issuePrefix: "TWO" }]);
    await db.insert(agents).values([{ id: agentId, companyId, name: "A", adapterType: "paperclip_runner" }, { id: peer, companyId: other, name: "B" }]);
    await db.execute(sql`insert into issues (company_id, title) select ${companyId}, 'Other ' || n from generate_series(1, 4096) n`);
    await db.execute(sql`insert into issue_comments (company_id, issue_id, body) select company_id, id, 'Other' from issues`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, context_snapshot, status)
      select company_id, ${agentId}, jsonb_build_object('issueId', id), 'succeeded' from issues`);
    await db.execute(sql`analyze issue_comments`);
    await db.execute(sql`analyze heartbeat_runs`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function held() {
    const issueId = randomUUID(), wakeId = randomUUID(), card = randomUUID(), answer = randomUUID();
    await db.insert(issues).values({ companyId, id: issueId, title: "Held" });
    await db.insert(issueThreadInteractions).values({ companyId, issueId, id: card, kind: "ask_user_questions", status: "answered",
      payload: { version: 1, questions: [{ id: "which", prompt: "Which?", selectionMode: "single", required: true, allowOther: false,
        options: [{ id: "one", label: "One" }] }] }, result: { version: 1, answers: [{ questionId: "which", optionIds: ["one"] }] } });
    const wake = { companyId, agentId, source: "automation", requestedByActorType: "user", requestedByActorId: "person", requestedAt: at };
    await db.insert(agentWakeupRequests).values([{ ...wake, id: wakeId, status: "queued", payload: { issueId } },
      { ...wake, id: answer, status: "cancelled", idempotencyKey: `question-response:${card}`,
        payload: { issueId, interactionId: card, mutation: "interaction", interactionStatus: "answered", heldByPersonStop: randomUUID() } }]);
    const take = async (wakeCommentId?: unknown) => (await takeHeldAnswers(db, { companyId, wakeId, context: { wakeCommentId } })).context.interactionIds;
    const run = { companyId, agentId, status: "failed", contextSnapshot: { issueId, interactionIds: [card] } };
    return { issueId, wakeId, card, answer, run, take };
  }

  it("checks the exact comment and only strictly later conversation resets", async () => {
    const { issueId, take, card } = await held();
    const id = `a${randomUUID().slice(1)}`, reset = { issueId, companyId, body: " /new " };
    await db.insert(issueComments).values({ ...reset, id, createdAt: at });
    for (const value of [undefined, null, "bad", id.toUpperCase(), id.replaceAll("-", "")]) expect(await take(value)).toEqual([card]);
    expect(await take(` ${id} `)).toBeUndefined();
    await db.insert(issueComments).values({ ...reset, createdAt: new Date(at.getTime() + 1) });
    expect(await take()).toBeUndefined();
  });

  it("does not normalize a noncanonical payload issue into a reset match", async () => {
    const { issueId, wakeId, answer, take, card } = await held();
    await db.insert(issueComments).values({ issueId, companyId, body: "/new", createdAt: new Date(at.getTime() + 1) });
    for (const id of [wakeId, answer]) await db.update(agentWakeupRequests)
      .set({ payload: sql`payload || jsonb_build_object('issueId', ${issueId.replaceAll("-", "")}::text)` }).where(eq(agentWakeupRequests.id, id));
    expect(await take()).toEqual([card]);
    // Neither malformed value can reach the downstream card lookup.
    await db.update(agentWakeupRequests).set({ payload: { issueId: "bad", heldByPersonStop: true } }).where(eq(agentWakeupRequests.id, answer));
    await db.update(agentWakeupRequests).set({ payload: { issueId: "bad" } }).where(eq(agentWakeupRequests.id, wakeId));
    expect(await take()).toBeUndefined();
  });

  it("finds the earlier taker even after the wake points to a failed retry with no turn", async () => {
    const { take, run, answer, card } = await held();
    const first = randomUUID(), retry = randomUUID();
    await db.insert(heartbeatRuns).values({ ...run, id: first, createdAt: at });
    await db.insert(heartbeatRuns).values({ ...run, id: retry, retryOfRunId: first, createdAt: at });
    await db.update(agentWakeupRequests).set({ runId: retry, status: "coalesced" }).where(eq(agentWakeupRequests.id, answer));
    expect(await take()).toEqual([card]);
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: first, seq: 1, eventType: "turn.started" });
    expect(await take()).toBeUndefined();
  });

  it.each([
    ["finished after the answer but before the retry", at, 10, false],
    ["exactly one minute before the answer", at, -60, false],
    ["outside the allowance", at, -62, true],
    ["still running", at, null, false],
    ["no resolution time", null, -600, false],
    ["nonfinite resolution time", sql`'infinity'::timestamptz`, -600, false],
  ] as const)("uses the card clock, not the retry clock: %s", async (_, resolvedAt, seconds, owed) => {
    const { take, run, card, answer } = await held();
    await db.update(issueThreadInteractions).set({ resolvedAt }).where(eq(issueThreadInteractions.id, card));
    await db.insert(heartbeatRuns).values({ ...run, status: seconds === null ? "running" : "succeeded",
      createdAt: new Date(at.getTime() - 700_000), finishedAt: seconds === null ? null : new Date(at.getTime() + seconds * 1000) });
    const retry = randomUUID();
    await db.insert(heartbeatRuns).values({ ...run, id: retry, createdAt: new Date(at.getTime() + 600_000) });
    await db.update(agentWakeupRequests).set({ runId: retry, status: "coalesced", requestedAt: new Date(at.getTime() + 600_000) })
      .where(eq(agentWakeupRequests.id, answer));
    expect(await take()).toEqual(owed ? [card] : undefined);
  });

  it.each(["queued", "running", "scheduled_retry", "succeeded", "dispatch", "legacy"])("counts %s as taken", async kind => {
    const { take, run } = await held();
    await db.insert(heartbeatRuns).values({ ...run, ...(kind === "dispatch" ? { resultJson: { firstTurnDispatchCommitted: true } }
      : kind === "legacy" ? { runtimeMode: "legacy", startedAt: at, runtimeModeResolvedAt: at } : { status: kind }) });
    expect(await take()).toBeUndefined();
  });

  it("requires the same company, context issue, card and evidence of a turn", async () => {
    const { take, run, issueId, card } = await held();
    await db.insert(heartbeatRuns).values([
      { ...run, companyId: other, agentId: peer, status: "succeeded" },
      { ...run, status: "succeeded", issueId, contextSnapshot: { taskId: issueId, interactionIds: [card] } },
      { ...run, status: "succeeded", contextSnapshot: { issueId, interactionIds: null } },
      { ...run, status: "succeeded", contextSnapshot: { issueId, interactionIds: ["malformed"] } },
      { ...run, resultJson: { firstTurnDispatchCommitted: "true" }, runtimeMode: "native", startedAt: at, runtimeModeResolvedAt: at },
      { ...run, runtimeMode: "legacy", startedAt: at },
    ]);
    expect(await take()).toEqual([card]);
  });

  it("does not read unrelated tasks' comments or runs", async () => {
    const { take, card, run, issueId } = await held();
    const id = randomUUID();
    await db.insert(issueComments).values({ id, issueId, companyId, body: "Continue" });
    await db.insert(heartbeatRuns).values(run);
    const { result, queries } = await captureClientQueries(db, () => take(id));
    expect(result).toEqual([card]);
    for (const [marker, relation] of [["heldByPersonStop", "issue_comments"], ["firstTurnDispatchCommitted", "heartbeat_runs"]] as const) {
      const read = queries.find(q => q.query.includes(marker))!;
      const [row] = await db.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
      const custom = (row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan;
      for (const plan of [custom, await explainGenericPlanTree(db, read)]) {
        const examined = flattenRawPlan(plan).filter(node => node["Relation Name"] === relation).reduce((sum, node) =>
          sum + Number(node["Actual Loops"]) * (Number(node["Actual Rows"]) + Number(node["Rows Removed by Filter"] ?? 0)), 0);
        expect(examined).toBeGreaterThan(0);
        expect.soft(examined, relation).toBeLessThan(100);
      }
    }
  });
});
