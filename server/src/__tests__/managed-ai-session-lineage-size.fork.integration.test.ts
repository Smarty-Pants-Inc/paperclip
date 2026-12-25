import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issues, runIdentityContexts } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { nativeSessionLineage, recordPersonScopedRead, stampReadTrackedRun } from "../services/managed-ai-session-personal-use.js";

// Every start of a conversation on the company's own AI account asks who its earlier runs were for. A long conversation has
// hundreds of runs, each with a large saved context and profile: none of that may be read to answer the question.
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("paperclip-lineage-size-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => { await database?.cleanup(); });

async function conversation() {
  const companyId = randomUUID(), agentId = randomUUID(), taskId = randomUUID(), nativeSessionId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Lineage size", issuePrefix: `Z${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Lyra", adapterType: "paperclip_runner", adapterConfig: {}, status: "active" });
  await db.insert(issues).values({ id: taskId, companyId, title: "A long task", status: "in_progress", workMode: "standard", assigneeAgentId: agentId });
  const run = (values: Record<string, unknown>) => db.insert(heartbeatRuns).values({ companyId, agentId, nativeSessionId,
    status: "succeeded", runtimeMode: "native", invocationSource: "on_demand", responsibleUserId: "carol", ...values }).returning().then(rows => rows[0]!);
  /** `count` finished runs, each with a context and a profile of `kilobytes` together, as text that doesn't pack away to nothing. */
  const longHistory = (count: number, kilobytes: number) => db.execute(sql`
    insert into heartbeat_runs (company_id, agent_id, native_session_id, status, runtime_mode, invocation_source, responsible_user_id, native_issue_id, issue_id, scope_kind, context_snapshot, runner_profile_json)
    select ${companyId}::uuid, ${agentId}::uuid, ${nativeSessionId}::uuid, 'succeeded', 'native', 'on_demand', 'carol', ${taskId}::uuid, ${taskId}::uuid, 'issue', body, body
    from generate_series(1, ${count}::int) n cross join lateral (select jsonb_build_object('issueId', ${taskId}::text, 'lines',
      (select jsonb_agg(md5(n::text || ':' || line::text) || md5(line::text)) from generate_series(1, ${kilobytes * 8}::int) line)) body) made`);
  const ask = async () => {
    const parse = JSON.parse;
    let characters = 0;
    const spy = vi.spyOn(JSON, "parse").mockImplementation((text, reviver) => { characters += String(text).length; return parse(text, reviver); });
    try { return { lineage: await nativeSessionLineage(db, { companyId, agentId, nativeSessionId }), characters }; }
    finally { spy.mockRestore(); }
  };
  return { companyId, agentId, nativeSessionId, taskId, run, longHistory, ask };
}

it("answers for a long conversation without reading what its runs saved", async () => {
  const { longHistory, ask } = await conversation();
  await longHistory(20, 100);
  const { lineage, characters } = await ask();
  expect(lineage.runs).toHaveLength(20);
  expect(lineage.persons).toEqual(["carol"]);
  expect(characters).toBeLessThan(10_000);
}, 60_000);

it("finds each run's task as before: its own columns first, then its context, and none where neither names one", async () => {
  const { taskId, run, ask } = await conversation();
  const other = randomUUID();
  const expected = new Map<string, string | null>();
  const has = async (found: string | null, values: Record<string, unknown>) => { expected.set((await run(values)).id, found); };
  await has(taskId, { nativeIssueId: taskId, contextSnapshot: { issueId: other } });
  await has(taskId, { scopeKind: "issue", issueId: taskId, contextSnapshot: { issueId: other } });
  await has(other, { contextSnapshot: { issueId: other } });
  // Unknown is the strict answer: such a conversation continues for nobody else.
  for (const contextSnapshot of [null, {}, { issueId: null }, { issueId: "" }, { issueId: "ABC-1" }, { issueId: 12 }, { issueId: true },
    { issueId: { id: other } }, { issueId: [other] }, [other], [{ issueId: other }], other, 12]) await has(null, { contextSnapshot });
  // A context that was saved as text is read like any other.
  await has(other, { contextSnapshot: JSON.stringify({ issueId: other }) });
  const { lineage } = await ask();
  expect(new Map(lineage.runs.map(found => [found.id, found.taskId]))).toEqual(expected);
}, 60_000);

it("names everyone the conversation's runs were for and acted as, and which runs were counted or marked", async () => {
  const { companyId, nativeSessionId, run, ask } = await conversation();
  const counted = await run({}), marked = await run({}), uncounted = await run({ responsibleUserId: "dave" }), steered = await run({}), nobody = await run({ responsibleUserId: null });
  for (const { id } of [counted, marked, steered, nobody]) await stampReadTrackedRun(db, { companyId, runId: id });
  await recordPersonScopedRead(db, { companyId, runId: marked.id, source: "search_tasks" });
  const [, steer] = await db.insert(runIdentityContexts).values([
    { companyId, runId: steered.id, revision: 1, responsibleUserId: "carol", cause: "dispatch", status: "accepted", correlationId: "dispatch" },
    { companyId, runId: steered.id, revision: 2, responsibleUserId: "erin", cause: "steering", status: "accepted", correlationId: "message:one", acceptedAt: new Date() },
  ]).returning();
  await db.update(heartbeatRuns).set({ activeIdentityContextId: steer!.id }).where(eq(heartbeatRuns.id, steered.id));
  // The same conversation id on another company's run, and on another agent's, is another conversation.
  const elsewhere = await conversation();
  await elsewhere.run({ nativeSessionId, responsibleUserId: "mallory" });
  const secondAgent = randomUUID();
  await db.insert(agents).values({ id: secondAgent, companyId, name: "Orion", adapterType: "paperclip_runner", adapterConfig: {}, status: "active" });
  await run({ agentId: secondAgent, responsibleUserId: "trent" });
  const { lineage } = await ask();
  expect(lineage.clean).toBe(false);
  expect(lineage.runIds).toEqual(new Set([counted, marked, uncounted, steered, nobody].map(({ id }) => id)));
  expect([...lineage.persons].sort()).toEqual(["carol", "dave", "erin"]);
  expect(new Map(lineage.runs.map(({ id, actors, persons, tracked, marked: isMarked, createdAt }) => [id, { actors, persons: [...persons].sort(), tracked, isMarked, createdAt }]))).toEqual(new Map([
    [counted.id, { actors: ["carol"], persons: ["carol"], tracked: true, isMarked: false, createdAt: counted.createdAt }],
    [marked.id, { actors: ["carol"], persons: ["carol"], tracked: true, isMarked: true, createdAt: marked.createdAt }],
    [uncounted.id, { actors: ["dave"], persons: ["dave"], tracked: false, isMarked: false, createdAt: uncounted.createdAt }],
    [steered.id, { actors: ["carol", "erin"], persons: ["carol", "erin"], tracked: true, isMarked: false, createdAt: steered.createdAt }],
    [nobody.id, { actors: [null], persons: [], tracked: true, isMarked: false, createdAt: nobody.createdAt }],
  ]));
}, 60_000);
