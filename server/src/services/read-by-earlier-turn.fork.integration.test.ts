import { randomUUID } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { readByEarlierTurnCommentIds } from "./queued-comment-delivery.js";

// Fork: when a long task goes on, the server asks which of its messages an earlier turn has read. It asked that for each
// message by itself, going through every run of the task. Now it goes through the runs once. The answers must stay the same.
const support = await getEmbeddedPostgresTestSupport();
type Input = Parameters<typeof readByEarlierTurnCommentIds>[1];

/** The question as it was before: for each message, every run of the task. */
function perMessageSql({ companyId, issueId, agentId, commentIds, currentRunId, retainedGeneration: generation }: Input) {
  const current = currentRunId ? sql`and r.id <> ${currentRunId}` : sql``;
  const session = generation ? sql`and coalesce(r.native_session_id::text, r.runner_profile_json->'sessionCheckpoint'->>'sessionId') = ${generation.nativeSessionId}
    and (select g.payload->'prpEvent'->'payload'->>'providerSessionId' from heartbeat_run_events g where g.run_id = r.id and g.company_id = ${companyId}
      and g.event_type in ('session.started', 'session.resumed', 'session.reconciled') and g.seq <= h.seq order by g.seq desc limit 1) = ${generation.providerSessionId}` : sql``;
  const read = (binding: SQL) => sql`exists (select 1 from heartbeat_runs r cross join lateral (select 1 from heartbeat_run_events h
      where h.company_id = ${companyId} and h.run_id = r.id and h.event_type = 'task_history.read'
        and (h.payload->'comments'->>c.id::text)::timestamptz >= date_trunc('milliseconds', c.updated_at) ${session} limit 1) x
    where r.company_id = ${companyId} and ${binding} and r.agent_id = ${agentId} ${current}
      and r.finished_at >= date_trunc('milliseconds', c.updated_at) offset 0)`;
  return sql`select c.id from issue_comments c where c.company_id = ${companyId} and c.issue_id = ${issueId}
    and c.id = any(string_to_array(${commentIds.join(",")}, ',')::uuid[])
    and (${read(sql`r.native_issue_id = ${issueId}`)} or ${read(sql`r.context_snapshot->>'issueId' = ${issueId}`)})`;
}

describe.skipIf(!support.supported)("which messages an earlier turn has read (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const company = randomUUID(), agent = randomUUID(), otherAgent = randomUUID(), task = randomUUID(), otherTask = randomUUID();
  const sessions = [randomUUID(), randomUUID()], providers = ["provider-a", "provider-b"];
  const comments: string[] = [], runs: string[] = [];
  const START = Date.parse("2026-12-01T00:00:00.000Z");
  const at = (minute: number, micro = 0) => `${new Date(START + minute * 60_000).toISOString().slice(0, 23)}${String(micro).padStart(3, "0")}Z`;
  let seed = 7;
  const pick = (n: number) => { seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648; return Math.floor((seed / 2_147_483_648) * n); };
  const event = (run: string, seq: number, type: string, payload: unknown) => db.execute(sql`insert into heartbeat_run_events
    (company_id, run_id, agent_id, seq, event_type, payload) values (${company}, ${run}, ${agent}, ${seq}, ${type}, ${JSON.stringify(payload)}::jsonb)`);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("read-by-earlier-turn-");
    db = createDb(database.connectionString);
    await db.execute(sql`insert into companies (id, name, issue_prefix) values (${company}, 'Made-up', 'RBE')`);
    for (const id of [agent, otherAgent]) await db.execute(sql`insert into agents (id, company_id, name) values (${id}, ${company}, 'Worker')`);
    for (const id of [task, otherTask]) await db.execute(sql`insert into issues (id, company_id, title, status) values (${id}, ${company}, 'Long task', 'todo')`);
    // 80 messages, some edited later, with times finer than the saved revisions; the last five stand on another task.
    for (let n = 0; n < 80; n += 1) {
      const id = randomUUID(); comments.push(id);
      await db.execute(sql`insert into issue_comments (id, company_id, issue_id, body, created_at, updated_at) values (${id}, ${company}, ${n < 75 ? task : otherTask},
        'message', ${at(n)}::timestamptz, ${at(n % 4 ? n : n + pick(90), pick(1_000))}::timestamptz)`);
    }
    const saved = await db.execute(sql`select id, updated_at::text as updated from issue_comments`) as unknown as Array<{ id: string; updated: string }>;
    const revision = new Map(saved.map(row => [row.id, new Date(row.updated).toISOString()]));
    // 60 runs, bound to the task by column, by context, by both, or not at all; some still going, some of another agent.
    for (let n = 0; n < 60; n += 1) {
      const id = randomUUID(), bound = n % 5, ended = n % 9 ? at(n * 2 + pick(40)) : null; runs.push(id);
      await db.execute(sql`insert into heartbeat_runs (id, company_id, agent_id, status, started_at, finished_at, native_issue_id, native_session_id, context_snapshot, runner_profile_json)
        values (${id}, ${company}, ${n % 11 ? agent : otherAgent}, ${ended ? "succeeded" : "running"}, ${at(n * 2)}::timestamptz, ${ended}::timestamptz, ${bound === 0 || bound === 2 ? task : null},
        ${n % 3 ? sessions[n % 2]! : null}, ${JSON.stringify(bound === 1 || bound === 2 ? { issueId: task } : bound === 3 ? { issueId: otherTask } : {})}::jsonb,
        ${JSON.stringify(n % 3 ? {} : { sessionCheckpoint: { sessionId: sessions[n % 2] } })}::jsonb)`);
      if (n % 7) await event(id, 1, "session.started", { prpEvent: { payload: { providerSessionId: providers[pick(2)] } } });
      // Reads name the revision of then: the current one, an older one, or none.
      for (const seq of [2, 5]) await event(id, seq, "task_history.read", { comments: Object.fromEntries(Array.from({ length: 6 }, () => comments[pick(80)]!)
        .map((comment, place) => [comment, place === 5 ? null : pick(3) ? revision.get(comment) : at(pick(80))])) });
      if (n % 4 === 0) await event(id, 4, "session.resumed", { prpEvent: { payload: n % 8 ? { providerSessionId: providers[pick(2)] } : {} } });
      if (n % 6 === 0) await event(id, 7, "task_history.read", n % 12 ? {} : { comments: [] });
    }
    await db.execute(sql`analyze`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });

  it("gives the same messages as asking for each one", async () => {
    const sizes = new Set<number>();
    const generations = [undefined, ...sessions.flatMap(nativeSessionId => providers.map(providerSessionId => ({ nativeSessionId, providerSessionId })))];
    for (const issueId of [task, otherTask]) for (const agentId of [agent, otherAgent]) for (const retainedGeneration of generations)
      for (const currentRunId of [null, runs[17]!, runs[52]!]) for (const commentIds of [comments, comments.slice(10, 11), comments.slice(40, 47)]) {
        const input: Input = { companyId: company, issueId, agentId, commentIds, currentRunId, retainedGeneration };
        const before = (await db.execute(perMessageSql(input)) as unknown as Array<{ id: string }>).map(row => row.id).sort();
        expect([...await readByEarlierTurnCommentIds(db, input)].sort()).toEqual(before);
        sizes.add(before.length);
      }
    // Worth something only if the answers differ and aren't all empty.
    expect(Math.max(...sizes)).toBeGreaterThan(20);
    expect(sizes.size).toBeGreaterThan(5);
  });
});
