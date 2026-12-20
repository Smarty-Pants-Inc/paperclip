import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { nativeStatusReassessmentWork } from "../services/native-runtime/native-status-reassessment-work.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The reassessment sweep's candidate read runs for every scope the delivery queue wakes. With prepared statements on,
// the client prepares only texts up to 8,192 characters (packages/db/src/prepared-queries.ts), so a longer text is
// parsed and planned on every call. Its pending-effect filter also inlined one parameter per pending decision, so each
// count of pending decisions was a new text. This reads, on the one connection of a prepared client, which candidate
// texts the server holds prepared after each shape of the read: none pending, a few, many, and over the inline limit.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the reassessment candidate read with prepared statements on", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let prepared: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-reassessment-prepared-");
    db = createDb(temporary.connectionString);
    prepared = createDb(temporary.connectionString, { prepare: true, maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.insert(companies).values({ id: companyId, name: "Reassessment", issuePrefix: "RSA" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
  }, 60_000);
  afterAll(async () => {
    await prepared?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** Pending effects for `count` distinct decisions. Only the rows' shape matters here, so their parent rows are not made. */
  const pending = (count: number) => db.transaction(async tx => {
    await tx.execute(sql`set local session_replication_role = replica`);
    await tx.execute(sql`delete from status_decision_effects where company_id = ${companyId}`);
    if (count) await tx.execute(sql`insert into status_decision_effects
      (company_id, issue_id, decision_id, ordinal, effect_kind, target_type, idempotency_key, payload, delivery_state)
      select ${companyId}::uuid, ${issueId}::uuid, gen_random_uuid(), 0, 'comment', 'issue', 'reassessment-prepared-' || g, '{}'::jsonb, 'pending'
      from generate_series(1, ${count}::int) g`);
  });
  const candidateTexts = async () => (await prepared.execute<{ statement: string; generic: string; custom: string }>(sql`
    select statement, generic_plans::text as generic, custom_plans::text as custom from pg_prepared_statements
    where statement like '%"native_run_finalizations"%' and statement like '%conversation_turn_finished%'`))
    .map(row => ({ chars: row.statement.length, generic: Number(row.generic), custom: Number(row.custom), text: row.statement }));

  it("holds one prepared text per shape: no pending effects, any count up to the inline limit, and over it", async () => {
    const work = nativeStatusReassessmentWork(prepared);
    const scope = { companyId };
    const shapes: Record<string, number> = {};
    const executions: Record<string, number> = {};
    for (const [name, count] of [["none", 0], ["one", 1], ["three hundred", 300], ["over the limit", 501]] as const) {
      await pending(count);
      for (let call = 0; call < 3; call += 1) expect(await work.load(scope)).toEqual([]);
      const held = await candidateTexts();
      shapes[name] = held.length;
      executions[name] = held.reduce((sum, text) => sum + text.generic + text.custom, 0);
    }
    // One run's own check reads with the fallback filter.
    expect(await work.check({ id: randomUUID(), companyId, issueId, agentId, dueAt: 0 })).toBeNull();
    const texts = await candidateTexts();
    // The client does prepare: the pending-effect pre-read before each candidate read is held prepared.
    const [held] = await prepared.execute<{ statements: number }>(sql`select count(*)::int as statements from pg_prepared_statements
      where statement like '%status_decision_effects%' and statement not like '%native_run_finalizations%'`);
    console.log(`[reassessment-prepared] ${JSON.stringify({ shapes, otherPrepared: held!.statements,
      texts: texts.map(({ chars, generic, custom }) => ({ chars, generic, custom })) })}`);
    expect(held!.statements).toBeGreaterThan(0);
    // Every shape was prepared, and one and three hundred pending decisions share one text: the three-hundred
    // reads ran on the text the one-decision reads prepared (its executions went from 3 to 6), whatever plan they used.
    expect(shapes).toEqual({ none: 1, one: 2, "three hundred": 2, "over the limit": 3 });
    expect(executions).toEqual({ none: 3, one: 6, "three hundred": 9, "over the limit": 12 });
    expect(texts).toHaveLength(4);
    expect(texts.every(text => text.chars <= 8_192)).toBe(true);
  });
});
