// test-budget:allow-standalone-db: The global queue and per-session plan counters must start empty.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { beforeEach, expect, it, onTestFinished } from "vitest";
import { chatActions, chatEndpointLeases, createDb, type Db } from "@paperclipai/db";
import { githubChatReviewService } from "../services/chat-github-reviews.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { seedGitHubReviewWait } from "./helpers/github-review-wait.js";
import { flattenPlan } from "./helpers/query-plan.js";

const kind = "github_review_publication";
const github: typeof fetch = async () => Response.json({ message: "Not Found" }, { status: 404 });
let db: Db;

// Vitest's server setup owns the isolated, read-only-directory-safe test home.
// Release this test's resources in reverse order, even after a failed assertion.
beforeEach(async () => {
  const fixture = await startEmbeddedPostgresTestDatabase("review-pending-");
  onTestFinished(() => fixture.cleanup());
  db = createDb(fixture.connectionString, {
    prepare: true, maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0,
  });
  const client = db.$client;
  onTestFinished(() => client.end());
}, 90_000);

function action({ companyId, endpointId, conversationId }: Awaited<ReturnType<typeof seedGitHubReviewWait>>,
  providerActionId: string, status: string, retryAt?: Date) {
  return { companyId, endpointId, conversationId, providerActionId, kind, status,
    result: retryAt && { retryable: true, retryAt: retryAt.toISOString() } };
}

it("drains only due reviews in creation order across companies and wakes at the next lease or retry", async () => {
  const service = githubChatReviewService(db, github);
  const a = await seedGitHubReviewWait(db);
  const b = await seedGitHubReviewWait(db);
  const past = new Date(Date.now() - 60_000);
  const release = new Date(Date.now() + 3_600_000);
  const later = new Date(Date.now() + 7_200_000);
  // Each seed also has an already published review.
  await db.insert(chatActions).values([
    { ...action(a, "terminal", "failed"), result: { retryable: false, retryAt: past.toISOString() } },
    { ...action(b, "other", "received"), kind: "github_review_check" },
  ]);
  expect(await service.nextPendingAt()).toBeNull();
  await db.insert(chatEndpointLeases).values({ companyId: a.companyId, endpointId: a.endpointId,
    leaseKey: "github-publication:42:7", token: randomUUID(), expiresAt: release });
  await db.insert(chatActions).values([action(a, "held", "received"), action(b, "future", "failed", later)]);
  expect(await service.nextPendingAt()).toBe(release.getTime());
  expect(await service.processPending()).toBe(0);

  // Observe actual settlement order. These synthetic publications have no live
  // session, so the service cancels them locally without writing to GitHub.
  await db.execute(sql`create temporary table settled (seq serial, publication text)`);
  await db.execute(sql`create function pg_temp.record_settlement() returns trigger language plpgsql as $$
    begin insert into settled(publication) values (new.provider_action_id); return new; end $$`);
  await db.execute(sql`create trigger record_settlement after update on chat_actions
    for each row when (new.status = 'cancelled') execute function pg_temp.record_settlement()`);
  const otherEndpoint = await seedGitHubReviewWait(db, a);
  const due = Array.from({ length: 13 }, (_, i) => ({
    ...(i % 2 ? action(otherEndpoint, `due-${i}`, "received") : action(b, `due-${i}`, "failed", past)),
    createdAt: new Date(past.getTime() + i),
  }));
  await db.insert(chatActions).values([...due].reverse());
  expect(await service.nextPendingAt()).toBe(past.getTime());
  const settled = async () => (await db.$client`select publication from settled order by seq`).map(r => r.publication);
  const order = due.map(row => row.providerActionId);
  expect(await service.processPending(2)).toBe(2);
  expect(await settled()).toEqual(order.slice(0, 2));
  expect(await service.processPending()).toBe(10);
  expect(await settled()).toEqual(order.slice(0, 12));
  expect(await service.processPending()).toBe(1);
  expect(await settled()).toEqual(order);
  expect(await service.nextPendingAt()).toBe(release.getTime());
  await db.delete(chatEndpointLeases).where(eq(chatEndpointLeases.endpointId, a.endpointId));
  const [before] = await db.$client`select now() as at`;
  const now = await service.nextPendingAt();
  const [after] = await db.$client`select now() as at`;
  expect(now).toBeGreaterThanOrEqual(new Date(before!.at).getTime());
  expect(now).toBeLessThanOrEqual(new Date(after!.at).getTime());
  expect(await service.processPending()).toBe(1);
  expect(await settled()).toEqual([...order, "held"]);
  expect(await service.nextPendingAt()).toBe(later.getTime());
  expect(await service.processPending()).toBe(0);
});

// EXPLAIN the driver's own named statement, not a second PREPARE of a reconstructed query.
async function inspect(label: string, read: () => Promise<number | null>, expected: number) {
  const client = db.$client;
  const sent = new Map<string, unknown[]>();
  const previous = client.options.debug;
  client.options.debug = (_connection: number, text: string, params: unknown[]) => {
    if (text.includes('from "chat_actions"')) sent.set(text, [...params]);
  };
  try {
    for (let i = 0; i < 8; i++) expect(await read()).toBe(expected);
  } finally {
    client.options.debug = previous;
  }
  expect(sent.size).toBe(1);
  const [text, params] = [...sent][0]!;
  const [statement] = await client`
    select quote_ident(name) as ident, generic_plans::int as generic, custom_plans::int as custom,
      (select string_agg(quote_literal(value), ', ' order by ord)
       from jsonb_array_elements_text(${JSON.stringify(params)}::jsonb) with ordinality as p(value, ord)) as args
    from pg_prepared_statements where statement = ${text}`;
  expect(statement, label).toBeDefined();
  const execute = `execute ${statement!.ident}(${statement!.args})`;
  if (label === "processPending") expect.soft(text).toMatch(/limit 10$/);
  console.log(label, text, params, { generic: statement!.generic, custom: statement!.custom });
  expect.soft(statement!.generic, `${label}: automatic generic executions after five calls`).toBeGreaterThanOrEqual(3);

  // The automatic choice is measured first. Forced modes only provide the two comparison costs.
  for (const mode of ["auto", "force_custom_plan", "force_generic_plan"]) {
    await client.begin(async tx => {
      if (mode !== "auto") await tx.unsafe(`set local plan_cache_mode = ${mode}`);
      const times: number[] = [];
      let pages = 0;
      const indexes = new Set<string>();
      for (let i = 0; i < 7; i++) {
        const [row] = await tx.unsafe(`explain (analyze, buffers, timing off, format json) ${execute}`);
        const [plan] = row!["QUERY PLAN"];
        times.push(plan["Planning Time"] + plan["Execution Time"]);
        pages = Math.max(pages, plan.Plan["Shared Hit Blocks"] + plan.Plan["Shared Read Blocks"]);
        // A bitmap heap scan names its index on the child, not on the heap node.
        const nodes = flattenPlan(plan.Plan);
        const index = nodes.find(node => node.index?.startsWith("chat_actions_"));
        indexes.add(index?.index ?? nodes.find(node => node.relation === "chat_actions")?.type ?? "missing");
      }
      const medianMs = times.sort((a, b) => a - b)[3]!;
      console.log(JSON.stringify({ label, mode, indexes: [...indexes], pages, medianMs }));
      expect.soft([...indexes], `${label} ${mode}`).toEqual(["chat_actions_pending_work_idx"]);
      expect.soft(pages, `${label} ${mode}`).toBeLessThanOrEqual(20);
    });
  }
}

it.each([256, 12_000])("reuses both indexed plans automatically with %i finished actions", async finished => {
  const a = await seedGitHubReviewWait(db);
  const b = await seedGitHubReviewWait(db);
  const later = new Date(Date.now() + 3_600_000);
  await db.insert(chatActions).values([action(b, "future", "failed", later),
    { ...action(a, "other", "received"), kind: "github_review_check" }]);
  await db.execute(sql`insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload)
    select ${a.companyId}::uuid, ${a.endpointId}::uuid,
      case when n % 3 = 0 then 'github_review_publication' else 'inbound_wakeup' end,
      'done-' || n, 'processed', jsonb_build_object('body', repeat('x', 180))
    from generate_series(1, ${finished - 2}::int) n`);
  await db.execute(sql`analyze chat_actions`);
  const [settings] = await db.$client`select current_setting('server_version') as version,
    current_setting('plan_cache_mode') as mode`;
  console.log({ finished, ...settings });
  expect(settings!.mode).toBe("auto");
  const reviews = githubChatReviewService(db, github);
  await inspect("nextPendingAt", reviews.nextPendingAt, later.getTime());
  await inspect("processPending", reviews.processPending, 0);
});

it("keeps both plans when a thousand other texts came first", async () => {
  const a = await seedGitHubReviewWait(db);
  const later = new Date(Date.now() + 3_600_000);
  await db.insert(chatActions).values([action(a, "future", "failed", later)]);
  // A server prepares the first thousand texts it meets; a text that comes later is planned at every call.
  for (let n = 0; n < 1_000; n++) await db.execute(sql`select ${sql.raw(String(n))} as n where ${1}::int = 1`);
  await db.execute(sql`select 'late' as kind where ${1}::int = 1`);
  const service = githubChatReviewService(db, github);
  for (let n = 0; n < 10; n++) {
    expect(await service.nextPendingAt()).toBe(later.getTime());
    expect(await service.processPending()).toBe(0);
  }
  const kept = await db.$client`select generic_plans::int as kept from pg_prepared_statements
    where statement like '%prepare-pin:github.publications-%' and statement not like '%pg_prepared_statements%'`;
  expect(kept.map(row => row.kept)).toEqual([5, 5]);
  const late = await db.$client`select 1 from pg_prepared_statements where statement like '%''late'' as kind%' and statement not like '%pg_prepared_statements%'`;
  expect(late).toHaveLength(0);
}, 60_000);
