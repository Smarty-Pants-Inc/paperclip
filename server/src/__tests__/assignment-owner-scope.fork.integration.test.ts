import { randomUUID } from "node:crypto";
import { expect, it, vi } from "vitest";
import { sql as statement } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { publishDatabaseWorkSettled } from "@paperclipai/db/work-signals";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres-fixture.js";

const variable = "PAPERCLIP_ASSIGNED_RECOVERY_AGENTS";

it("rejects a malformed assignment list before listening", async () => {
  const { startServer } = await import("../index.js");
  vi.stubEnv(variable, randomUUID() + ",not-an-agent");
  try {
    await expect(startServer()).rejects.toThrow(variable);
  } finally { vi.unstubAllEnvs(); }
}, 90_000);

// test-budget:allow-standalone-db: compare independent writer connections and full-pass checkpoints across restarts.
it("leaves another company alone, bounds the stopped inbox and repairs an unannounced task", async () => {
  const pg = await startRecoveryPostgres("assignment-scope-", {
    dedicatedDatabaseUrl: process.env.PAPERCLIP_TEST_ASSIGNMENT_SCOPE_DATABASE_URL,
  });
  const a = randomUUID(), b = randomUUID(), selected = randomUUID(), other = randomUUID();
  const clients: Db[] = [];
  function connect(list: string) {
    vi.stubEnv(variable, list);
    const db = createDb(pg.connectionString, { maxConnections: 4 });
    clients.push(db);
    return db;
  }
  const old = connect(" , , ");
  const sql = old.$client;
  const errors: unknown[] = [];
  let work: ReturnType<typeof createDeliveryWorkCoordinator> | undefined;
  async function boot(db: Db) {
    await work?.stop();
    work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: e => errors.push(e) });
    const queues = heartbeatService(db).registerIssueStateRecoveryWork(work, () => true);
    await queues.ready;
    return queues;
  }
  const marks = async (company: string) => (await sql`
    select queue, started_at::text from issue_recovery_full_passes where company_id = ${company}
      and queue in ('assigned-work-invariant','stale-issue-locks') order by queue`).map(r => [r.queue, r.started_at]);
  const held = async (id: string) => (await sql`select state from assignment_recovery
    where company_id = ${a} and issue_id = ${id}`)[0]?.state;
  try {
    await old.insert(companies).values([{ id: a, name: "Reports", issuePrefix: "RPT" }, { id: b, name: "Other", issuePrefix: "OTH" }]);
    await old.insert(agents).values([{ companyId: a, id: selected }, { companyId: b, id: other }].map(row => ({
      ...row, name: "Reviewer", adapterType: "process", status: "paused",
    })));
    await old.insert(issues).values({ companyId: a, title: "First", assigneeAgentId: selected, status: "todo" });
    await boot(old);
    await work?.stop();
    const before = await marks(b);
    expect(before).toHaveLength(2);
    expect(await marks(a)).toHaveLength(2);
    expect(await sql`select * from assignment_owner`).toHaveLength(0);
    expect(await sql`select * from assignment_changes`).toHaveLength(0);

    const db = connect(` , ${selected}, ${selected.toUpperCase()},,`);
    await db.insert(issues).values(Array.from({ length: 40 }, () => ({
      companyId: b, assigneeAgentId: other, status: "backlog", title: "Unrelated",
    })));
    expect(await sql`select * from assignment_changes where company_id = ${b}`).toHaveLength(0);
    // Overflow is a durable company refresh, not a dropped hint. No worker yet.
    const last = randomUUID();
    await db.transaction(async tx => {
      await tx.insert(issues).values(Array.from({ length: 64 }, () => ({
        companyId: a, assigneeAgentId: selected, status: "backlog", title: "Earlier",
      })));
      await tx.insert(issues).values({ id: last, companyId: a, assigneeAgentId: selected, title: "Last", status: "in_progress" });
    });
    const inbox = await sql`select hints from assignment_changes where company_id = ${a}`;
    expect(inbox.map(r => r.hints)).toEqual([[{}]]);
    await boot(db);
    await expect.poll(() => held(last), { timeout: 15_000 }).toBe("held");
    expect(await marks(b)).toEqual(before);
    expect(await marks(a)).toHaveLength(0);
    expect(await sql`select * from assignment_recovery where company_id = ${b}`).toHaveLength(0);
    // The normal recovery queues may have committed their own hold on
    // the earlier tasks. Drain those legitimate notifications first.
    await expect.poll(async () => (await sql`select slot from assignment_changes`).length, { timeout: 15_000 }).toBe(0);
    const [grant] = await sql`select generation from assignment_owner where name = 'tasks'`;
    // Simulate a slow, unsuccessful lock clear in PostgreSQL, not a stub
    // of the recovery service. A whole page at this speed exceeds a lease.
    // Every checked item must still be acknowledged and leave the page.
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: a, agentId: selected, status: "succeeded",
      finishedAt: new Date(Date.now() - 600_000), invocationSource: "on_demand" });
    await sql`create function hold_trial_claim() returns trigger language plpgsql as $$
      begin perform pg_sleep(0.6); return null; end $$`;
    await sql`create trigger delay_clear before update of checkout_run_id on issues for each row
      when (old.checkout_run_id is not null and new.checkout_run_id is null) execute function hold_trial_claim()`;
    const claims = Array.from({ length: 40 }, () => randomUUID());
    await db.insert(issues).values(claims.map(id => ({ id, companyId: a, title: "Slow claim",
      assigneeAgentId: selected, status: "done", checkoutRunId: runId })));
    await expect.poll(async () => Number((await sql`select count(*) from assignment_recovery
      where company_id = ${a} and issue_id = any(${claims}::uuid[]) and state = 'held'`)[0]!.count),
      { timeout: 65_000 }).toBe(40);
    expect((await sql`select generation from assignment_owner where name = 'tasks'`)[0]?.generation).toBe(grant!.generation);
    await sql`drop trigger delay_clear on issues`;
    await sql`drop function hold_trial_claim()`;
    await expect.poll(async () => (await sql`select slot from assignment_changes`).length, { timeout: 15_000 }).toBe(0);
    const missed = randomUUID();
    await old.insert(issues).values({ id: missed, companyId: a, assigneeAgentId: selected, title: "No signal", status: "in_progress" });
    expect(await held(missed)).toBeUndefined();
    expect(await sql`select * from assignment_changes`).toHaveLength(0);
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(Date.now() + 301_000);
    publishDatabaseWorkSettled(db, DELIVERY_QUEUES.assignmentOwner);
    await expect.poll(() => held(missed), { timeout: 15_000 }).toBe("held");
    expect((await sql`select generation from assignment_owner where name = 'tasks'`)[0]?.generation).toBe(grant!.generation);
    vi.useRealTimers();

    vi.stubEnv(variable, "");
    await boot(old);
    // ready covers the first page. Handback must also clear the rest,
    // then (and only then) advance the saved pass.
    await expect.poll(async () => (await marks(a)).length, { timeout: 20_000 }).toBe(2);
    expect(await sql`select id from issues where company_id = ${a} and checkout_run_id is not null`).toHaveLength(0);
    expect(await marks(b)).toEqual(before);
    expect(errors).toEqual([]);
    await work?.stop();

    // Exercise a real failing PostgreSQL predicate. A single malformed
    // lifecycle value makes jsonb_array_length fail on the entire batch.
    // The other task must still be classified and saved in that pass.
    const broken = randomUUID(), bad = randomUUID(), good = randomUUID();
    await old.insert(agents).values({ companyId: a, id: broken, name: "Other reviewer", status: "idle", adapterType: "process" });
    const mixed = connect([selected, broken].join(","));
    await boot(mixed);
    await mixed.transaction(async tx => {
      await tx.execute(statement`update agents set lifecycle_holds = '{}'::jsonb where id = ${broken}`);
      await tx.insert(issues).values([{ id: bad, assigneeAgentId: broken }, { id: good, assigneeAgentId: selected }]
        .map(r => ({ ...r, companyId: a, title: "Check separately", status: "in_progress" })));
    });
    await expect.poll(() => held(good), { timeout: 15_000 }).toBe("held");
    await expect.poll(() => held(bad), { timeout: 15_000 }).toBe("due");
    expect(errors.some(e => e instanceof Error && e.message === "Assignment recovery deferred 1 failed checks")).toBe(true);
    await mixed.$client`update agents set lifecycle_holds = '[]'::jsonb, status = 'paused' where id = ${broken}`;
    await expect.poll(() => held(bad), { timeout: 15_000 }).toBe("held");
  } finally {
    vi.useRealTimers();
    vi.unstubAllEnvs();
    await work?.stop();
    for (const db of clients) await db.$client.end();
    await pg.cleanup();
  }
}, 130_000);
