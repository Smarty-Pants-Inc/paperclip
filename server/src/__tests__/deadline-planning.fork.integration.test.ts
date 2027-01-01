// Fork: replay the same clock and writes against the pre-change queue and
// this one. Keep the old ordered traces as digests, not a second scheduler.
import { createHash } from "node:crypto";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../services/scoped-deadline-work.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Entry = { id: string; companyId: string; dueAt: number };
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  pg = await startEmbeddedPostgresTestDatabase("deadline-planning-");
  db = createDb(pg.connectionString);
  await db.execute(sql`create table waiting as select n::text id, (n % 4)::text company, 100000 + n * 500 due from generate_series(0,39) n`);
}, 90_000);
afterAll(async () => { await db?.$client.end({ timeout: 1 }); await pg?.cleanup(); });

// Drive the registered task directly so even deadlines hidden by the
// coordinator's earlier retry timer are compared, without wall-clock races.
function driver() {
  let now = 100000, allowed = true;
  const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
  const canRun = () => allowed;
  const coordinator = createDeliveryWorkCoordinator({ owner: db, enabled: false, canRun, onError: e => { throw e; } });
  const register = vi.spyOn(coordinator, "register");
  return {
    coordinator, canRun, task: () => register.mock.calls[0]![1],
    setTime(at: number) { now = at; }, allow(value: boolean) { allowed = value; },
    async stop() { clock.mockRestore(); await coordinator.stop(); },
  };
}

it.each([
  [17411, "eb01bc55605ed0dbbe700899f33cc834fc52b9c8a54ddf786d4521929bdbfcf7"],
  [90281, "53e2bfb6b8feabfffa09cae0422ac428a3936d2b6e68251f46c4769666268041"],
] as const)("matches the scan queue for 2,400 rounds (seed %i)", async (seed, expected) => {
  const rows = await db.execute<{ id: string; company: string; due: number }>(sql`select * from waiting order by due`);
  const saved = new Map(rows.map(row => [row.id, { id: row.id, companyId: row.company, dueAt: row.due }] as const));
  let state: number = seed;
  const pick = (n: number) => (state = (Math.imul(state, 1664525) + 1013904223) >>> 0) % n;
  const trace = createHash("sha256");
  const record = (...values: unknown[]) => trace.update(JSON.stringify([Date.now(), ...values]) + "\n");
  const d = driver();
  let backstop = 120000, checks = 0, errors = 0;
  const matches = (e: Entry, s?: string) => !s || s === "passive" || s === e.id || s === `c${e.companyId}`;
  try {
    const worker = registerScopedDeadlineWork<Entry, string>(d.coordinator, {
      queue: DELIVERY_QUEUES.secretProposalExpiry, batchSize: 5, reconstructionIntervalMs: 4000,
      decodeScope: h => h === "*" ? undefined : h,
      scopeEntryId: s => /^\d+$/.test(s) ? s : undefined,
      matches, backstop: s => s === "passive" ? backstop : null,
      beforePass: async () => { if (!pick(79)) throw new Error("pass"); },
      load: async scope => {
        record("load", scope);
        if (!pick(23)) throw new Error("load");
        const entries = [...saved.values()].filter(e => matches(e, scope));
        if (!pick(19)) return { rows: entries.slice(0, 2), complete: false };
        return entries;
      },
      check: async entry => {
        checks++;
        record("check", entry.id, entry.dueAt);
        if (!pick(11)) throw new Error("check");
        if (!pick(5)) { saved.delete(entry.id); return null; }
        const next = { ...entry, dueAt: Date.now() + pick(30) * 1000 };
        saved.set(entry.id, next);
        return next;
      },
    }, d.canRun);
    const task = d.task();
    const signal = new AbortController().signal;
    let next: number | null = null;
    for (let i = 0; i < 2400; i++) {
      const jump = pick(41);
      d.setTime(jump === 0 ? Date.now() - 25000 : jump === 1 ? Date.now() + 90000
        : jump < 8 && next !== null ? Math.max(Date.now(), next) : Date.now() + pick(3000));
      if (!pick(17)) d.allow(!d.canRun());
      if (!pick(13)) backstop = Date.now() + pick(40000);
      const count = pick(5);
      for (let j = 0; j < count; j++) {
        const id = String(pick(40)), companyId = String(Number(id) % 4);
        if (!pick(7)) saved.delete(id);
        else saved.set(id, { id, companyId, dueAt: Date.now() + (pick(12) - 2) * 1000 });
        const hint = ["*", "passive", `c${companyId}`][pick(12)] ?? id;
        if (!pick(7)) worker.refresh(hint);
        else if (pick(3)) task.onSettled!(new Set([hint]));
        else worker.invalidate(hint);
      }
      let failed = false;
      if (count || (next !== null && next <= Date.now())) {
        try { await task.run(signal); } catch (e) { failed = true; errors++; record("error", (e as Error).message); }
      }
      next = failed ? task.nextRunAtOnError!() : task.nextRunAt!();
      record(i, next, await task.hasPending(), worker.reconciliationSnapshot().reconciled);
    }
    console.log({ seed, checks, errors });
    expect(checks).toBeGreaterThan(500);
    expect(errors).toBeGreaterThan(50);
    expect(trace.digest("hex")).toBe(expected);
  } finally { await d.stop(); }
});

it("keeps the new minimum through replacement, disappearance, retry, drain and clock changes", async () => {
  const d = driver();
  const checked: number[] = [];
  try {
    const worker = registerScopedDeadlineWork<Entry, string>(d.coordinator, {
      queue: DELIVERY_QUEUES.secretProposalExpiry, minimumPassIntervalMs: 0,
      decodeScope: h => h, matches: () => true, backstop: s => s === "passive" ? 300000 : null,
      load: async () => {
        const result = await db.execute<{ id: string; due: number }>(sql`select id, due from waiting where id = '1'`);
        return result.map(row => ({ id: row.id, companyId: "1", dueAt: row.due }));
      },
      check: async () => { checked.push(Date.now()); if (checked.length === 1) throw new Error("retry"); return null; },
    }, d.canRun);
    const task = d.task();
    const run = () => task.run(new AbortController().signal);
    await run(); expect(task.nextRunAt!()).toBe(100500);
    await db.execute(sql`update waiting set due = 106000 where id = '1'`);
    worker.invalidate(); await run(); expect(task.nextRunAt!()).toBe(106000);
    await db.execute(sql`delete from waiting where id = '1'`);
    worker.invalidate(); await run(); expect(task.nextRunAt!()).toBeNull();
    await db.execute(sql`insert into waiting values ('1','1',102000)`);
    worker.invalidate(); d.allow(false); await run();
    expect(await task.hasPending()).toBe(false);
    expect(worker.reconciliationSnapshot().reconciled).toBe(false);
    expect(task.nextRunAt!()).toBe(130000);
    d.allow(true); expect(await task.hasPending()).toBe(true);
    await run(); expect(task.nextRunAt!()).toBe(102000);
    d.setTime(102000); await expect(run()).rejects.toThrow();
    expect(task.nextRunAtOnError!()).toBe(132000);
    d.setTime(99000); await run(); expect(task.nextRunAt!()).toBe(132000);
    d.setTime(180000); await run(); expect(checked).toEqual([102000, 180000]);
    worker.invalidate("passive");
    expect(await task.hasPending()).toBe(false);
    expect(worker.reconciliationSnapshot().reconciled).toBe(true);
    expect(task.nextRunAt!()).toBe(300000);
    await worker.stop(); expect(worker.reconciliationSnapshot().reconciled).toBe(false);
  } finally { await d.stop(); }
});
