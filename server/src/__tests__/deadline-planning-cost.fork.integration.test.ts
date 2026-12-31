// Fork: time the real coordinator and queue, not the database or the sleeper.
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../services/scoped-deadline-work.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Entry = { id: string; companyId: string; dueAt: number };
type Scope = { id?: string; companyId?: string };

it("measures CPU ms per 1,000 announcements", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("deadline-cost-");
  const db = createDb(pg.connectionString);
  try {
    const rows = await db.execute<{ id: string; company: string }>(sql`
      select n::text id, (n % 20)::text company from generate_series(0,9999) n order by n`);
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    async function measure(count: number, rate: number) {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: e => errors.push(e) });
      const entries = rows.slice(0, count).map(({ id, company }) => ({ id, companyId: company, dueAt: Date.now() + 60_000 + Number(id) }));
      const byCompany = new Map(Array.from({ length: 20 }, (_, i) => [String(i), entries.filter(entry => entry.companyId === String(i))]));
      const hints = Array.from({ length: 1000 }, (_, i) => JSON.stringify(i % 50
        ? { id: String(i * 73 % count), change: i } : { companyId: String(i / 50 % 20), change: i }));
      let loads = 0;
      try {
        const worker = registerScopedDeadlineWork<Entry, Scope>(coordinator, {
          queue: DELIVERY_QUEUES.secretProposalExpiry,
          // Include both immediate reconstruction and the default throttled backlog.
          minimumPassIntervalMs: rate === 200 ? 0 : 1000,
          decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint),
          matches: (entry, scope) => !scope || (scope.id ? entry.id === scope.id : entry.companyId === scope.companyId),
          scopeEntryId: scope => scope.id,
          backstop: scope => scope?.companyId === "0" ? entries[0]!.dueAt : null,
          load: async scope => {
            loads++;
            return !scope ? entries : scope.id ? [entries[Number(scope.id)]!] : byCompany.get(scope.companyId!)!;
          },
          check: async () => { throw new Error("nothing due"); },
        }, () => true);
        await worker.ready;
        const start = process.cpuUsage();
        for (const hint of hints) {
          worker.invalidate(hint);
          await vi.advanceTimersByTimeAsync(1000 / rate);
        }
        const { user, system } = process.cpuUsage(start);
        expect(errors).toEqual([]);
        expect(loads).toBe(rate === 200 ? 1000 : 1 + 25 * 1000 / rate);
        return (user + system) / 1000;
      } finally { await coordinator.stop(); }
    }
    await measure(200, 50);
    for (const count of [200, 2000, 10000]) for (const rate of [50, 200, 500]) {
      const times = [await measure(count, rate), await measure(count, rate), await measure(count, rate)];
      console.log("planning", count, rate, "median ms", times.sort((a, b) => a - b)[1], times);
    }
  } finally {
    vi.useRealTimers();
    await db.$client.end({ timeout: 1 });
    await pg.cleanup();
  }
}, 120_000);
