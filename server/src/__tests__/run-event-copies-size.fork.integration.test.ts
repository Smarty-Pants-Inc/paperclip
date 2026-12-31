// Fork-only. Linux per-process high water at publication; no test driver, loopback store or database in this number.
import { readFile } from "node:fs/promises";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { startRunEventCopyFixture } from "./helpers/run-event-copies.fork.js";
import { atVerification } from "./helpers/run-event-copy-gate.fork.js";

const MIB = 1024 * 1024;
it("adds at most 350 MiB for 60 and 120 non-repeating 8 MiB rows, including read-back", async () => {
  const f = await startRunEventCopyFixture();
  try {
    const owner = await f.company();
    async function measure(rows: number, size: number) {
      const run = await f.finishedRun(owner, [], { nextEventSeq: rows + 1 });
      await f.db.execute(sql`insert into heartbeat_run_events(company_id, agent_id, run_id, seq, event_type, payload)
        select ${owner.companyId},${owner.agentId},${run},i,'item.delta',jsonb_build_object('text',
          (select string_agg(md5(${run}||'-'||i||'-'||part),'') from generate_series(1,${size / 32}::int) part))
        from generate_series(1,${rows}::int) i`);
      const gate = await atVerification(f);
      const cmd = f.start([owner.companyId, run], { DATABASE_URL: gate.url });
      let peak: number;
      try {
        await cmd.reached(gate.reached(false, 900_000));
        const status = await readFile(`/proc/${cmd.pid}/status`, "utf8");
        peak = Number(/^VmHWM:\s+(\d+)/m.exec(status)?.[1]) / 1024;
        expect(peak).toBeGreaterThan(0);
        // Release only the trigger. The final census may need a new connection
        // through the relay after a long copy outlives the control pool's idle timeout.
        await gate.release();
        expect((await cmd.done).code).toBe(0);
      } finally { await gate.close(); }
      expect(await f.note(run)).toMatchObject({ state: "verified", eventCount: rows });
      expect(f.objects.writes(run)).toBe(1);
      console.info("event copy", { rows, size, peakMiB: peak });
      return peak;
    }
    const baseline = await measure(1, 128);
    for (const rows of [60, 120]) {
      const delta = await measure(rows, 8 * MIB) - baseline;
      console.info("event copy", { rows, extraMiB: delta });
      expect.soft(delta).toBeLessThanOrEqual(350);
    }
  } finally { await f.close(); }
}, 2_400_000);
