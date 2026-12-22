// Fork-only: a Retry that names a scheduled run after Stop has fenced it, before Stop settles it.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
// Ordering is by PostgreSQL advisory locks only.
import { expect } from "vitest";
import { describeFencedRetry, retryTest, scheduledRun } from "./task-retry-fenced-scheduled-run-fixture.js";

describeFencedRetry(() => {
  retryTest("is answered as stale, saves nothing, and a new click after Stop runs once", async ({ databaseUrl }) => {
    const { server, sql, gate, waiting, runs, read, click, runsOnce, scheduledId, dispose } = await scheduledRun(databaseUrl);
    try {
      // Hold Stop's settlement, with the scheduled row locked, after its fence committed.
      await sql.unsafe(`create trigger retry_expedite_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.status<>'scheduled_retry') execute function held_retry_gate('13680445')`);
      const settle = await gate(13680445);
      const stop = server.api<{ status: string }>("POST", `/heartbeat-runs/${scheduledId}/cancel`, {});
      await waiting(13680445);
      expect((await sql`select status, result_json ? 'startupCancellation' as fenced from heartbeat_runs where id=${scheduledId}`)[0])
        .toMatchObject({ status: "scheduled_retry", fenced: true });
      // The person saw the scheduled run itself. Admission reads the committed fence without waiting on the row.
      const answer = await click(scheduledId);
      await settle();
      expect((await stop).status).toBe("cancelled");
      await sql.unsafe(`drop trigger retry_expedite_gate on heartbeat_runs`);
      const stopped = (await runs()).find(row => row.id === scheduledId);
      // The Stop wins and the person is told: no accepted Retry on a run that never starts.
      const saved = answer.receipt.requestId ? await read(answer.receipt.requestId) : null;
      expect({ answer, stopped, saved }).toMatchObject({ answer: { status: 200, receipt: { accepted: false, stale: true, requestId: null } },
        stopped: { status: "cancelled", started_at: null }, saved: null });
      await runsOnce(scheduledId);
    } finally {
      await dispose();
    }
  }, 150_000);
});
