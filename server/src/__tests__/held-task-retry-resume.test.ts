// Fork-only: keep real-server cases in small, independently shardable suites.
import { expect } from "vitest";
import { describeHeldRetry, heldTest, registerDrainOrders, until, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  heldTest("backoff: release between join and promotion does not wake twice", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, backoff, hold, release, retry, runs, gate, waiting, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      // Delay the expedite write until release commits, then let the exact
      // successor finish before the releaser attempts the plain wake.
      await sql.unsafe(`create trigger retry_expedite_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.status='scheduled_retry'
          and new.context_snapshot->>'retryNowRequestedAt' is not null) execute function held_retry_gate('13680445');
        create trigger retry_release_gate before insert on activity_log
          for each row when (new.action='issue.tree_hold_released') execute function held_retry_gate('13680446')`);
      const promote = await gate(13680445);
      const resume = await gate(13680446);
      const [id] = await Promise.all([
        retry().then(async requestId => {
          await succeeded(requestId);
          await until("original automatic wake settled", async () => (await sql`select 1 from agent_wakeup_requests w
            join heartbeat_runs r on w.id=r.wakeup_request_id where r.id=${scheduledId} and w.status='completed'`).length > 0);
          const [claim] = await sql`select w.finished_at = r.finished_at and w.finished_at >= h.released_at as settled
            from agent_wakeup_requests w join heartbeat_runs r on r.id=w.run_id join issue_tree_holds h on h.id=${pause.id}
            where w.id=${requestId} and r.id=${scheduledId}`;
          await resume();
          expect(claim?.settled).toBe(true);
          return requestId;
        }),
        waiting(13680445).then(() => release(pause, true)),
        waiting(13680446).then(promote),
      ]);
      const rows = await runs();
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
    });
  }, 150_000);

  registerDrainOrders("Resume first", "Retry first");
});
