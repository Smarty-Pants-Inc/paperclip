// Fork-only: keep real-server cases in small, independently shardable suites.
import { randomUUID } from "node:crypto";
import { symlink } from "node:fs/promises";
import { expect } from "vitest";
import { describeHeldRetry, heldTest, until, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  heldTest("uses the requester when Retry joins the first operator's scheduled run", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ backoff, retry, succeeded }) => {
      const scheduledId = await backoff();
      const id = await retry();
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
    });
  }, 150_000);

  heldTest("backoff: competing clicks return the request that owns the scheduled run", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, backoff, retry, gate, waiting, succeeded }) => {
      const scheduledId = await backoff();
      // Keep the issue lock through the first claim until the second click is waiting for it.
      await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
        for each row when (new.action='issue.retry_requested') execute function held_retry_gate('13680445')`);
      const commit = await gate(13680445);
      const competing = { asOriginal: true, idempotencyKey: randomUUID() };
      const [winner, joined] = await Promise.all([
        retry(),
        waiting(13680445).then(() => retry(competing)),
        until("second admission waiting on first", async () => (await sql`select 1 from pg_stat_activity a
          join pg_locks b on b.pid = any(pg_blocking_pids(a.pid))
          where b.locktype='advisory' and b.objid=13680445 and not b.granted`).length > 0).then(commit),
      ]);
      expect(joined).toBe(winner);
      expect(await retry(competing)).toBe(winner);
      expect((await succeeded(winner)).find(row => row.id === scheduledId)).toMatchObject({ retry: winner, status: "succeeded" });
    });
  }, 150_000);

  heldTest("backoff: replaces a previous generation's inherited Retry with the new request", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "second bootstrap", async ({ claimAtCompletion, gate, waiting, temporaryCommand,
      hold, retry, finish, release, runs, read, succeeded }) => {
      const pause = await hold();
      const first = await retry({ asOriginal: true });
      await finish();
      const settle = await gate(13680444);
      await release(pause, false);
      await waiting(13680444);
      const failedRetry = (await runs()).find(row => row.retry === first)!;
      expect(failedRetry).toMatchObject({ status: "failed", actor: "local-board",
        recovery: { kind: "bootstrap", providerWorkStarted: false } });
      await symlink(process.execPath, temporaryCommand);
      const claim = await claimAtCompletion(failedRetry.id, settle);
      expect(claim.outcome).toBe("scheduled");
      const child = (await runs()).find(row => row.retry_of_run_id === failedRetry.id)!;
      expect(child).toMatchObject({ status: "scheduled_retry", retry: first });
      const id = await retry({ observedRunId: failedRetry.id });
      expect(id).not.toBe(first);
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: child.id });
      expect((await runs()).find(row => row.id === child.id)).toMatchObject({ retry: id });
      await succeeded(id);
    });
  }, 150_000);
});
