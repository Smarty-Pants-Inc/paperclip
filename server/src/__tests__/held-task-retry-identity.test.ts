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

  heldTest("backoff: a Retry behind Stop's committed fence is refused, not joined", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, server, backoff, click, retry, runs, gate, waiting, succeeded }) => {
      const scheduledId = await backoff();
      // Hold Stop's fence write, with the scheduled row locked, until the
      // click's admission waits on that row. Settlement follows the fence.
      await sql.unsafe(`create trigger retry_expedite_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.result_json ? 'startupCancellation'
          and not coalesce(old.result_json ? 'startupCancellation', false)) execute function held_retry_gate('13680445')`);
      const fence = await gate(13680445);
      const stop = server.api<{ status: string }>("POST", `/heartbeat-runs/${scheduledId}/cancel`, {});
      await waiting(13680445);
      const [answer] = await Promise.all([
        click(),
        until("Retry admission waiting on the fenced run", async () => (await sql`select 1 from pg_stat_activity a
          join pg_locks b on b.pid = any(pg_blocking_pids(a.pid))
          where b.locktype='advisory' and b.objid=13680445 and not b.granted
            and a.query like 'select "heartbeat_runs"."status", "agent_wakeup_requests"."id"%'`).length > 0).then(fence),
      ]);
      expect((await stop).status).toBe("cancelled");
      const stopped = (await runs()).find(row => row.id === scheduledId);
      // The Stop wins and the person is told: no accepted Retry on a run that never starts.
      expect({ answer, stopped }).toMatchObject({ answer: { status: 200, receipt: { accepted: false, stale: true, requestId: null } },
        stopped: { status: "cancelled", started_at: null, retry: null } });
      const again = await retry({ observedRunId: scheduledId });
      const rows = await succeeded(again);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
    });
  }, 150_000);

  heldTest("backoff: a Retry of the scheduled run after Stop's fence is refused, not coalesced", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, server, backoff, click, retry, read, runs, gate, waiting, succeeded }) => {
      const scheduledId = await backoff();
      // Hold Stop's settlement, with the scheduled row locked, after its fence committed.
      await sql.unsafe(`create trigger retry_expedite_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.status<>'scheduled_retry') execute function held_retry_gate('13680445')`);
      const settle = await gate(13680445);
      const stop = server.api<{ status: string }>("POST", `/heartbeat-runs/${scheduledId}/cancel`, {});
      await waiting(13680445);
      expect((await sql`select status, result_json ? 'startupCancellation' as fenced from heartbeat_runs where id=${scheduledId}`)[0])
        .toMatchObject({ status: "scheduled_retry", fenced: true });
      // The person saw the scheduled run itself. Admission reads the committed fence without waiting on the row.
      const answer = await click({ observedRunId: scheduledId });
      await settle();
      expect((await stop).status).toBe("cancelled");
      const stopped = (await runs()).find(row => row.id === scheduledId);
      // The Stop wins and the person is told: no accepted Retry on a run that never starts.
      const saved = answer.receipt.requestId ? await read(answer.receipt.requestId) : null;
      expect({ answer, stopped, saved }).toMatchObject({ answer: { status: 200, receipt: { accepted: false, stale: true, requestId: null } },
        stopped: { status: "cancelled", started_at: null }, saved: null });
      const again = await retry({ observedRunId: scheduledId });
      const rows = await succeeded(again);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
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
