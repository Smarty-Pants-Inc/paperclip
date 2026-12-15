// Fork-only: keep real-server cases in small, independently shardable suites.
import { expect } from "vitest";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { describeHeldRetry, heldTest, registerDrainOrders, until, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  heldTest("backoff: keeps the joined successor until the last hold is released", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, parent, backoff, hold, release, retry, runs, read, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      const dispatch = createRunDispatch(db);
      const parked = async (holdId: string) => {
        expect(await read(id)).toMatchObject({ status: "coalesced", run_id: scheduledId,
          reason: "issue_tree_hold_active", hold_id: holdId });
        expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "scheduled_retry", retry: id, started_at: null });
        expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
      };
      await parked(pause.id);
      const outer = await hold(parent.id);
      await release(pause, true);
      await until("dispatch parked on the remaining hold", async () => (await read(id)).hold_id === outer.id);
      await parked(outer.id);
      await release(outer, true);
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ retry: id, status: "succeeded" });
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
    });
  }, 150_000);

  heldTest("backoff: an ordinary held join shows the wait and runs without Wake agents", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ server, task, backoff, hold, release, retry, read, runs, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      const view = await server.api<{ interruption: { retryWait?: { message: string } } }>("GET", `/issues/${task.id}`);
      expect(view.interruption.retryWait?.message).toContain("Custody review");
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: scheduledId, reason: "issue_tree_hold_active" });
      expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "scheduled_retry", retry: id, started_at: null });
      await release(pause, false);
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
    });
  }, 150_000);

  heldTest("backoff: a parked join moved out of a paused parent runs while the parent stays paused", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, sql, server, parent, task, backoff, hold, release, retry, read, runs, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      const outer = await hold(parent.id);
      // The scheduler's own pass records the parent's hold, so it has settled
      // before the move and only a new signal can reconsider the run.
      await release(pause, false);
      await until("dispatch parked on the parent's hold", async () => (await read(id)).hold_id === outer.id);
      const dispatch = createRunDispatch(db);
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: scheduledId, reason: "issue_tree_hold_active" });
      expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
      await server.api("PATCH", `/issues/${task.id}`, { parentId: null });
      // The parent's pause no longer covers the task. Its recorded hold ID must
      // not hide the scheduled run: it is either due again or already promoted.
      const next = await dispatch.nextScheduledRetryAt({ cutoff: null });
      const moved = (await runs()).find(row => row.id === scheduledId);
      expect(next !== null || moved?.status !== "scheduled_retry", JSON.stringify({ next, status: moved?.status })).toBe(true);
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ retry: id, status: "succeeded" });
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
      expect((await sql`select status from issue_tree_holds where id=${outer.id}`)[0]).toMatchObject({ status: "active" });
    });
  }, 150_000);

  registerDrainOrders("overlapping pauses");
});
