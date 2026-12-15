// Fork-only: keep real-server cases in small, independently shardable suites.
import { expect } from "vitest";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { describeHeldRetry, heldTest, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  for (const lostSignal of [true, false]) {
    heldTest(lostSignal ? "backoff: startup recovers a release missed while stopped" : "backoff: restart while parked then release", async ({ databaseUrl }) => {
      await withFailure(databaseUrl, "exit", async ({ db, server, task, restart, backoff, hold, release, retry, read, runs, succeeded }) => {
        const scheduledId = await backoff();
        const pause = await hold();
        const id = await retry();
        const dispatch = createRunDispatch(db);
        expect(await read(id)).toMatchObject({ run_id: scheduledId, hold_id: pause.id, reason: "issue_tree_hold_active" });
        expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
        if (lostSignal) {
          // No dispatcher can receive this signal. Read the deadline with the
          // hold ID still present on the receipt, before starting a new process.
          await server.stop();
          await issueTreeControlService(db).releaseHold(task.companyId, task.id, pause.id, {
            actor: { actorId: "local-board", actorType: "user", userId: "local-board" }, reason: "Release while stopped",
          });
          const due = await dispatch.nextScheduledRetryAt({ cutoff: null });
          expect((await read(id)).hold_id).toBe(pause.id);
          expect(due).not.toBeNull();
          expect(due!).toBeLessThanOrEqual(Date.now());
          expect(await restart()).not.toBe(server.pid);
        } else {
          expect(await restart()).not.toBe(server.pid);
          expect((await read(id)).hold_id).toBe(pause.id);
          expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
          expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "scheduled_retry", started_at: null });
          await release(pause, false);
        }
        const rows = await succeeded(id);
        expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
        expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
      });
    }, 150_000);
  }
});
