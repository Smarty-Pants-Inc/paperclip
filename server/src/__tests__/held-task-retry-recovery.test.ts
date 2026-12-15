// Fork-only: keep real-server cases in small, independently shardable suites.
import { expect } from "vitest";
import { describeHeldRetry, heldTest, until, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  heldTest("keeps a person's Retry when completion promotes an earlier deferred board comment", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit with deferred comment", async ({ sql, retry, read, releaseCompletion, runs, succeeded, deferredCommentId }) => {
      // The agent can stay busy across both turns. Wait for the actual
      // promotion, not an idle interval between the comment and the Retry.
      const id = await sql.begin(async tx => {
        await tx`lock table budget_policies in access exclusive mode`;
        const request = await retry();
        expect(await read(request)).toMatchObject({ status: "deferred_issue_execution", run_id: null });
        await releaseCompletion();
        await until("earlier comment promoted", async () => (await runs()).some(row => row.comment === deferredCommentId));
        return request;
      });
      const rows = await succeeded(id);
      expect(rows.filter(row => row.comment === deferredCommentId)).toMatchObject([
        { status: "succeeded", actor: "local-board", reason: "issue_commented", retry: null },
      ]);
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(3);
    });
  }, 150_000);

  heldTest("refuses a late automatic claim after a manual Retry binds", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ claimAtCompletion, finish, retry, read, source, succeeded }) => {
      const id = await retry();
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: expect.any(String) });
      // Give the actual scheduler the failure the sweep saw, after dispatch won the lock.
      const claim = await claimAtCompletion(source.id, finish);
      expect(claim).toMatchObject({ outcome: "not_scheduled", errorCode: "task_retry_pending" });
      const rows = await succeeded(id);
      expect(rows.filter(row => row.retry_of_run_id === source.id)).toHaveLength(0);
    });
  }, 150_000);
});
