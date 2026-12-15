// Fork-only: keep real-server cases in small, independently shardable suites.
import { expect } from "vitest";
import { describeHeldRetry, heldTest, until, withFailure } from "./held-task-retry-fixture.js";

describeHeldRetry(() => {
  for (const failure of ["bootstrap", "exit"] as const) {
    heldTest(`reserves an unheld Retry through the ${failure} recovery tail`, async ({ databaseUrl }) => {
      await withFailure(databaseUrl, failure, async ({ sql, retry, read, finish, waitForFailedWake, succeeded, runs }) => {
        // Stop dispatch at the admission budget read, before it takes the issue lock.
        const parked = await sql.begin(async tx => {
          await tx`lock table budget_policies in access exclusive mode`;
          const id = await retry();
          expect(await read(id)).toMatchObject({ status: "deferred_issue_execution", run_id: null, issue: "todo" });
          await until("dispatch waiting on budget read", async () => (await sql`select 1 from pg_locks where relation='budget_policies'::regclass and not granted`).length > 0);
          // The cleanup that settles the original wake can itself need a
          // budget read. Check issue release here and settlement after unlock.
          await finish({ waitForWake: false });
          expect(await runs()).toHaveLength(1);
          return read(id);
        });
        expect(parked).toMatchObject({ status: "deferred_issue_execution", run_id: null, issue: "todo" });
        await waitForFailedWake();
        await succeeded(parked.id);
      });
    }, 150_000);
  }
});
