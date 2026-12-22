// test-budget:allow-standalone-db: The event writer and the checkpoint pool must contend on an isolated run.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { retireNativeRunnerIncarnation } from "./native-runner-retirement.js";

describeEmbeddedPostgres("Runner retirement during event intake", () => {
  const fixture = nativeRestartFixture();

  it("does not authorize a stop if the controller lease expires behind the event writer", async () => {
    const { db, runId, issueId, native } = await fixture.seedRun("DELAYED-RETIREMENT");
    const { companyId, agentId } = fixture.current;
    const { bootId } = await currentNativeControllerIdentity();
    const leaseOwner = randomUUID();
    const scope = eq(nativeRunFinalizations.runId, runId);
    const retire = () => retireNativeRunnerIncarnation(db, {
      companyId, issueId, authorityRunId: runId, bootId, generation: 1, leaseOwner,
    }, native.runnerInstanceId, null);
    await db.update(nativeRunFinalizations).set({
      controllerBootId: bootId, controllerGeneration: 1, leaseOwner,
      leaseExpiresAt: sql`clock_timestamp() + interval '3 seconds'`,
    }).where(scope);

    let attempt!: Promise<boolean>;
    await db.transaction(async tx => {
      // The owner's source append holds the coordinator FOR KEY SHARE, without
      // rewriting it, while the intake transaction checks a sequence gap.
      for (const sourceSeq of [1, 3]) {
        const receipt = await appendHeartbeatRunEvent(tx as unknown as typeof db, {
          companyId, runId, agentId, eventType: "item.completed",
          owner: { authorityRunId: runId, bootId, generation: 1 },
          nativeSource: {
            sourceInstanceId: native.runnerInstanceId, sourceEventId: randomUUID(), sourceSeq,
            canonicalPayload: { eventType: "item.completed", sourceSeq }, protocolSchemaVersion: 1,
          },
        });
        expect(receipt.highestContiguousSourceSeq).toBe(1);
      }
      const [writer] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      attempt = retire();
      await waitForCondition("the live owner's retirement to queue behind the event writer", async () => {
        const [row] = await db.execute(sql`select lease_expires_at > clock_timestamp() as live,
          exists (select 1 from pg_stat_activity where datname = current_database()
            and ${writer!.pid}::int = any(pg_blocking_pids(pid))) as waiting
          from native_run_finalizations where run_id = ${runId}`);
        return row?.live === true && row.waiting === true;
      });
      await waitForCondition("the lease to lapse before releasing the writer", async () => {
        const [row] = await tx.execute(sql`select lease_expires_at <= clock_timestamp() as expired
          from native_run_finalizations where run_id = ${runId}`);
        return row?.expired === true;
      });
    });
    const authorized = await attempt;
    const [row] = await db.select().from(nativeRunFinalizations).where(scope);
    expect(await retire()).toBe(false);
    expect.soft(authorized).toBe(false);
    expect.soft(row!.runnerRetirement).toBeNull();

    await db.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`clock_timestamp() + interval '60 seconds'` }).where(scope);
    expect(await retire()).toBe(true);
  });
});
