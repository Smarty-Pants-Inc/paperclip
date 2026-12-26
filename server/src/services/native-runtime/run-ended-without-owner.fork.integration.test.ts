// Fork: a start fails, and its server is killed after it has ended the run's native record and before it has given the run its control deadline.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { executionControlSchedule } from "../execution-control-work.js";
import { NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } from "./native-runner-ownership.js";

const WORDS = "Check April too.", NEXT = "Check May as well.", MINUTE = 60_000;

describeEmbeddedPostgres("a running run whose native record has ended", () => {
  const fixture = nativeRestartFixture(), store = objectStorage(fixture);
  const ago = (minutes: number) => new Date(Date.now() - minutes * MINUTE);

  /** A run in this state, except for what a case changes, and the periodic work of two servers at the same moment. */
  async function ended(record: Partial<typeof nativeRunFinalizations.$inferInsert> = {}, change: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const { db, issueId, runId } = await fixture.seedRun(randomUUID());
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", recoveryState: "blocked", failureCode: "storage_unavailable", updatedAt: ago(6), ...record })
      .where(eq(nativeRunFinalizations.runId, runId));
    // As after a turn in a sandbox: the number of its process says nothing on this machine.
    await db.update(heartbeatRuns).set({ processPid: process.pid, processHostHash: "remote", ...change }).where(eq(heartbeatRuns.id, runId));
    return { db, run: async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!,
      holds: () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)),
      pass: (at = new Date()) => Promise.all([reconcileAbandonedExecutionControl(db, at), reconcileAbandonedExecutionControl(db, at)]) };
  }

  it("gets its deadline once, and ends once", async () => {
    const { run, holds, pass } = await ended(), now = new Date();
    await pass(now);
    const deadline = (await run()).executionControlDeadlineAt;
    expect(deadline).toEqual(new Date(now.getTime() + MINUTE));
    await pass(new Date(now.getTime() + MINUTE / 2));
    expect(await run()).toMatchObject({ status: "running", executionControlDeadlineAt: deadline });
    await pass(new Date(now.getTime() + MINUTE));
    expect(await run()).toMatchObject({ status: "failed", executionControlDeadlineAt: null });
    expect(await holds()).toHaveLength(1);
  });

  it.each([
    ["ended less than five minutes ago", { updatedAt: ago(4) }, {}],
    ["has a next try", { nextAttemptAt: ago(-1) }, {}],
    ["has an owner", { leaseOwner: "another server", leaseExpiresAt: ago(-1) }, {}],
    ["is still being saved", { phase: "workspace_finalizing" }, {}],
    ["is left to a person", {}, { errorCode: NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE, nativePhase: "terminal_failure" }],
  ] as const)("is left alone when it %s", async (_what, record, change) => {
    const { run, pass } = await ended(record, change);
    await pass();
    expect(await run()).toMatchObject({ status: "running", executionControlDeadlineAt: null });
  });

  it("wakes the periodic work when its time comes", async () => {
    const { db, run } = await ended({ updatedAt: ago(4) });
    const others = await db.update(heartbeatRuns).set({ status: "failed" }).where(sql`${heartbeatRuns.status} = 'running' and ${heartbeatRuns.id} <> ${(await run()).id}`).returning();
    expect(others.length).toBeGreaterThan(0);
    expect(await executionControlSchedule(db).finalization()).toBeCloseTo(ago(-1).getTime(), -4);
  });
});
