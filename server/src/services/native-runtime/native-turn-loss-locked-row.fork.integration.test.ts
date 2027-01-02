// Fork: why a turn failed is written to the run's row just before the work folder is saved. A busy row must not hold up that save.
// Real PostgreSQL, and a second connection that holds the row.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { createDb, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { storeNativeTurnLoss } from "./native-runner-lost.js";

describeEmbeddedPostgres("the write of why a turn failed", () => {
  const fixture = nativeRestartFixture();

  it("gives up on a locked row, writes nothing later, and writes once the row is free", async () => {
    const { companyId, temporary } = fixture.current;
    const { db, runId } = await fixture.seedRun(randomUUID());
    const store = () => storeNativeTurnLoss(db, { runId, companyId }, { runnerLost: null,
      piTurnFailure: { kind: "ended", reason: "SIGSEGV", toolCalls: [], openCalls: 0, observedAt: new Date().toISOString() } });
    const lockRun = (tx: Pick<typeof db, "select">) => tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId)).for("update");

    const other = createDb(temporary.connectionString);
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const isLocked = new Promise<void>(resolve => { locked = resolve; });
    const holding = other.transaction(async tx => { await lockRun(tx); locked(); await released; });
    await isLocked;

    const stored = store();
    let waited: NodeJS.Timeout | undefined;
    const outcome = await Promise.race([stored.then(() => "gave up"),
      new Promise<string>(resolve => { waited = setTimeout(resolve, 5_000, "still waiting"); })]);
    clearTimeout(waited);
    release();
    await holding;
    await stored;
    expect(outcome).toBe("gave up");
    // A write still queued for the row would be served before this lock.
    const [after] = await db.transaction(lockRun);
    expect(after!.resultJson?.nativePiTurnFailure).toBeUndefined();

    await store();
    const [free] = await db.transaction(lockRun);
    expect(free!.resultJson?.nativePiTurnFailure).toMatchObject({ reason: "SIGSEGV" });
  }, 60_000);
});
