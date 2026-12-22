import { randomUUID } from "node:crypto";
import { expect } from "vitest";
import { eq } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { currentControllerBootId, currentProcessSpaceHash, currentProcessStartedAtMs } from "../controller-process-identity.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { predecessorWarmOwner } from "./native-restart-recovery.js";

// A conversation's last run that succeeded has closed its session, with a record. A later run followed and ended without
// success. A third run now waits, or not: decided by the product's own query on real rows.
describeEmbeddedPostgres("the owner a run waits for after a recorded close", () => {
  const environment = nativeRestartFixture();
  const warm = { nativeExecutionInput: { session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 } } },
    sessionCheckpoint: { providerSessionId: "thread" } };

  type Later = { server: "this" | "other"; opened: boolean; closed?: boolean; gone?: boolean; heldTheClosedSession?: boolean };
  const cases: Array<[string, Later[], number | null]> = [
    ["nothing came after the close", [], null],
    ["a later run opened the session on this server, which knows its own", [{ server: "this", opened: true }], null],
    ["a later run opened it on another server and closed it with a record", [{ server: "other", opened: true, closed: true }], null],
    ["a later run on another server was stopped before it started a Runner", [{ server: "other", opened: false }], null],
    ["a later run's server is gone", [{ server: "other", opened: true, gone: true }], null],
    ["the later run is the one whose session the record speaks of", [{ server: "other", opened: true, heldTheClosedSession: true }], null],
    ["a later run opened it on another server and has not closed it", [{ server: "other", opened: true }], 0],
    ["one stands open behind another that was closed", [{ server: "other", opened: true }, { server: "other", opened: true, closed: true }], 0],
  ];
  realProcessIt.each(cases)("%s", async (_title, later, waitsForLater) => {
    const { companyId, agentId } = environment.current;
    const { db, runId, issueId, native } = await environment.seedRun(randomUUID());
    const at = (step: number) => new Date(Date.now() - 300_000 + step * 60_000);
    const alive = { controllerPid: process.pid, controllerHostHash: currentProcessSpaceHash(), controllerProcessStartedAt: new Date((await currentProcessStartedAtMs())!) };
    const boot = randomUUID();
    const ids = later.map(() => randomUUID());
    const heldBy = later.findIndex(run => run.heldTheClosedSession);
    await db.update(heartbeatRuns).set({ status: "succeeded", createdAt: at(0), startedAt: at(0), finishedAt: at(1), runnerProfileJson: warm })
      .where(eq(heartbeatRuns.id, runId));
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "committed", controllerBootId: boot, ...alive,
      failureDetail: { warmSessionClosed: { controllerBootId: boot, at: at(1).toISOString(), ...(heldBy < 0 ? {} : { heldByRunId: ids[heldBy] }) } } });
    const [seeded] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const row = { ...seeded!, wakeupRequestId: null };
    for (const [index, run] of later.entries()) {
      const laterBoot = run.server === "this" ? currentControllerBootId() : randomUUID();
      await db.insert(heartbeatRuns).values({ ...row, id: ids[index]!, status: "cancelled", createdAt: at(index + 1), startedAt: at(index + 1), finishedAt: at(index + 2) });
      await db.insert(nativeRunFinalizations).values({ runId: ids[index]!, companyId, issueId, phase: "terminal_failure", controllerBootId: laterBoot, ...alive,
        ...(run.gone ? { controllerPid: 2 ** 22 + 1 } : {}),
        failureDetail: run.closed ? { warmSessionClosed: { controllerBootId: laterBoot, at: at(index + 2).toISOString() } } : null });
      if (run.opened) await db.insert(heartbeatRunEvents).values({ companyId, runId: ids[index]!, agentId, seq: 1, eventType: PROCESS_START_REQUESTED });
    }
    const [waiting] = await db.insert(heartbeatRuns).values({ ...row, id: randomUUID(), status: "queued", createdAt: at(4), startedAt: null, finishedAt: null,
      nativeSessionId: native.normalizedSessionId }).returning();
    const owner = await predecessorWarmOwner(db, waiting!, "thread", new Date());
    expect(owner?.runId ?? null).toBe(waitsForLater === null ? null : ids[waitsForLater]);
    // It is asked on its own server, and looked at again soon: not only when its idle time is over.
    if (owner) {
      expect(owner.controllerBootId).not.toBe(boot);
      expect(owner.retryAt.getTime() - Date.now()).toBeLessThanOrEqual(5_000);
    }
  });
});
