import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { createDb, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { parkConfigurationSupersession } from "../services/heartbeat/configuration-supersession.js";
import type { AppendHeartbeatRunEventResult } from "../services/heartbeat-run-events.js";
import { bindRunAttemptOwner, runInRunAttemptScope } from "../services/run-attempt-owner.js";
import { nativeRestartFixture } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

const support = await getRecoveryPostgresSupport({});

// With cross-process work, a remote run's claim binds the attempt: every run event it writes must still be
// held by the run's coordinator. A launch refused just before its Runner spawns parks the wake and retires
// that coordinator in one step. The configuration_superseded event must be kept with that park, not written
// after the coordinator is gone (where the owned append matches nothing and the event is lost).
describe.skipIf(!support.supported)("configuration supersession event on a split server", () => {
  const fixture = nativeRestartFixture({});
  const previousCrossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;

  beforeEach(() => { process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; });
  afterEach(() => {
    if (previousCrossProcessWork === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previousCrossProcessWork;
  });

  it("a refused launch with a bound remote claim records exactly one configuration_superseded event", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 4 });
    const observer = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    try {
      const seeded = await fixture.seedRun(`superseded-${randomUUID().slice(0, 8)}`, db);
      const { runId } = seeded;
      const leaseOwner = `controller-${randomUUID()}`;
      const bootId = randomUUID();
      const generation = 3;
      const attempt = 1;
      // The run was handed off at the final dispatch lock; its Runner is not launched yet.
      await db.update(heartbeatRuns).set({ usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString(), reservationId: null } } })
        .where(eq(heartbeatRuns.id, runId));
      // The executor's remote claim: the coordinator names its owner, attempt, boot and generation.
      await db.update(nativeRunFinalizations).set({ leaseOwner, attempt, leaseExpiresAt: new Date(Date.now() + 10 * 60_000),
        controllerBootId: bootId, controllerGeneration: generation }).where(eq(nativeRunFinalizations.runId, runId));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));

      const published: { seq: number; committedRows: number; coordinatorRows: number }[] = [];
      const outcome = await runInRunAttemptScope(async () => {
        // The attempt's claim committed: its run writes now require that the coordinator still names it.
        bindRunAttemptOwner({ authorityRunId: runId, bootId, generation });
        // The launch is refused just before the Runner spawns (configuration changed since the gate).
        return parkConfigurationSupersession(db, run!, {
          beforeRunnerLaunch: true, claim: { leaseOwner, attempt },
          // Live clients hear the event only once its row is committed, seen here from another connection.
          published: async (receipt: AppendHeartbeatRunEventResult) => {
            const rows = await observer.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
              .where(eq(heartbeatRunEvents.id, receipt.row.id));
            const coordinator = await observer.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
              .where(eq(nativeRunFinalizations.runId, runId));
            published.push({ seq: receipt.row.seq, committedRows: rows.length, coordinatorRows: coordinator.length });
          },
        });
      }).then(value => ({ value, error: null as unknown }), (error: unknown) => ({ value: null, error }));

      // No owner-lost failure: the park is the refused launch's whole settlement.
      expect(outcome.error ?? null, String(outcome.error instanceof Error ? outcome.error.stack : outcome.error)).toBeNull();
      expect(outcome.value).toBe("parked");
      const events = await db.select({ seq: heartbeatRunEvents.seq, message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload })
        .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      const superseded = events.filter(event => (event.payload as Record<string, unknown> | null)?.code === "configuration_superseded");
      // Exactly one configuration_superseded event was kept.
      expect(superseded, JSON.stringify(events)).toHaveLength(1);
      expect(superseded[0]).toMatchObject({ payload: { code: "configuration_superseded", providerWorkStarted: false } });
      // It was published once, after the park committed: the row was visible and the coordinator already retired.
      expect(published).toEqual([{ seq: superseded[0]!.seq, committedRows: 1, coordinatorRows: 0 }]);
      // The park itself held: the wake waits to be prepared again and the coordinator is retired.
      const [parked] = await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId));
      expect(parked).toEqual({ status: "scheduled_retry", errorCode: "configuration_superseded" });
      expect(await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId))).toEqual([]);
    } finally {
      await observer.$client.end();
      await db.$client.end();
    }
  }, 120_000);
});
