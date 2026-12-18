import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import {
  claimNativeRestartRecoveries,
  NATIVE_NAMESPACE_UNVERIFIED_WAIT_MS,
  NATIVE_RESTART_EVIDENCE_HARD_CAP_MS,
} from "./native-restart-recovery.js";
import {
  describeEmbeddedPostgres,
  nativeRestartFixture,
  remotePreparedWorkspace,
} from "../../__tests__/helpers/native-restart.js";

// Fork-only cases beside the upstream native-runner-restart-recovery.integration.test.ts, which stays unchanged.
describeEmbeddedPostgres("native restart recovery: a foreign controller that still renews its instance lease", () => {
  const environment = nativeRestartFixture();
  const { seedRun } = environment;
  let successor: typeof environment.current.successor;
  beforeAll(() => { ({ successor } = environment.current); });

  // A draining controller stops renewing a run's own lease when it detaches it for the drain to suspend, but its
  // controller instance still renews until the drain ends. That is a controller still renewing its lease: the wait is
  // not ended at the 120 s namespace bound, only at the hard cap or once the instance stops.
  it.each([
    ["past the namespace bound", NATIVE_NAMESPACE_UNVERIFIED_WAIT_MS + 1_000, "awaiting_evidence"],
    ["past the hard cap", NATIVE_RESTART_EVIDENCE_HARD_CAP_MS + 1_000, "blocked"],
  ] as const)("keeps waiting on a foreign controller that still renews its instance lease %s", async (_label, waitedMs, expected) => {
    const fixture = await seedRun(`REMOTE-DRAINING-OWNER-${randomUUID()}`);
    const oldBoot = randomUUID();
    await fixture.db.update(heartbeatRuns).set({
      runnerProfileJson: { ...fixture.preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace() },
    }).where(eq(heartbeatRuns.id, fixture.runId));
    await fixture.db.update(nativeRunFinalizations).set({ controllerBootId: oldBoot, controllerPid: 7,
      controllerProcessStartedAt: new Date(Date.now() - 600_000), controllerHostHash: "previous-pid-space",
      leaseOwner: "previous-preparation", leaseExpiresAt: new Date(0), attempt: 1, controllerGeneration: 1,
      failureDetail: { restartEvidenceWaitSince: new Date(Date.now() - waitedMs).toISOString() },
    }).where(eq(nativeRunFinalizations.runId, fixture.runId));
    await fixture.db.insert(controllerInstances).values({ bootId: oldBoot, processSpace: "previous-pid-space",
      pid: 7, leaseExpiresAt: new Date(Date.now() + 60_000) });
    registerControllerInstanceDb(fixture.db);
    try {
      const [disposition] = await claimNativeRestartRecoveries({ db: fixture.db, controller: successor,
        restartKind: "hard", runIds: [fixture.runId] });
      const [run] = await fixture.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
      if (expected === "awaiting_evidence") {
        expect(disposition).toMatchObject({ kind: "awaiting_evidence", reason: "controller_lease_held" });
        expect(run!.status).toBe("running");
      } else {
        expect(disposition).toMatchObject({ kind: "blocked", reason: "restart_evidence_timeout:controller_lease_held" });
      }
    } finally { resetControllerInstanceLeaseForTests(); }
  });
});
