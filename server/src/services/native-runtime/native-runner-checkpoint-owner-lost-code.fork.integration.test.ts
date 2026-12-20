import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { failureCauseFromError } from "../heartbeat/run-failure-cause.js";

/**
 * Fork: every owner-lost refusal of the checkpoint writer carries its typed code, so the run record saves the code as its
 * failure cause instead of a generic 'Error', including the record read-back for a run with no registered writer.
 */
describeEmbeddedPostgres("checkpoint writer owner-lost code", () => {
  const environment = nativeRestartFixture();
  it("keeps the owner-lost code when loadRecord is asked for a run with no registered writer", async () => {
    const { db, runId, issueId } = await environment.seedRun("LOAD-RECORD-OWNER");
    const { companyId, successor, runtimeRoot } = environment.current;
    const leaseOwner = randomUUID();
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const attachmentRunId = randomUUID();
    const core = new DurablePrpControlPlane({ stateDirectory: join(runtimeRoot, attachmentRunId), identity: {
      runnerInstanceId: `runner-${attachmentRunId}`, environmentLeaseId: `lease-${attachmentRunId}`, runId: attachmentRunId,
      normalizedSessionId: `session-${attachmentRunId}`, turnId: `turn-${attachmentRunId}`, itemId: `item-${attachmentRunId}` },
      expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    let loadRecord: ((runId: string, part: string) => Promise<string | null>) | null = null;
    const setPersistence = core.setCheckpointPersistence.bind(core);
    vi.spyOn(core, "setCheckpointPersistence").mockImplementation((persist, options) => {
      loadRecord = options?.loadRecord ?? null;
      setPersistence(persist, options);
    });
    try {
      // The core identity run has no registered writer: the typed persistence callback refuses it.
      const typedError = await registerNativeRunnerCheckpoint({ db, authority: core, bootId: successor.bootId,
        binding: { companyId, issueId, runId }, authorityRunId: runId }).catch(error => error);
      expect(typedError).toBeInstanceOf(Error);
      expect((typedError as { code?: unknown }).code).toBe("native_runner_checkpoint_owner_lost");
      expect(failureCauseFromError(typedError)).toBe("native_runner_checkpoint_owner_lost");
      // A full checkpoint rewrite calls this loadRecord to read back a compacted tool-answer record; here the
      // requested run has no writer. Generic run failures store failureCauseFromError(error) as the run's failureCause.
      expect(loadRecord).not.toBeNull();
      const loadError = await loadRecord!(attachmentRunId, "command:1").catch(error => error);
      expect(loadError).toBeInstanceOf(Error);
      expect(String(loadError)).toBe("Error: native_runner_checkpoint_owner_lost");
      expect((loadError as { code?: unknown }).code).toBe("native_runner_checkpoint_owner_lost");
      expect(failureCauseFromError(loadError)).toBe("native_runner_checkpoint_owner_lost");
    } finally { await core.stop(); }
  });
});
