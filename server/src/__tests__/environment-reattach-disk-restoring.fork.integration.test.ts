// Fork: a run that the server takes up again in its own sandbox, after the server or its connection was gone, wakes that sandbox
// too. The provider's word that the disk is still being brought back has to reach Pi's start there as it does on a new lease.
import { randomUUID } from "node:crypto";
import { environmentLeases, environments, plugins } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { environmentRunOrchestrator } from "../services/environment-run-orchestrator.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { piStartWaitsForDisk } from "../services/native-runtime/native-session-executor.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";

describeEmbeddedPostgres("a run taken up again in its own sandbox", () => {
  const fixture = nativeRestartFixture();
  // The word of today's wake, and the one that the lease was first given with.
  realProcessIt.each([
    [{ hydrated: false, hydrationWaitMs: 0 }, undefined, true],
    [{ hydrated: false, hydrationWaitMs: 0 }, { hydrated: true }, true],
    [{ hydrated: true, hydrationWaitMs: 900 }, { hydrated: false }, false],
    [undefined, { hydrated: false }, false],
  ])("today's word %j after %j: the start is told %s", async (today, before, told) => {
    const { companyId, agentId } = fixture.current, { db, runId, issueId } = await fixture.seedRun(randomUUID());
    const pluginId = randomUUID(), environmentId = randomUUID(), leaseId = randomUUID(), pluginKey = `test.sandbox-${pluginId}`;
    await db.insert(plugins).values({ id: pluginId, pluginKey, packageName: pluginKey, version: "1.0.0", apiVersion: 1, categories: ["automation"], status: "ready",
      installOrder: 1, manifestJson: { id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: "Boxes", description: "Boxes", author: "Test", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: "boxes", kind: "sandbox_provider", displayName: "Boxes", configSchema: { type: "object" } }] } } as never);
    await db.insert(environments).values({ id: environmentId, name: `Boxes ${runId}`, driver: "sandbox", config: { provider: "boxes", reuseLease: true } });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId, provider: "boxes", providerLeaseId: "box-1",
      status: "active", leasePolicy: "reuse_by_environment", metadata: { agentId, remoteCwd: "/work", provider: "boxes", pluginId, pluginKey, sandboxProviderPlugin: true,
        driver: "sandbox", ...(before ? { boatHydration: before } : {}) } });
    // Only the provider's own program is a stand-in.
    const asked: string[] = [];
    const worker = { status: "running", supportedMethods: ["environmentResumeLease", "environmentStopLease"] };
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: { isRunning: () => true, getWorker: () => worker, call: async (_id: string, method: string) => {
      asked.push(method);
      return { providerLeaseId: "box-1", metadata: { ...(today ? { boatHydration: today } : {}) } };
    } } as never });
    try {
      const taken = await environmentRunOrchestrator(db, { environmentRuntime: runtime }).acquireForRun({ companyId, agentId, issueId, heartbeatRunId: runId,
        adapterType: "paperclip_runner", selectedEnvironmentId: environmentId, localEnvironmentId: randomUUID(), executionWorkspaceSettings: null,
        persistedExecutionWorkspace: null, reattachRemoteLease: { leaseId, providerLeaseId: "box-1", remoteCwd: "/work" } } as never);
      expect(asked).toEqual(["environmentResumeLease"]);
      expect(taken.sandboxLeaseAcquisition).toEqual({ outcome: "resumed", providerLeaseId: "box-1", ...(told ? { diskRestoring: true } : {}) });
    } finally {
      await db.delete(environmentLeases).where(eq(environmentLeases.id, leaseId));
      await db.delete(plugins).where(eq(plugins.id, pluginId));
    }
  });
});

// After a restart that may have interrupted a provider's work, a Stop goes through the session and cannot end the start.
it.each([
  [undefined, true], ["bootstrap_incomplete", true],
  ["resume_dead_runner", false], ["reattach_remote_runner", false], ["reattach_existing_runner", false],
])("after the restart %s the start waits for the disk: %s", (kind, waits) => {
  const target = (diskRestoring?: true) => ({ kind: "remote", transport: "sandbox", remoteCwd: "/work",
    sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "box-1", ...(diskRestoring ? { diskRestoring } : {}) } }) as never;
  expect(piStartWaitsForDisk(target(true), kind ? { kind } : undefined)).toBe(waits);
  expect(piStartWaitsForDisk(target(), kind ? { kind } : undefined)).toBe(false);
  // The run was taken up again, and its Runner is then replaced: that start alone would count as the run's first.
  expect(piStartWaitsForDisk(target(true), { kind: "bootstrap_incomplete" }, true)).toBe(false);
});
