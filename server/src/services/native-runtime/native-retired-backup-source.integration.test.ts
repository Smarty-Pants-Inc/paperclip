import { createHash, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { prepareStoppedSandboxForRecovery, prepareSupersededWarmSandboxStop, restoreSandboxStopAfterFailedRestart, settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { stopWarmSandboxesPastWindow, warmSandboxWindowMetadata } from "../warm-sandbox-expiry.js";
import { nativeHarnessBackupManifestSha256, retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const MINUTE = 60_000;

suite("retiredSourceAuthorizesNativeBackupRestore (embedded postgres)", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "";
  let agentId = "";
  let environmentId = "";
  let issueId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-retired-backup-source-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID();
    agentId = randomUUID();
    environmentId = randomUUID();
    issueId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Paperclip",
      issuePrefix: "RBS",
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Codie",
      role: "engineer",
      status: "idle",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(environments).values({
      id: environmentId,
      name: "Daytona Warm",
      driver: "sandbox",
      status: "active",
      config: { provider: "daytona", image: "ubuntu:24.04", reuseLease: true },
    });
    await db.insert(issues).values({ id: issueId, companyId, title: "Warm backup restore" });
  }, 30_000);

  afterEach(async () => {
    await db.delete(heartbeatRunEvents);
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
  });

  afterAll(async () => {
    await temporary?.cleanup();
  });

  async function insertRun(status: string, normalizedSessionId: string) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({
      id,
      companyId,
      agentId,
      issueId,
      invocationSource: "automation",
      status,
      nativeSessionId: normalizedSessionId,
      nextEventSeq: 1,
    });
    return id;
  }

  async function seedWarmRetainedLease(options: {
    releasedAgoMs?: number;
    runStatus?: string;
    extraMetadata?: Record<string, unknown>;
  } = {}) {
    const now = Date.now();
    const releasedAgoMs = options.releasedAgoMs ?? 8 * MINUTE;
    const normalizedSessionId = randomUUID();
    const sourceRunId = await insertRun(options.runStatus ?? "succeeded", normalizedSessionId);
    const currentRunId = await insertRun("queued", normalizedSessionId);
    const leaseId = randomUUID();
    const sourceProviderLeaseId = `sandbox://daytona/${leaseId}`;
    const targetProviderLeaseId = `sandbox://daytona/target-${randomUUID()}`;
    const runnerInstanceId = `runner-${randomUUID()}`;
    const completedAt = new Date(now - 3 * MINUTE).toISOString();
    const manifestBytes = JSON.stringify({
      schema: "paperclip.native-harness-backup.v1",
      sourceProviderLeaseId,
      runnerInstanceId,
      normalizedSessionId,
      completedAt,
    });
    const manifestSha256 = nativeHarnessBackupManifestSha256(manifestBytes);
    const sessionScopeSha256 = createHash("sha256").update(normalizedSessionId).digest("hex");
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      issueId,
      heartbeatRunId: sourceRunId,
      status: "retained",
      cleanupStatus: "success",
      leasePolicy: "reuse_by_environment",
      provider: "daytona",
      providerLeaseId: sourceProviderLeaseId,
      acquiredAt: new Date(now - releasedAgoMs - MINUTE),
      lastUsedAt: new Date(now - releasedAgoMs),
      metadata: {
        provider: "daytona",
        pluginId: "daytona-plugin",
        sandboxProviderPlugin: true,
        reuseLease: true,
        reusableSandboxLease: { version: 1, agentId, environmentId, provider: "daytona" },
        nativeHarnessBackup: {
          schema: "paperclip.native-harness-backup-stamp.v2",
          normalizedSessionId,
          runnerInstanceId,
          sessionScopeSha256,
          sourceProviderLeaseId,
          authorizedProviderLeaseId: sourceProviderLeaseId,
          manifestSha256,
          completedAt,
        },
        ...warmSandboxWindowMetadata(5 * MINUTE),
        ...options.extraMetadata,
      },
    });
    return {
      leaseId,
      sourceRunId,
      currentRunId,
      normalizedSessionId,
      sourceProviderLeaseId,
      targetProviderLeaseId,
      runnerInstanceId,
      manifestSha256,
      completedAt,
    };
  }

  async function authorize(seeded: Awaited<ReturnType<typeof seedWarmRetainedLease>>, targetDb: Db = db, currentLaunchRequestSeq?: number) {
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, seeded.currentRunId));
    return retiredSourceAuthorizesNativeBackupRestore(targetDb, {
      companyId,
      currentRunId: seeded.currentRunId,
      currentLaunchRequestSeq,
      normalizedSessionId: seeded.normalizedSessionId,
      manifest: {
        sourceProviderLeaseId: seeded.sourceProviderLeaseId,
        runnerInstanceId: seeded.runnerInstanceId,
        normalizedSessionId: seeded.normalizedSessionId,
      },
      manifestSha256: seeded.manifestSha256,
      targetProviderLeaseId: seeded.targetProviderLeaseId,
    });
  }

  it("requires a fresh stop after a reusable sandbox loses its recovery wake reply", async () => {
    const seeded = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    const [pending] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    const receipt = { providerLeaseId: seeded.sourceProviderLeaseId, state: "stopped" };
    const stopped = await settleStopOnlyCleanup(db, pending!, {
      attemptId: pending!.metadata!.pendingCleanupAttemptId as string, receipt,
    });
    const waking = await prepareStoppedSandboxForRecovery(db, stopped!);
    const attemptId = waking!.metadata!.pendingCleanupAttemptId as string;
    const restored = await restoreSandboxStopAfterFailedRestart(db, waking!, { attemptId });
    expect(restored).toBeNull();
    const failed = await settleStopOnlyCleanup(db, waking!, { attemptId });
    expect(failed?.status).toBe("pending_cleanup");
    await expect(authorize(seeded)).resolves.toBe(false);
    await settleStopOnlyCleanup(db, failed!, { attemptId, receipt });
    await expect(authorize(seeded)).resolves.toBe(true);
  });

  /** Fork: the server gives the sandbox up for this reason. The provider refuses to put it away so often, and then only stops it. */
  async function giveUp(seeded: Awaited<ReturnType<typeof seedWarmRetainedLease>>, failureReason: string, refusals: number) {
    let asked = 0;
    const environmentRuntime = { ...environmentRuntimeService(db, { pluginWorkerManager: {
      isRunning: () => true,
      getWorker: () => ({ supportedMethods: ["environmentDestroyLease"] }),
      call: async (_plugin: string, method: string) => {
        if (method !== "environmentDestroyLease") throw new Error(`Unexpected plugin method: ${method}`);
        if (++asked <= refusals) throw new Error("The provider refused");
        return { providerLeaseId: seeded.sourceProviderLeaseId, state: "stopped" };
      },
    } as unknown as PluginWorkerManager }), isPendingCleanupWorkerReady: async () => true };
    const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId)))[0]!;
    await environmentRuntime.destroyReusableSandboxLeases({ companyId, issueId, failureReason });
    expect(await lease()).toMatchObject({ failureReason, status: refusals ? "pending_cleanup" : "expired" });
    for (let sweep = 0; sweep < refusals; sweep++) {
      // The time that the cleanup waits after a refusal is over.
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'pendingCleanupRetryAfterMs'` }).where(eq(environmentLeases.id, seeded.leaseId));
      await heartbeatService(db, { environmentRuntime }).sweepPendingCleanupLeases({ backoffMs: 0 });
    }
    expect(asked, "how often the provider was asked").toBe(refusals + 1);
    expect(await lease()).toMatchObject({ status: "expired", cleanupStatus: "success", failureReason: refusals ? "pending_cleanup_retry" : failureReason,
      metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }

  it.each((["done", "cancelled"] as const).flatMap(status => [1, 2, 3].map(attempt => [status, attempt] as const)))(
    "restores the saved session after the task was %s and its sandbox was put away at try %i", async (status, attempt) => {
      const seeded = await seedWarmRetainedLease();
      await giveUp(seeded, `issue_terminal_${status}`, attempt - 1);
      await expect(authorize(seeded)).resolves.toBe(true);
      // Work that came after the save would be lost.
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: seeded.sourceRunId, seq: 1, eventType: "turn.started" });
      await expect(authorize(seeded)).resolves.toBe(false);
    });

  it.each([1, 2, 3])("restores nothing from a sandbox given up for another reason, put away at try %i", async attempt => {
    const seeded = await seedWarmRetainedLease();
    await giveUp(seeded, "company_emergency_stop", attempt - 1);
    await expect(authorize(seeded)).resolves.toBe(false);
  });

  it("restores nothing when an earlier version of the server has overwritten the reason", async () => {
    const seeded = await seedWarmRetainedLease();
    await giveUp(seeded, "issue_terminal_done", 1);
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'pendingCleanupFirstReason'` }).where(eq(environmentLeases.id, seeded.leaseId));
    await expect(authorize(seeded)).resolves.toBe(false);
  });

  it("authorizes restoring a backup from a warm-window-expired lease in pending_cleanup (idle retry backoff)", async () => {
    const seeded = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });

    // Simulate a failed first stop attempt sitting in retry backoff (`pendingCleanupInFlight: false`).
    const [pending] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    expect(pending?.status).toBe("pending_cleanup");
    expect(pending?.metadata?.sandboxStopAndRetain).toMatchObject({ warmWindowExpired: true });

    await expect(authorize(seeded)).resolves.toBe(true);

    const [superseded] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    expect(superseded?.metadata?.reusableSandboxLease).toBeUndefined();
    expect(superseded?.metadata?.reusableSandboxLeaseSuperseded).toMatchObject({
      reason: "harness_backup_restored_elsewhere",
      supersededByRunId: seeded.currentRunId,
      supersededByProviderLeaseId: seeded.targetProviderLeaseId,
    });
  });

  it("authorizes a warm-window-expired lease while stop-only cleanup is in flight and preserves superseded state after stop settles", async () => {
    const seeded = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    const [pending] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    const attemptId = pending!.metadata!.pendingCleanupAttemptId as string;

    await db.update(environmentLeases).set({
      metadata: {
        ...pending!.metadata,
        pendingCleanupInFlight: true,
        pendingCleanupLeaseExpiresAtMs: Date.now() + 60_000,
      },
    }).where(eq(environmentLeases.id, seeded.leaseId));

    await expect(authorize(seeded)).resolves.toBe(true);

    const [claimed] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    const settled = await settleStopOnlyCleanup(db, claimed!, {
      attemptId,
      receipt: { providerLeaseId: seeded.sourceProviderLeaseId, state: "stopped", confirmedAt: new Date().toISOString() },
    });
    expect(settled).toMatchObject({ status: "released", cleanupStatus: "success" });
    expect(settled?.metadata?.reusableSandboxLease).toBeUndefined();
    expect(settled?.metadata?.reusableSandboxLeaseSuperseded).toMatchObject({
      reason: "harness_backup_restored_elsewhere",
    });
  });

  function beforeFirstClaim(inject: () => Promise<void>) {
    let injected = false;
    return new Proxy(db, {
      get(target, prop, receiver) {
        if (prop !== "update") return Reflect.get(target, prop, receiver);
        return (table: unknown) => {
          const builder = target.update(table as Parameters<typeof db.update>[0]);
          if (table !== environmentLeases || injected) return builder;
          return {
            set: (values: Parameters<typeof builder.set>[0]) => {
              const setBuilder = builder.set(values);
              return {
                where: (condition: Parameters<typeof setBuilder.where>[0]) => {
                  const whereBuilder = setBuilder.where(condition);
                  return {
                    returning: async (...args: Parameters<typeof whereBuilder.returning>) => {
                      if (!injected) {
                        injected = true;
                        await inject();
                      }
                      return whereBuilder.returning(...args);
                    },
                  };
                },
              };
            },
          };
        };
      },
    });
  }

  it.each(["later work", "other holder", "process identity", "prior request", "clean"])(
    "checks the replacement at the claim itself: %s", async change => {
      const seeded = await seedWarmRetainedLease();
      const { sourceRunId, currentRunId, targetProviderLeaseId } = seeded;
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - MINUTE) }).where(eq(heartbeatRuns.id, sourceRunId));
      const [source] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
      const receipt = remoteTerminationReceipt(source!, { state: "stopped", providerLeaseId: source!.providerLeaseId });
      await db.update(environmentLeases).set({ status: "pending_cleanup", releasedAt: new Date(), metadata: {
        ...source!.metadata, remoteExecutionTermination: receipt,
        replaceBeforeReuse: { schema: "paperclip.replace-before-reuse.v1", runId: sourceRunId, predecessorRunId: null },
      } }).where(eq(environmentLeases.id, seeded.leaseId));
      const request = { companyId, agentId, runId: currentRunId, eventType: PROCESS_START_REQUESTED, stream: "system" };
      await db.insert(heartbeatRunEvents).values({ ...request, seq: 2 });
      let reached = false;
      const racingDb = beforeFirstClaim(async () => {
        reached = true;
        if (change === "later work") await db.insert(heartbeatRunEvents).values({ ...request, runId: sourceRunId, seq: 1, eventType: "turn.started" });
        if (change === "other holder") await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: sourceRunId,
          providerLeaseId: targetProviderLeaseId, status: "active" });
        if (change === "process identity") await db.update(heartbeatRuns).set({ processPid: 321 }).where(eq(heartbeatRuns.id, currentRunId));
        if (change === "prior request") await db.insert(heartbeatRunEvents).values({ ...request, seq: 1 });
      });
      expect(await authorize(seeded, racingDb, 2)).toBe(change === "clean");
      expect(reached).toBe(true);
      const [after] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
      expect(Boolean(after!.metadata?.reusableSandboxLeaseSuperseded)).toBe(change === "clean");
    });

  it("retries once and succeeds when stop-only cleanup settles pending_cleanup -> released between the source read and supersede CAS", async () => {
    const seeded = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    const [pending] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    const attemptId = pending!.metadata!.pendingCleanupAttemptId as string;
    const racingDb = beforeFirstClaim(async () => {
      await settleStopOnlyCleanup(db, pending!, {
        attemptId,
        receipt: { providerLeaseId: seeded.sourceProviderLeaseId, state: "stopped", confirmedAt: new Date().toISOString() },
      });
    });
    await expect(authorize(seeded, racingDb)).resolves.toBe(true);

    const [superseded] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    expect(superseded?.status).toBe("released");
    expect(superseded?.metadata?.reusableSandboxLease).toBeUndefined();
    expect(superseded?.metadata?.reusableSandboxLeaseSuperseded).toMatchObject({
      reason: "harness_backup_restored_elsewhere",
      supersededByRunId: seeded.currentRunId,
      supersededByProviderLeaseId: seeded.targetProviderLeaseId,
    });
  });

  it("authorizes a pending_cleanup lease waiting for retained-orphan destruction (workspaceRecoveryCleanup)", async () => {
    const seeded = await seedWarmRetainedLease();
    await db.update(environmentLeases).set({
      status: "pending_cleanup",
      cleanupStatus: "failed",
      failureReason: "retained_orphan_sandbox_released",
      metadata: {
        ...(await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId)))[0]!.metadata,
        workspaceRecoveryCleanup: {
          runId: seeded.sourceRunId,
          stopReceipt: { state: "stopped", providerLeaseId: seeded.sourceProviderLeaseId },
        },
        pendingCleanupInFlight: false,
      },
    }).where(eq(environmentLeases.id, seeded.leaseId));

    await expect(authorize(seeded)).resolves.toBe(true);
  });

  it("refuses a pending_cleanup lease when a workspace export resume is pending or provider work happened later", async () => {
    const exportPending = await seedWarmRetainedLease();
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, exportPending.leaseId));
    await db.update(environmentLeases).set({
      status: "pending_cleanup",
      metadata: {
        ...row!.metadata,
        nativeWorkspaceExportResume: {
          schema: "paperclip.native-workspace-export-resume.v1",
          companyId,
          runId: exportPending.sourceRunId,
          leaseId: exportPending.leaseId,
          provider: "daytona",
          providerLeaseId: exportPending.sourceProviderLeaseId,
          pluginId: "daytona-plugin",
          requestId: randomUUID(),
        },
      },
    }).where(eq(environmentLeases.id, exportPending.leaseId));
    await expect(authorize(exportPending)).resolves.toBe(false);
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, exportPending.currentRunId));

    const withLaterWork = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    await db.insert(heartbeatRunEvents).values({
      companyId,
      agentId,
      runId: withLaterWork.sourceRunId,
      seq: 1,
      eventType: "turn.started",
      stream: "system",
      createdAt: new Date(Date.parse(withLaterWork.completedAt) + 5_000),
    });
    await expect(authorize(withLaterWork)).resolves.toBe(false);

    const activeRun = await seedWarmRetainedLease({ runStatus: "running" });
    const [activeLease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, activeRun.leaseId));
    expect(await prepareSupersededWarmSandboxStop(db, activeLease!, { warmWindowExpired: true })).not.toBeNull();
    await expect(authorize(activeRun)).resolves.toBe(false);
  });

  it("rejects a second concurrent backup restore when a competitor commits between read and supersede CAS", async () => {
    const seeded = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });
    const competitorRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: competitorRunId,
      companyId,
      agentId,
      issueId,
      invocationSource: "automation",
      status: "running",
      nextEventSeq: 1,
    });

    let competitorRan = false;
    const racingDb = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop !== "update") return Reflect.get(target, prop, receiver);
        return (table: unknown) => {
          const builder = target.update(table as Parameters<typeof db.update>[0]);
          if (table !== environmentLeases || competitorRan) return builder;
          return {
            set: (values: Parameters<typeof builder.set>[0]) => {
              const setBuilder = builder.set(values);
              return {
                where: (condition: Parameters<typeof setBuilder.where>[0]) => {
                  const whereBuilder = setBuilder.where(condition);
                  return {
                    returning: async (...args: Parameters<typeof whereBuilder.returning>) => {
                      if (!competitorRan) {
                        competitorRan = true;
                        await expect(authorize({
                          ...seeded,
                          currentRunId: competitorRunId,
                          targetProviderLeaseId: `sandbox-competitor-${randomUUID()}`,
                        })).resolves.toBe(true);
                      }
                      return whereBuilder.returning(...args);
                    },
                  };
                },
              };
            },
          };
        };
      },
    });

    await expect(authorize(seeded, racingDb)).resolves.toBe(false);
    expect(competitorRan).toBe(true);

    const [superseded] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
    expect(superseded?.metadata?.reusableSandboxLeaseSuperseded).toMatchObject({
      reason: "harness_backup_restored_elsewhere",
      supersededByRunId: competitorRunId,
    });
  });

  it("allows a later run to retry backup restore if the claiming run failed before stamping its target lease, and blocks retry once stamped", async () => {
    const seeded = await seedWarmRetainedLease();
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });

    // Run 1 authorizes restore (claiming source lease) then fails before stamping its target lease.
    await expect(authorize(seeded)).resolves.toBe(true);
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, seeded.currentRunId));

    // A later run must be able to re-authorize from the intact source backup.
    const retryRunId = randomUUID();
    const retryTargetProviderLeaseId = `sandbox-retry-${randomUUID()}`;
    await db.insert(heartbeatRuns).values({
      id: retryRunId,
      companyId,
      agentId,
      issueId,
      invocationSource: "automation",
      status: "running",
      nextEventSeq: 1,
    });
    await expect(authorize({
      ...seeded,
      currentRunId: retryRunId,
      targetProviderLeaseId: retryTargetProviderLeaseId,
    })).resolves.toBe(true);

    // Once the target lease has stamped nativeHarnessBackup, the source backup is retired for any further run.
    await db.insert(environmentLeases).values({
      id: randomUUID(),
      companyId,
      environmentId,
      issueId,
      heartbeatRunId: retryRunId,
      status: "active",
      leasePolicy: "reuse_by_environment",
      provider: "daytona",
      providerLeaseId: retryTargetProviderLeaseId,
      metadata: {
        nativeHarnessBackup: {
          schema: "paperclip.native-harness-backup-stamp.v2",
          normalizedSessionId: seeded.normalizedSessionId,
          runnerInstanceId: seeded.runnerInstanceId,
          sessionScopeSha256: "a".repeat(64),
          sourceProviderLeaseId: seeded.sourceProviderLeaseId,
          authorizedProviderLeaseId: retryTargetProviderLeaseId,
          manifestSha256: seeded.manifestSha256,
          completedAt: seeded.completedAt,
        },
      },
    });
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, retryRunId));

    const thirdRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: thirdRunId,
      companyId,
      agentId,
      issueId,
      invocationSource: "automation",
      status: "running",
      nextEventSeq: 1,
    });
    await expect(authorize({
      ...seeded,
      currentRunId: thirdRunId,
      targetProviderLeaseId: `sandbox-third-${randomUUID()}`,
    })).resolves.toBe(false);
  });
});
