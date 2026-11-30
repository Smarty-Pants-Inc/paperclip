import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { cp, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases, environments, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, plugins } from "@paperclipai/db";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { logger } from "../../middleware/logger.js";
import { createReusableLeaseHandoff } from "../environment-lease-handoff.js";
import { environmentService } from "../environments.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { heartbeatService } from "../heartbeat.js";
import { issueRoutes } from "../../routes/issues.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { buildNativeHarnessBackupManifest, createRunnerdBackend, nativeControllerMigrationDescriptor, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { verifyNativeHarnessBackupStamp, type NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import * as executionDriver from "./native-runner-execution-driver.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { DurablePrpControlPlane, executeNativeSession, QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION, type NativeExecutionInputV10, type NativeSession, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";

// Only the external Runner/model transport is controlled. Source selection,
// checkpoint publication/stamps, routes, lease acquisition and SQL stay real.
const roadTransport = vi.hoisted(() => ({ factory: undefined as (() => unknown) | undefined,
  options: {} as { prepareExternalRunnerState?: () => Promise<void> }, freshCalls: 0,
  restoreFailure: null as string | null, recoverFailuresRemaining: 0,
  resume: undefined as ((snapshot: PersistedNativeSession) => Promise<NativeSession>) | undefined }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>(),
  createNativeSessionBackend: (_execution: unknown, options: { codexTransportFactory?: () => unknown }) => {
    roadTransport.factory = options.codexTransportFactory;
    return {
      descriptor: async () => ({ kind: "runner", name: "Controlled external provider", version: "fixture",
        runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" },
        capabilities: { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true } }),
      recoverSession: async (snapshot: PersistedNativeSession) => {
        options.codexTransportFactory!();
        // One transient refusal reaches openReplacementSession BEFORE a restore.
        // Its guard must resume the restored conversation, never fresh-open it.
        if (roadTransport.recoverFailuresRemaining-- > 0)
          return { recovered: false, reason: "BUG101_TRANSIENT_RECOVERY_FAILURE_BEFORE_RESTORE" };
        try { await roadTransport.options.prepareExternalRunnerState!(); }
        catch (error) { roadTransport.restoreFailure = String(error); return { recovered: false, reason: String(error) }; }
        return { recovered: true, session: await roadTransport.resume!(snapshot) };
      },
      openSession: async () => { roadTransport.freshCalls++; throw new Error("BUG101_NEW_CONVERSATION_ATTEMPT"); },
    };
  },
  createRunnerdCodexTransport: (options: typeof roadTransport.options) => { roadTransport.options = options; return { transport: {} }; },
}));

vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  // No listener: the controlled transport never calls the runtime API.
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:1",
}));

const describeDb = recoveryPostgresSupport.supported ? describe : describe.skip;

describeDb("retired native backup source authority", () => {
  let database: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startRecoveryPostgres("retired-backup-source");
    db = createDb(database.connectionString);
  }, 120_000);
  afterAll(async () => { await database?.cleanup(); });

  const manifestSha256 = `sha256:${"b".repeat(64)}`;
  let lastSourceLeaseId = "";
  const completedAt = new Date("2026-11-05T05:02:50.000Z");

  async function fixture(options: { termination?: "destroyed" | "stopped" | null; status?: string; stampSha?: string;
    failureReason?: string; unfinishedSourceRun?: boolean;
    providerEventAt?: Date; secondLease?: boolean; handoffs?: number;
    handoffFault?: "missing_receipt" | "changed_receipt" | "active_predecessor" | "missing_predecessor";
    restoreHold?: "settled" | "no_marker" | "foreign_marker" | "reusable_policy" | "no_stop_receipt" | "dirty_writer";
    idleWarm?: "retained" | "released" | "run_active" | "export_pending" | "same_target" | "cleanup_in_flight" } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    const sourceRunId = randomUUID(), currentRunId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Retired source", issuePrefix: `R${companyId.slice(0, 5)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Codie", adapterType: "paperclip_runner" });
    for (const id of [sourceRunId, currentRunId]) await db.insert(heartbeatRuns).values({ id, companyId, agentId,
      status: id === sourceRunId ? "succeeded" : "running", runtimeMode: "native", nativeSessionId: sessionId,
      invocationSource: "assignment", triggerDetail: "system" });
    const lease = (id: string) => ({ id, companyId, heartbeatRunId: sourceRunId, provider: "daytona", providerLeaseId,
      status: options.status ?? "expired", failureReason: options.failureReason, cleanupStatus: "success", releasedAt: new Date(),
      metadata: {
        nativeHarnessBackup: { schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId: sessionId, runnerInstanceId,
          sessionScopeSha256: "a".repeat(64), sourceProviderLeaseId: providerLeaseId, authorizedProviderLeaseId: providerLeaseId,
          manifestSha256: options.stampSha ?? manifestSha256, completedAt: completedAt.toISOString() },
        ...(options.termination === null ? {} : { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId,
          runId: sourceRunId, leaseId: id, provider: "daytona", providerLeaseId, state: options.termination ?? "destroyed",
          confirmedAt: new Date().toISOString() } }),
      } });
    const sourceLease: ReturnType<typeof lease> & Partial<typeof environmentLeases.$inferInsert> = lease(leaseId);
    if (options.restoreHold) {
      // The exact row an older release left after a restore hold settled:
      // released, retain_on_failure, stop-and-retain receipt, hold marker.
      const hold = options.restoreHold, pluginId = randomUUID();
      const termination = sourceLease.metadata.remoteExecutionTermination!;
      Object.assign(sourceLease, { status: "released", leasePolicy: hold === "reusable_policy" ? "reuse_by_environment" : "retain_on_failure",
        acquiredAt: new Date(Date.now() - 60_000), releasedAt: new Date(Date.now() + 1_000) });
      sourceLease.metadata = { ...sourceLease.metadata, pluginId,
        ...(hold === "no_marker" ? {} : { workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1",
          runId: hold === "foreign_marker" ? randomUUID() : sourceRunId } }),
        ...(hold === "no_stop_receipt" ? {} : { sandboxStopAndRetainReceipt: { schema: "paperclip.sandbox-stop-and-retain-receipt.v1",
          requestId: randomUUID(), companyId, runId: sourceRunId, leaseId, provider: "daytona", providerLeaseId, pluginId,
          method: "environmentStopLease", confirmedAt: termination.confirmedAt } }) };
      if (hold === "dirty_writer") await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceSync: {
        schema: "paperclip.native-workspace-sync/v3", state: "prepared", leaseId, providerLeaseId, workspaceId: randomUUID(),
        remoteCwd: "/work", resourceDisposition: "keep_running", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
        finalHostSha256: null } } }).where(eq(heartbeatRuns.id, sourceRunId));
    }
    if (options.idleWarm) {
      // The staging row: the previous run succeeded and kept its warm sandbox
      // running for reuse. No termination receipt, no hold, reuse scope intact.
      const idle = options.idleWarm;
      Object.assign(sourceLease, { status: idle === "released" ? "released" : "retained", leasePolicy: "reuse_by_environment",
        releasedAt: idle === "released" ? new Date() : null });
      const { remoteExecutionTermination: _termination, ...metadata } = sourceLease.metadata;
      sourceLease.metadata = { ...metadata, sandboxState: "started", reusableSandboxLease: { version: 1, provider: "daytona" },
        ...(idle === "cleanup_in_flight" ? { pendingCleanupInFlight: true } : {}) } as typeof sourceLease.metadata;
      if (idle === "run_active") await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, sourceRunId));
      if (idle === "export_pending") await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceSync: {
        schema: "paperclip.native-workspace-sync/v3", state: "prepared", leaseId, providerLeaseId, workspaceId: randomUUID(),
        remoteCwd: "/work", resourceDisposition: "keep_running", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
        finalHostSha256: null } } }).where(eq(heartbeatRuns.id, sourceRunId));
    }
    lastSourceLeaseId = leaseId;
    if (options.unfinishedSourceRun) await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, sourceRunId));
    if (options.handoffs) {
      const environmentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
      await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Retained session" });
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
        mode: "shared_workspace", strategyType: "project_primary", name: "Retained workspace" });
      const history: Array<typeof environmentLeases.$inferInsert> = [];
      for (let index = 0; index <= options.handoffs; index++) {
        const ownerRunId = index === options.handoffs ? sourceRunId : randomUUID();
        if (ownerRunId !== sourceRunId) await db.insert(heartbeatRuns).values({ id: ownerRunId, companyId, agentId,
          status: "succeeded", runtimeMode: "native", nativeSessionId: sessionId,
          invocationSource: "assignment", triggerDetail: "system" });
        const acquiredAt = new Date(completedAt.getTime() - (options.handoffs - index + 1) * 60_000);
        const row = { ...sourceLease, id: index === options.handoffs ? leaseId : randomUUID(),
          heartbeatRunId: ownerRunId, environmentId, issueId, executionWorkspaceId: workspaceId, acquiredAt,
          leasePolicy: "reuse_by_environment", metadata: { ...sourceLease.metadata, agentId },
          // Only the tip carries a settled restore hold; its predecessors retired by handoff.
          ...(options.restoreHold ? index === options.handoffs ? { leasePolicy: sourceLease.leasePolicy } : { status: "expired" } : {}) };
        if (index < options.handoffs) {
          const { nativeHarnessBackup: _backup, remoteExecutionTermination: _termination, ...metadata } = row.metadata;
          history.push({ ...row, metadata });
        } else history.push(row);
      }
      for (let index = 1; index < history.length; index++) {
        const previous = history[index - 1]!, current = history[index]!;
        const handoff = createReusableLeaseHandoff(previous as typeof environmentLeases.$inferSelect,
          current as typeof environmentLeases.$inferSelect);
        previous.releasedAt = current.acquiredAt;
        previous.metadata = { ...previous.metadata, reusableLeaseSuccessor: handoff };
        current.metadata = { ...current.metadata, reusableLeasePredecessor: handoff };
      }
      if (options.handoffFault === "missing_receipt") delete history[0]!.metadata!.reusableLeaseSuccessor;
      if (options.handoffFault === "changed_receipt") history[0]!.metadata!.reusableLeaseSuccessor = {
        ...(history[0]!.metadata!.reusableLeaseSuccessor as Record<string, unknown>), successorRunId: randomUUID() };
      if (options.handoffFault === "active_predecessor") history[0]!.status = "active";
      if (options.handoffFault === "missing_predecessor") history.shift();
      await db.insert(environmentLeases).values(history);
    } else await db.insert(environmentLeases).values(sourceLease);
    if (options.secondLease) await db.insert(environmentLeases).values(lease(randomUUID()));
    // The backup turn's own provider events precede the checkpoint.
    await db.insert(heartbeatRunEvents).values({ companyId, runId: sourceRunId, agentId, seq: 1, eventType: "turn.started",
      createdAt: new Date(completedAt.getTime() - 60_000) });
    if (options.providerEventAt) await db.insert(heartbeatRunEvents).values({ companyId, runId: currentRunId === sourceRunId
      ? sourceRunId : (await db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", runtimeMode: "native",
        nativeSessionId: sessionId, invocationSource: "automation", triggerDetail: "system" }).returning())[0]!.id,
      agentId, seq: 1, eventType: "session.resumed", createdAt: options.providerEventAt });
    return retiredSourceAuthorizesNativeBackupRestore(db, { companyId, currentRunId, normalizedSessionId: sessionId,
      manifest: { sourceProviderLeaseId: providerLeaseId, runnerInstanceId, normalizedSessionId: sessionId }, manifestSha256,
      targetProviderLeaseId: options.idleWarm === "same_target" ? providerLeaseId : randomUUID() });
  }

  it("authorizes a destroyed source lease whose stamp names the backup", async () => {
    await expect(fixture()).resolves.toBe(true);
  });

  it.each([1, 3])("authorizes a destroyed allocation after %i verified warm lease handoffs", async (handoffs) => {
    await expect(fixture({ handoffs })).resolves.toBe(true);
  });

  it.each(["missing_receipt", "changed_receipt", "active_predecessor", "missing_predecessor"] as const)(
    "fails closed for a warm lease chain with %s", async (handoffFault) => {
      await expect(fixture({ handoffs: 2, handoffFault })).resolves.toBe(false);
    });

  it.each([
    ["an unrelated owner", { secondLease: true }],
    ["a stopped source", { termination: "stopped" as const }],
    ["another checkpoint", { stampSha: `sha256:${"c".repeat(64)}` }],
    ["later provider work", { providerEventAt: new Date(completedAt.getTime() + 60_000) }],
  ])("keeps the backup restore held after warm handoffs with %s", async (_label, options) => {
    await expect(fixture({ handoffs: 2, ...options })).resolves.toBe(false);
  });

  it.each([
    ["the provider only stopped the source", { termination: "stopped" as const }],
    ["no termination receipt exists", { termination: null }],
    ["the source lease is still reusable", { status: "released" }],
    ["the stamp names another checkpoint", { stampSha: `sha256:${"c".repeat(64)}` }],
    ["provider work followed the checkpoint", { providerEventAt: new Date(completedAt.getTime() + 60_000) }],
    ["one allocation maps to two host leases", { secondLease: true }],
  ])("fails closed when %s", async (_label, options) => {
    await expect(fixture(options)).resolves.toBe(false);
  });

  // Regression, old-saved/new-resumed: an older release stopped a warm sandbox
  // under a restore hold, moved it to retain_on_failure, and never returned it
  // to reuse. Nothing can select it again, so its backup is the newest state.
  it.each([0, 2])("authorizes the backup of a settled restore hold after %i warm handoffs", async (handoffs) => {
    await expect(fixture({ termination: "stopped", restoreHold: "settled", handoffs })).resolves.toBe(true);
  });

  it.each([
    ["the hold marker is missing", { restoreHold: "no_marker" as const }],
    ["the hold marker names another run", { restoreHold: "foreign_marker" as const }],
    ["the stopped lease is still reusable", { restoreHold: "reusable_policy" as const }],
    ["no stop-and-retain receipt exists", { restoreHold: "no_stop_receipt" as const }],
    ["an unsaved writer is still bound to it", { restoreHold: "dirty_writer" as const }],
    ["the stamp names another checkpoint", { restoreHold: "settled" as const, stampSha: `sha256:${"c".repeat(64)}` }],
    ["provider work followed the checkpoint", { restoreHold: "settled" as const, providerEventAt: new Date(completedAt.getTime() + 60_000) }],
    ["one allocation maps to two host leases", { restoreHold: "settled" as const, secondLease: true }],
  ])("keeps a restore-hold backup held when %s", async (_label, options) => {
    await expect(fixture({ termination: "stopped", ...options })).resolves.toBe(false);
  });

  // Regression: reuse skipped the previous run's warm sandbox
  // while its workspace export was saving, so the next run got a created lease.
  // Once the export settled, that sandbox was idle and held exactly the backup.
  it.each(["retained", "released"] as const)("authorizes an idle %s warm source and claims it as superseded", async (idleWarm) => {
    await expect(fixture({ idleWarm })).resolves.toBe(true);
    const [source] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lastSourceLeaseId));
    // Reuse never resumes the source with the older state again; the next
    // acquisition treats it as obsolete and destroys it.
    expect(source!.status).toBe(idleWarm);
    expect(source!.metadata).not.toHaveProperty("reusableSandboxLease");
    expect(source!.metadata?.reusableSandboxLeaseSuperseded).toMatchObject({
      schema: "paperclip.reusable-sandbox-lease-superseded.v1", reusableSandboxLease: { version: 1, provider: "daytona" } });
  });

  it("refuses a reuse handoff of a source superseded while its provider resume was pending", async () => {
    // An acquisition selected the warm source and resumed it at the provider.
    // Before it records the handoff, this run claims the source and restores
    // its backup elsewhere. The handoff then competes on the same row and loses.
    await expect(fixture({ idleWarm: "retained" })).resolves.toBe(true);
    const [source] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lastSourceLeaseId));
    const environmentId = randomUUID(), runId = randomUUID(), agentId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
    await db.insert(agents).values({ id: agentId, companyId: source!.companyId, name: "Other", adapterType: "paperclip_runner" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: source!.companyId, agentId, status: "running",
      runtimeMode: "native", invocationSource: "assignment", triggerDetail: "system" });
    const issueId = randomUUID(), workspaceId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: source!.companyId, title: "Warm source" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: source!.companyId, sourceIssueId: issueId,
      mode: "shared_workspace", strategyType: "project_primary", name: "Warm workspace" });
    await db.update(environmentLeases).set({ environmentId, executionWorkspaceId: workspaceId, issueId })
      .where(eq(environmentLeases.id, source!.id));
    await expect(environmentService(db).acquireLease({ companyId: source!.companyId, environmentId,
      executionWorkspaceId: workspaceId, issueId, heartbeatRunId: runId, leasePolicy: "reuse_by_environment",
      provider: "daytona", providerLeaseId: source!.providerLeaseId, metadata: { agentId },
      replacesReusableLeaseId: source!.id })).rejects.toThrow("ownership changed");
    const [after] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, source!.id));
    expect(after!.status).toBe("retained");
  });

  it.each([
    ["its run is still running", { idleWarm: "run_active" as const }],
    ["its workspace export is still pending", { idleWarm: "export_pending" as const }],
    ["its cleanup is in flight", { idleWarm: "cleanup_in_flight" as const }],
    ["the backup would restore into its own allocation", { idleWarm: "same_target" as const }],
    ["the stamp names another checkpoint", { idleWarm: "retained" as const, stampSha: `sha256:${"c".repeat(64)}` }],
    ["provider work followed the checkpoint", { idleWarm: "retained" as const, providerEventAt: new Date(completedAt.getTime() + 60_000) }],
    ["one allocation maps to two host leases", { idleWarm: "retained" as const, secondLease: true }],
  ])("keeps an idle warm source's backup held when %s", async (_label, options) => {
    await expect(fixture(options)).resolves.toBe(false);
    const [source] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lastSourceLeaseId));
    expect(source!.metadata).toHaveProperty("reusableSandboxLease");
  });

  // BUGS-101: stopped terminal sources use the existing stamp, ownership and
  // no-later-provider-work proofs; a terminal reason never authorizes destruction.
  it.each(["issue_terminal_done", "issue_terminal_cancelled", "lease_fingerprint_mismatch", "lease_expired"])(
    "authorizes an obsolete stopped source for %s", async failureReason => {
      await expect(fixture({ failureReason, termination: "stopped" })).resolves.toBe(true);
    });

  it.each(["issue_terminal_done", "issue_terminal_cancelled"])(
    "does not authorize a destroyed terminal source for %s", async failureReason => {
      await expect(fixture({ failureReason, termination: "destroyed" })).resolves.toBe(false);
    });

  it.each(["issue_terminal_done", "issue_terminal_cancelled", "lease_fingerprint_mismatch", "lease_expired"].flatMap(failureReason => [
    { failureReason, fault: "older save", providerEventAt: new Date(completedAt.getTime() + 60_000) },
    { failureReason, fault: "foreign stamp", stampSha: `sha256:${"c".repeat(64)}` },
    { failureReason, fault: "unfinished owner", unfinishedSourceRun: true },
    { failureReason, fault: "missing receipt", termination: null },
    { failureReason, fault: "ambiguous allocation", secondLease: true },
  ]))("refuses $failureReason with $fault", async ({ fault: _fault, ...options }) => {
    await expect(fixture({ termination: "stopped", ...options })).resolves.toBe(false);
  });

  it("keeps a stopped source with an unrelated reason refused", async () => {
    await expect(fixture({ failureReason: "unrelated_cleanup", termination: "stopped" })).resolves.toBe(false);
  });

  it("ignores provider work that finished before the checkpoint", async () => {
    await expect(fixture({ providerEventAt: new Date(completedAt.getTime() - 1_000) })).resolves.toBe(true);
  });

  // Invoke the actual Express route stack without binding an HTTP listener.
  // This keeps this test a no-server cell while retaining its validation/auth.
  async function route(router: ReturnType<typeof issueRoutes>, method: "post" | "patch", path: string,
    issueId: string, userId: string, body: Record<string, unknown>) {
    const layer = router.stack.find(layer => layer.route?.path === path && (layer.route as unknown as { methods: Record<string, boolean> }).methods[method]);
    if (!layer?.route) throw new Error(`route not found: ${method} ${path}`);
    return new Promise<{ status: number; body: unknown }>((resolve, reject) => {
      const req = { params: { id: issueId }, body, query: {}, headers: {}, method: method.toUpperCase(),
        path: path.replace(":id", issueId), actor: { type: "board", userId, source: "local_implicit" }, get: () => undefined };
      const res = { statusCode: 200, status(code: number) { this.statusCode = code; return this; },
        json(value: unknown) { resolve({ status: this.statusCode, body: value }); return this; },
        setHeader() {}, set() { return this; } };
      let index = 0;
      const next = (error?: unknown) => {
        if (error) return reject(error);
        const handler = layer.route!.stack[index++];
        if (!handler) return reject(new Error("route ended without a response"));
        try { Promise.resolve(handler.handle(req as never, res as never, next)).catch(reject); }
        catch (error) { reject(error); }
      };
      next();
    });
  }

  const roadCells = [
    { name: "per_turn_done", mode: "per_turn", reason: "issue_terminal_done", receipt: "stopped", later: false, restores: true },
    { name: "restore_succeeds_in_replacement_guard", mode: "per_turn", reason: "issue_terminal_done", receipt: "stopped", later: false, restores: true },
    { name: "per_turn_cancelled", mode: "per_turn", reason: "issue_terminal_cancelled", receipt: "stopped", later: false, restores: true },
    { name: "warm_older_save", mode: "warm", reason: "issue_terminal_done", receipt: "stopped", later: true, restores: false },
    { name: "warm_cancelled_older_save", mode: "warm", reason: "issue_terminal_cancelled", receipt: "stopped", later: true, restores: false },
    { name: "done_destroyed", mode: "per_turn", reason: "issue_terminal_done", receipt: "destroyed", later: false, restores: false },
    { name: "cancelled_destroyed", mode: "per_turn", reason: "issue_terminal_cancelled", receipt: "destroyed", later: false, restores: false },
    { name: "fingerprint_control", mode: "per_turn", reason: "lease_fingerprint_mismatch", receipt: "stopped", later: false, restores: true },
    { name: "expired_control", mode: "per_turn", reason: "lease_expired", receipt: "stopped", later: false, restores: true },
    { name: "unlisted_control", mode: "per_turn", reason: "pending_cleanup_retry", receipt: "stopped", later: false, restores: false },
    // Never-OK N3: a lost-box replacement must not rewind a saved conversation.
    ...(["not_found", "expired", "identity_mismatch"] as const).flatMap(reason => [
      { name: `road1_${reason}_current`, mode: "warm", reason, receipt: "destroyed", later: false, restores: true },
      { name: `road1_${reason}_behind`, mode: "warm", reason, receipt: "destroyed", later: true, restores: false },
    ] as const),
    { name: "road1_per_turn_current", mode: "per_turn", reason: "not_found", receipt: "destroyed", later: false, restores: true },
    { name: "road1_previous_current", mode: "warm", reason: "not_found", receipt: "destroyed", later: false, restores: true },
    { name: "road2_current", mode: "warm", reason: "resume_failed", receipt: "destroyed", later: false, restores: true },
    { name: "road2_behind", mode: "warm", reason: "resume_failed", receipt: "destroyed", later: true, restores: false },
    { name: "road2_event_before_retirement", mode: "warm", reason: "resume_failed", receipt: "destroyed", later: false, restores: false },
    { name: "hq_pi_road1_shorter_save", mode: "warm", reason: "not_found", receipt: "destroyed", later: true, restores: false },
    { name: "hq_pi_road2_shorter_save", mode: "warm", reason: "resume_failed", receipt: "destroyed", later: true, restores: false },
    { name: "hq_pi_plain_resume_unchanged", mode: "warm", reason: "resume_ok", receipt: "destroyed", later: true, restores: false },
    // The pre-destroy proof cannot replace the executor's last pre-copy check.
    { name: "road1_current_run_event_before_copy", mode: "warm", reason: "not_found", receipt: "destroyed", later: false, restores: false },
  ] as const;

  it.each(roadCells)("BUGS-101 real-row road: $name", async cell => {
    roadTransport.freshCalls = 0;
    roadTransport.restoreFailure = null;
    roadTransport.recoverFailuresRemaining = cell.name === "restore_succeeds_in_replacement_guard" ? 1 : 0;
    roadTransport.resume = undefined;
    const root = await mkdtemp(join(tmpdir(), "bug101-road-"));
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "controller"));
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
    const sourceRunId = randomUUID(), currentRunId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    const pluginId = randomUUID(), environmentId = randomUUID(), userId = randomUUID();
    const provider = `bug101-${pluginId}`, pluginKey = `test.${provider}`;
    const heartbeat = heartbeatService(db);
    const hold = heartbeat.startTaskDrain({ ttlMs: 120_000 });
    const driverFactory = executionDriver.createNativeRunnerExecutionDriver;
    const road2 = cell.reason === "resume_failed";
    const replacementRoad = road2 || ["not_found", "expired", "identity_mismatch"].includes(cell.reason);
    const lateBeforeCopy = cell.name === "road1_current_run_event_before_copy";
    const lateDuringAcquire = cell.name === "road2_event_before_retirement";
    const piShape = cell.name.startsWith("hq_pi_");
    const piPlainResume = cell.name === "hq_pi_plain_resume_unchanged";
    const warnings = vi.spyOn(logger, "warn");
    const rewindReason = piShape ? "runner_harness_backup_session_mismatch" : "runner_harness_backup_rewind_refused";
    let destroyCalls = 0;
    let checkpoint: executionDriver.NativeRunnerExecutionDriverInput["checkpoint"];
    const capture = vi.spyOn(executionDriver, "createNativeRunnerExecutionDriver").mockImplementation(input => {
      if (input.checkpoint) checkpoint = input.checkpoint;
      return driverFactory(input);
    });
    try {
      await db.insert(companies).values({ id: companyId, name: "BUGS-101 continuation road", issuePrefix: `B${companyId.slice(0, 5)}` });
      await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
      await db.insert(agents).values({ id: agentId, companyId, name: "Continuation worker", adapterType: "paperclip_runner", status: "idle",
        runtimeConfig: { heartbeat: { enabled: false } } });
      await db.insert(issues).values({ id: issueId, companyId, title: "Remember the answered turn", status: "in_progress", assigneeAgentId: agentId });
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
        mode: "shared_workspace", strategyType: "project_primary", name: "BUGS-101 workspace" });
      await db.insert(environments).values({ id: environmentId, name: provider, driver: "sandbox",
        config: { provider, reuseLease: true, runnerLifecycleMode: cell.mode } });
      await db.insert(plugins).values({ id: pluginId, pluginKey, packageName: `@test/${provider}`, version: "1.0.0", apiVersion: 1,
        categories: ["automation"], status: "ready", manifestJson: { id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: provider,
          description: "Controlled sandbox boundary", author: "Paperclip", categories: ["automation"], capabilities: ["environment.drivers.register"],
          entrypoints: { worker: "dist/worker.js" }, environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: provider,
            supportsReusableLeases: true, configSchema: { type: "object" } }] } });
      await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
        runtimeMode: "native", nativeSessionId: sessionId, runnerInstanceId });
      let box = 0;
      const worker = { isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentAcquireLease", "environmentResumeLease",
        "environmentStopLease", "environmentDestroyLease", "environmentReleaseLease"] }),
        async call(_plugin: string, method: string, input: { providerLeaseId?: string }) {
          if (method === "environmentAcquireLease") {
            if (box === 1 && lateDuringAcquire) {
              const [event] = await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: currentRunId, seq: 1,
                eventType: "provider.event", createdAt: new Date(Date.parse(stamp.completedAt) + 1), payload: { answer: "Newer work while creating the replacement" } })
                .returning({ id: heartbeatRunEvents.id });
              laterEventId = event!.id;
              await writeFile(join(sourceSession, "filesystem/codex-home/conversation.json"), JSON.stringify({ ...conversation,
                turns: [...conversation.turns, { user: "And the next turn?", assistant: "Newer work while creating the replacement" }] }));
            }
            const remoteCwd = join(root, `box-${++box}`); await mkdir(remoteCwd, { recursive: true });
            return { providerLeaseId: `box-${box}`, metadata: { remoteCwd, reuseLease: true, provider } };
          }
          if (method === "environmentResumeLease") {
            if (piPlainResume) return { providerLeaseId: input.providerLeaseId, metadata: { remoteCwd: join(root, "box-1"), reuseLease: true, provider } };
            if (road2) throw new Error("controlled provider resume refusal");
            if (!replacementRoad) throw new Error("expired source must never be resumed");
            return { providerLeaseId: null, metadata: cell.reason === "identity_mismatch"
              ? { workspaceSentinel: { result: "mismatch" } } : cell.reason === "not_found" ? { expired: true } : {} };
          }
          if (method === "environmentDestroyLease") destroyCalls++;
          return { providerLeaseId: input.providerLeaseId, state: method === "environmentDestroyLease" ? cell.receipt : "stopped" };
        } } as unknown as PluginWorkerManager;
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });
      const environment = (await environmentService(db).getById(environmentId))!;
      const acquire = (heartbeatRunId: string) => runtime.acquireRunLease({ companyId, environment, issueId, agentId, heartbeatRunId,
        persistedExecutionWorkspace: { id: workspaceId, mode: "shared_workspace" }, adapterType: "paperclip_runner" });
      const source = (await acquire(sourceRunId)).lease;
      const completion = await ensureNativeCompletionContract({ db, companyId, actorId: userId,
        issue: { id: issueId, title: "Remember the answered turn", description: "Remember amber-101." } });
      const execution: NativeExecutionInputV10 = { schema: "paperclip.native-execution-input.v10",
        provider: piShape ? { kind: "pi_rpc", model: "fixture/pi", sessionContinuity: "continuous" } : { kind: "codex", model: null, approvalPolicy: "never" },
        executionMode: "default", planningContext: null, runtimeContext: nativeRuntimeContextFixture(), homeMode: "isolated",
        binding: { companyId, agentId, issueId, runId: sourceRunId, executionWorkspaceId: workspaceId },
        task: { identifier: "BUGS-101", title: "Remember the answered turn", description: null, prompt: "Remember amber-101.", workMode: "standard" },
        workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: sessionId, driverKind: piShape ? "pi_rpc" : "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: cell.mode === "warm" ? { mode: "warm", idleTimeoutMs: 300_000 } : { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: completion.row.id, sha256: completion.row.canonicalSha256,
          schemaVersion: completion.row.schemaVersion, contract: completion.contract },
        credentialBindings: [], interactionResponses: [] };
      if (piShape) {
        // SYNTHETIC session-mismatch input, per the corrected STEER: these
        // are different conversations, not hq evidence of a rewind.
        const shortId = randomUUID(), longId = randomUUID();
        const savedAt = "2026-11-29T14:48:00.000Z", boxEnd = "2026-11-29T17:42:00.000Z";
        const transcript = (id: string, count: number, start: string, end: string) => Array.from({ length: count }, (_, index) => {
          const timestamp = new Date(Date.parse(start) + (Date.parse(end) - Date.parse(start)) * index / (count - 1)).toISOString();
          return JSON.stringify(index === 0 ? { type: "session", version: 3, id, timestamp, cwd: "/workspace" }
            : { type: "message", id: `${id}-${index}`, parentId: index === 1 ? null : `${id}-${index - 1}`, timestamp,
              message: { role: index % 2 ? "user" : "assistant", content: [{ type: "text", text: `Remembered Pi entry ${index}` }], timestamp: Date.parse(timestamp) } });
        }).join("\n") + "\n";
        const shortBytes = transcript(shortId, 26, "2026-11-29T14:45:00.000Z", savedAt);
        const longBytes = transcript(longId, 188, "2026-11-29T13:27:00.000Z", boxEnd);
        const sessionRoot = scopedRunnerdStateRoot(execution), backupRoot = join(sessionRoot, "failover-backups/current");
        const piHome = join("pi-sessions", createHash("sha256").update(sessionId).digest("hex"), "pi-home/agent/sessions");
        const savedFile = join(backupRoot, "runner", piHome, `${shortId}.jsonl`);
        const boxFile = join(String(source.metadata!.remoteCwd), ".paperclip-runtime/paperclip-runner/sessions",
          createHash("sha256").update(sessionId).digest("hex"), "runner", piHome, `${longId}.jsonl`);
        await mkdir(dirname(savedFile), { recursive: true }); await mkdir(dirname(boxFile), { recursive: true });
        await writeFile(savedFile, shortBytes); await writeFile(boxFile, longBytes);
        const saveExecution = { ...execution, session: { ...execution.session, normalizedSessionId: shortId } };
        const manifest = buildNativeHarnessBackupManifest({ backupRoot, execution: saveExecution, runnerInstanceId,
          sourceProviderLeaseId: source.providerLeaseId!, providerSessionIdentity: {
            providerSessionId: shortId, providerBackendSessionId: shortId, providerSessionIdentity: null } });
        manifest.completedAt = savedAt;
        const manifestPath = join(backupRoot, "manifest.json"); await writeFile(manifestPath, JSON.stringify(manifest));
        // Seed persisted input under the real executor's resolved scope. The
        // production verifier below must authenticate its manifest and bytes.
        const stamp: NativeHarnessBackupStamp = { schema: "paperclip.native-harness-backup-stamp.v2",
          normalizedSessionId: shortId, runnerInstanceId, sessionScopeSha256: basename(sessionRoot),
          sourceProviderLeaseId: source.providerLeaseId!, authorizedProviderLeaseId: source.providerLeaseId!,
          manifestSha256: `sha256:${createHash("sha256").update(await readFile(manifestPath)).digest("hex")}`, completedAt: savedAt };
        expect(verifyNativeHarnessBackupStamp(stamp, source.providerLeaseId!)).toBe(true);
        await db.update(environmentLeases).set({ status: "retained", metadata: { ...source.metadata, nativeHarnessBackup: stamp } })
          .where(eq(environmentLeases.id, source.id));
        await db.update(heartbeatRuns).set({ status: "succeeded", createdAt: new Date("2026-11-29T13:27:00.000Z"),
          startedAt: new Date("2026-11-29T13:27:00.000Z"), finishedAt: new Date(boxEnd), runnerProfileJson: { nativeExecutionInput: execution } })
          .where(eq(heartbeatRuns.id, sourceRunId));
        const [event] = await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: sourceRunId, seq: 1,
          eventType: "provider.event", createdAt: new Date(boxEnd), payload: { piSessionId: longId, entries: 188 } }).returning({ id: heartbeatRunEvents.id });
        const edited = await route(issueRoutes(db, {} as never, { pluginWorkerManager: worker }), "patch", "/issues/:id", issueId, userId,
          { title: "Continue the existing 188-entry Pi conversation" });
        expect(edited.status).toBe(200);
        await db.insert(heartbeatRuns).values({ id: currentRunId, companyId, agentId, issueId, nativeIssueId: issueId,
          status: "running", runtimeMode: "native", nativeSessionId: sessionId, runnerInstanceId });
        if (road2) {
          const snapshotId = randomUUID();
          await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
            sourceOperationId: randomUUID(), sourceRunId, generation: 1, epoch: 1, status: "committed" });
          await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1",
            epoch: 2, snapshotId, source: { kind: "empty" }, writerRunId: currentRunId, dirty: false,
            location: { environmentId, leaseId: source.id, providerLeaseId: source.providerLeaseId, remoteCwd: String(source.metadata!.remoteCwd) } } } })
            .where(eq(executionWorkspaces.id, workspaceId));
        }
        const acquired = await acquire(currentRunId).then(value => ({ value, error: null }), error => ({ value: null, error }));
        const savedAfter = await readFile(savedFile, "utf8"), boxAfter = await readFile(boxFile, "utf8");
        const [kept] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id));
        const refusals = warnings.mock.calls.filter(call => call.some(value => value === rewindReason)).length;
        const sha = (bytes: string) => createHash("sha256").update(bytes).digest("hex");
        console.log("BUG91_CELL=" + JSON.stringify({ name: cell.name, companyId, issueId, sourceRunId, currentRunId, sessionId,
          provider: "pi_rpc", synthetic: true, savedNormalizedSessionId: shortId, boxNormalizedSessionId: sessionId,
          sourceLeaseId: source.id, sourceProviderLeaseId: source.providerLeaseId,
          targetLeaseId: acquired.value?.lease.id, targetProviderLeaseId: acquired.value?.lease.providerLeaseId,
          sourceStatus: kept?.status, acquisition: acquired.value?.lease.metadata?.sandboxLeaseAcquisition,
          stamp, laterEventId: event!.id, savedPiSessionId: shortId, boxPiSessionId: longId,
          savedEntries: savedAfter.trimEnd().split("\n").length, boxEntries: boxAfter.trimEnd().split("\n").length,
          savedWindow: ["2026-11-29T14:45:00.000Z", savedAt], boxWindow: ["2026-11-29T13:27:00.000Z", boxEnd],
          savedSha256: sha(shortBytes), savedAfterSha256: sha(savedAfter), boxSha256: sha(longBytes), boxAfterSha256: sha(boxAfter),
          code: acquired.error?.code ?? null, namedRefusalLogs: refusals, destroyCalls, boxCount: box, failoverRestore: false,
          freshConversationAttempts: roadTransport.freshCalls, sameBoxResume: piPlainResume && acquired.value?.lease.providerLeaseId === source.providerLeaseId,
          routeStatus: edited.status, refusalRecord: warnings.mock.calls.find(call => call.some(value => value === rewindReason))?.[0] }));
        expect(savedAfter).toBe(shortBytes); expect(boxAfter).toBe(longBytes);
        expect(savedAfter.trimEnd().split("\n")).toHaveLength(26); expect(boxAfter.trimEnd().split("\n")).toHaveLength(188);
        expect(shortId).not.toBe(longId); expect(destroyCalls).toBe(0); expect(box).toBe(1); expect(roadTransport.freshCalls).toBe(0);
        if (piPlainResume) {
          expect(acquired.error).toBeNull(); expect(acquired.value!.lease.providerLeaseId).toBe(source.providerLeaseId);
          expect(acquired.value!.lease.metadata!.sandboxLeaseAcquisition).toMatchObject({ outcome: "resumed" }); expect(refusals).toBe(0);
        } else {
          expect(acquired.value).toBeNull(); expect(acquired.error).toMatchObject({ code: "native_provider_state_incompatible",
            message: expect.stringContaining(rewindReason) }); expect(kept!.status).toBe("retained"); expect(refusals).toBe(1);
          expect(warnings.mock.calls.find(call => call.some(value => value === rewindReason))?.[0]).toMatchObject({
            backupId: stamp.manifestSha256, backupCompletedAt: savedAt, guardVerdict: "refused",
            refusalReason: "source_session_mismatch", laterEventId: null });
        }
        return;
      }
      const digest = `sha256:${"a".repeat(64)}`;
      const artifacts = Object.fromEntries(Object.entries({ grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
        productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode", opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
        opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs" }).map(([name, path]) => [name, { path, sha256: digest }]));
      const payload = { compatibility: { opencode: 1, acpx: 1 }, contractDigest: digest, target: { platform: "linux", architecture: "x64" },
        runnerSourceRevision: "a".repeat(40), pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion, opencode: "1.18.34",
          acpx: QUALIFIED_ACPX_VERSION, grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
          claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion, codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
        acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent => [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
        artifacts, distDigest: digest, bridgeDigest: `sha256:${createHash("sha256").update(`${digest}\n${digest}\n${digest}`).digest("hex")}` };
      const pack = { schema: "paperclip-runner/remote-provider-pack/v1", payload,
        digest: `sha256:${createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex")}` };
      await writeFile(join(root, "provider-pack.json"), JSON.stringify(pack));
      const binary = join(root, "fixture-runnerd"), elf = Buffer.alloc(64);
      elf.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]); elf.writeUInt16LE(62, 18); await writeFile(binary, elf);
      const spans: Array<{ name: string; attributes?: Record<string, unknown> }> = [];
      const runLogs: string[] = [];
      const trace = { record: async (span: typeof spans[number]) => { spans.push(span); },
        measure: async <T>(name: string, fn: () => Promise<T>, options?: { attributes?: Record<string, unknown> }) => {
          spans.push({ name, attributes: options?.attributes }); return fn();
        } };
      const prepare = async (lease: typeof source, current: NativeExecutionInputV10) => {
        const remoteCwd = String(lease.metadata!.remoteCwd);
        const resolved = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner", environment,
          leaseId: lease.id, leaseMetadata: lease.metadata, lease });
        expect(resolved).toMatchObject({ kind: "remote", transport: "sandbox" });
        const copy = async (operations: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
          for (const operation of operations) for (const file of operation.files) {
            // Apply the provider's own workspace confinement at the boundary.
            expect(file.sourcePath.startsWith(`${remoteCwd}/`) || file.targetPath.startsWith(`${remoteCwd}/`)).toBe(true);
            await mkdir(dirname(file.targetPath), { recursive: true });
            await cp(file.sourcePath, file.targetPath, { recursive: true });
          }
        };
        const backend = await createRunnerdBackend({ db, execution: current, runnerInstanceId, runnerIngressAuthorized: true,
          runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: root, trace: trace as never,
          onLog: async (_stream, message) => { runLogs.push(message); },
          runnerExecutionTarget: { ...resolved, effectiveCapabilities: { runnerWebSocketIngress: true },
            runner: { syncIn: copy, syncOut: copy, async execute(command: { command: string; args?: string[] }) {
              if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
                schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd", packageName: "@paperclipai/paperclip-runner",
                binaryContractVersion: 2, durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
                providerPacks: [{ root: "/opt/paperclip-runner/provider-pack", manifest: pack, immutable: true }] }) };
              if (command.args?.[0] === "--version") return { exitCode: 0, timedOut: false, stderr: "", stdout: "codex-cli 0.170.0" };
              if (command.args?.[1] === "uname -s; uname -m") return { exitCode: 0, timedOut: false, stderr: "", stdout: "Linux\nx86_64\n" };
              if (command.command === "sh" && (command.args?.[1]?.includes("base64") || command.args?.[1]?.includes(".paperclip-checkpoint-"))) {
                try { return { exitCode: 0, timedOut: false, stderr: "", stdout: execFileSync("sh", command.args, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }) }; }
                catch { return { exitCode: 1, timedOut: false, stderr: "", stdout: "" }; }
              }
              return { exitCode: 0, timedOut: false, stderr: "", stdout: "" };
            } } } as never });
        roadTransport.factory!();
        return { backend, restore: roadTransport.options.prepareExternalRunnerState! };
      };
      await prepare(source, execution);
      const remoteSession = (lease: typeof source) => join(String(lease.metadata!.remoteCwd), ".paperclip-runtime/paperclip-runner/sessions",
        createHash("sha256").update(sessionId).digest("hex"));
      const sourceSession = remoteSession(source);
      await mkdir(join(sourceSession, "runner"), { recursive: true });
      await mkdir(join(sourceSession, "filesystem/codex-home"), { recursive: true });
      const conversation = { id: "conversation-amber-101", turns: [{ user: "Remember amber-101.", assistant: "I remember amber-101." }] };
      // This is the external provider's durable output after its answered turn,
      // not a fabricated server backup. Production checkpointing below saves it.
      await writeFile(join(sourceSession, "runner/runner-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.state.v1",
        runId: sourceRunId, runnerInstanceId, normalizedSessionId: sessionId, environmentLeaseId: source.id,
        lifecycle: "suspended", nextSourceSeq: 3, ackedSourceSeq: 2, outbox: [], pendingTerminalDelivery: null }));
      await writeFile(join(sourceSession, "runner/codex-provider-state.json"), JSON.stringify({ schema: "paperclip.runner.codex-provider-state.v1",
        lifecycle: "prepared", threadId: conversation.id, providerSessionId: null, activeProviderTurnId: null,
        config: { provider: "codex", driver: "codex_app_server" } }));
      await writeFile(join(sourceSession, "filesystem/codex-home/conversation.json"), JSON.stringify(conversation));
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: sourceRunId, seq: 1, eventType: "turn.started" });
      await checkpoint!("settled");
      const [saved] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id));
      const stamp = saved!.metadata!.nativeHarnessBackup as { completedAt: string; manifestSha256: string };
      expect(stamp.manifestSha256).toMatch(/^sha256:/);
      expect(saved!.metadata!.nativeHarnessBackup).toMatchObject({ sourceProviderLeaseId: source.providerLeaseId });
      const backupRoot = join(scopedRunnerdStateRoot(execution), "failover-backups/current");
      expect(JSON.parse(await readFile(join(backupRoot, "codex-home/conversation.json"), "utf8"))).toEqual(conversation);
      if (cell.name === "road1_previous_current") {
        // The selected backup is previous, not the current directory or the
        // lease stamp alone. Provenance must identify the copy actually used.
        await cp(backupRoot, join(dirname(backupRoot), "previous"), { recursive: true });
        await writeFile(join(backupRoot, "manifest.json"), JSON.stringify({ schema: "unusable-current" }));
      }
      let laterEventId: number | null = null;
      if (cell.later) {
        // A real later durable row makes the saved copy older than the box.
        const [event] = await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: sourceRunId, seq: 2, eventType: "provider.event",
          createdAt: new Date(Date.parse(stamp.completedAt) + 1), payload: { answer: "A later warm answer after the save." } }).returning({ id: heartbeatRunEvents.id });
        laterEventId = event!.id;
        await writeFile(join(sourceSession, "filesystem/codex-home/conversation.json"), JSON.stringify({ ...conversation,
          turns: [...conversation.turns, { user: "And the next turn?", assistant: "A later warm answer after the save." }] }));
      }
      // Persist the source controller through its real checkpoint writer, so
      // ordinary next-run admission restores it instead of bypassing history.
      const bootId = randomUUID(), leaseOwner = randomUUID();
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: sourceRunId, phase: "observed",
        controllerBootId: bootId, controllerGeneration: 1, controllerPid: 2_147_483_000, controllerProcessStartedAt: new Date(),
        leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
      const core = new DurablePrpControlPlane({ stateDirectory: join(root, "source-controller"),
        identity: { runId: sourceRunId, normalizedSessionId: sessionId, runnerInstanceId, environmentLeaseId: source.id, turnId: randomUUID(), itemId: randomUUID() },
        expectedRunnerVersion: "bug101-fixture", expectedRunnerDigest: digest });
      for (const type of ["run.prepare", "session.open", "turn.start", "runner.suspend"])
        Object.assign(core.queueCommand(type), { status: "completed", result: { status: "completed" } });
      core.setCheckpointPersistence(nativeRunnerCheckpointWriter(db, { companyId, issueId, runId: sourceRunId,
        authorityRunId: sourceRunId, bootId, generation: 1, leaseOwner }));
      try { await core.flushCheckpoint(); } finally { await core.stop(); }
      const snapshot: PersistedNativeSession = { backendKind: "runner", driverKind: "codex_app_server", sessionId: conversation.id,
        providerSessionId: conversation.id, identity: { companyId, agentId, issueId, runId: sourceRunId, sessionId },
        activeTurnId: null, pendingRuntimeRequests: [], lineage: [], cursor: "0" };
      const fingerprint = nativeToolContractFingerprintForTarget("remote", "codex");
      const descriptor = nativeControllerMigrationDescriptor(execution, fingerprint);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runnerProfileJson: {
        nativeExecutionInput: execution, nativeToolContractFingerprint: fingerprint, sessionCheckpoint: snapshot,
        nativeControllerRecovery: createNativeControllerRecovery(snapshot, { configDigest: descriptor.configDigest, processConfigDigest: null },
          { runId: sourceRunId, runnerInstanceId, normalizedSessionId: sessionId }) } }).where(eq(heartbeatRuns.id, sourceRunId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, sourceRunId));
      await runtime.releaseRunLeases(sourceRunId, "released", undefined, cell.mode === "warm" ? "keep_running" : "stop_and_retain");
      const router = issueRoutes(db, {} as never, { pluginWorkerManager: worker });
      const terminalStatus = cell.reason === "issue_terminal_cancelled" ? "cancelled" : "done";
      if (cell.reason.startsWith("issue_terminal_")) {
        expect((await route(router, "patch", "/issues/:id", issueId, userId, { status: terminalStatus })).status).toBe(200);
      } else if (!replacementRoad) {
        await runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: cell.reason });
      }
      // The status route's post-write side effects are asynchronous; wait for
      // its real terminal-cleanup writer, not a hand-made expired source row.
      if (!replacementRoad) await vi.waitFor(async () => expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id)))[0]!.status).toBe("expired"));
      const [retired] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id));
      if (!replacementRoad) expect(retired).toMatchObject({ status: "expired", failureReason: cell.reason,
        metadata: { remoteExecutionTermination: { state: cell.receipt }, nativeHarnessBackup: { manifestSha256: stamp.manifestSha256 } } });
      const comment = await route(router, "post", "/issues/:id/comments", issueId, userId, { body: "Continue, using the answer you saved.", reopen: true, resume: true });
      expect(comment.status).toBe(201);
      expect((await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).length).toBeGreaterThan(0);
      if (cell.reason.startsWith("issue_terminal_")) {
        expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status).toBe("todo");
        await vi.waitFor(async () => expect((await db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_reopened_via_comment")))).length).toBeGreaterThan(0));
      }
      // The controller is deliberately held; create its next admitted run row
      // without starting a server or invoking an external model.
      await db.insert(heartbeatRuns).values({ id: currentRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
        runtimeMode: "native", nativeSessionId: sessionId, runnerInstanceId,
        completionContractId: completion.row.id, completionContractSha256: completion.row.canonicalSha256 });
      if (road2) {
        // Road 2 requires the real clean remote-workspace authority and its
        // committed snapshot; a resume exception alone is never authority.
        const snapshotId = randomUUID();
        await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
          sourceOperationId: randomUUID(), sourceRunId, generation: 1, epoch: 1, status: "committed" });
        await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId, source: { kind: "empty" },
          writerRunId: currentRunId, dirty: false, location: { environmentId, leaseId: source.id,
            providerLeaseId: source.providerLeaseId, remoteCwd: String(source.metadata!.remoteCwd) },
        } } }).where(eq(executionWorkspaces.id, workspaceId));
      }
      const acquired = await acquire(currentRunId).then(value => ({ value, error: null }), error => ({ value: null, error }));
      if (replacementRoad && (cell.later || lateDuringAcquire)) {
        const [kept] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id));
        const backupAfter = await readFile(join(backupRoot, "codex-home/conversation.json"), "utf8");
        const boxAfter = JSON.parse(await readFile(join(sourceSession, "filesystem/codex-home/conversation.json"), "utf8"));
        const refusals = warnings.mock.calls.filter(call => call.some(value => value === rewindReason)).length;
        console.log("BUG91_CELL=" + JSON.stringify({ name: cell.name, companyId, issueId, sourceRunId, currentRunId,
          sourceLeaseId: source.id, sourceProviderLeaseId: source.providerLeaseId, sessionId, stamp,
          failure: String(acquired.error), code: acquired.error?.code ?? null, namedRefusalLogs: refusals,
          destroyCalls, boxCount: box, sourceStatus: kept?.status, backup: JSON.parse(backupAfter), box: boxAfter, lateDuringAcquire,
          laterEventId, refusalRecord: warnings.mock.calls.find(call => call.some(value => value === rewindReason))?.[0] }));
        expect(acquired.error).toMatchObject({ code: "native_provider_state_incompatible", message: expect.stringContaining(rewindReason) });
        expect(acquired.value).toBeNull();
        expect(destroyCalls).toBe(0);
        expect(box).toBe(lateDuringAcquire ? 2 : 1);
        expect(kept).toMatchObject({ status: "retained", metadata: { nativeHarnessBackup: stamp } });
        expect(kept!.metadata).not.toHaveProperty("remoteExecutionTermination");
        expect(JSON.parse(backupAfter)).toEqual(conversation);
        expect(boxAfter.turns).toHaveLength(2);
        expect(refusals).toBe(1);
        expect(warnings.mock.calls.find(call => call.some(value => value === rewindReason))?.[0]).toMatchObject({
          backupId: stamp.manifestSha256, backupCompletedAt: stamp.completedAt, guardVerdict: "refused", laterEventId });
        expect(roadTransport.freshCalls).toBe(0);
        return;
      }
      expect(acquired.error).toBeNull();
      const target = acquired.value!.lease;
      expect(target.providerLeaseId).not.toBe(source.providerLeaseId);
      expect(target.metadata!.sandboxLeaseAcquisition).toMatchObject({ outcome: replacementRoad ? "replacement" : "created" });
      if (replacementRoad) {
        expect(target.metadata!.sandboxLeaseAcquisition).toMatchObject({ reason: cell.reason });
        expect(destroyCalls).toBe(road2 ? 0 : 1);
        if (road2) expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id)))[0])
          .toMatchObject({ status: "pending_cleanup", failureReason: "resume_failed" });
      }
      if (lateBeforeCopy) {
        const [event] = await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: currentRunId,
          seq: 1, eventType: "provider.event", createdAt: new Date(Date.parse(stamp.completedAt) + 1), payload: { answer: "Newer work before copying" } })
          .returning({ id: heartbeatRunEvents.id });
        laterEventId = event!.id;
      }
      const current = { ...execution, binding: { ...execution.binding, runId: currentRunId } };
      const { backend } = await prepare(target, current);
      let restored: unknown = null, resumedTurns = 0;
      roadTransport.resume = async previous => {
        // Only the external provider is controlled. It must open the actual
        // restored file; it cannot synthesize conversation history.
        restored = JSON.parse(await readFile(join(remoteSession(target), "filesystem/codex-home/conversation.json"), "utf8"));
        expect(restored).toEqual(conversation);
        const identity = { ...current.binding, sessionId }, turnId = `continued-${currentRunId}`;
        const result = structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT);
        result.completionClaim.contractRevision = completion.contract.revision;
        result.completionClaim.criteria = completion.contract.criteria.map(criterion => ({
          criterionId: criterion.id, status: "satisfied", evidenceRefs: [] }));
        return {
          identity: () => identity,
          capabilities: async () => ({ resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }),
          startTurn: async () => { resumedTurns++; return { turnId }; },
          events: async function* () {
            yield { schema: "paperclip.prp.event.v1", sourceEventId: `${currentRunId}:terminal`, sourceSeq: 1,
              sourceInstanceId: runnerInstanceId, sourceKind: "runner", runId: currentRunId, normalizedSessionId: sessionId,
              turnId, eventType: "turn.completed", schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), payload: {} };
          },
          result: async () => ({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId }),
          snapshot: async () => ({ ...previous, identity, activeTurnId: null, terminal: null, semanticResult: null, terminalTurns: [] }),
          close: async () => {},
        };
      };
      let runtimeFailure: unknown = null;
      {
        // Use the real server checkpoint rebinder, SQL persistence port, and
        // Runner recovery/replacement policy, not a direct call to a guard.
        const [prior] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, sourceRunId));
        const rebound = rebindNativeSessionCheckpoint({ previousRun: prior!, currentExecution: current, executionTargetKind: "remote" });
        expect(rebound?.providerRecoveryPolicy).toBe("allow_replacement_after_resume_failure");
        await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: current, sessionCheckpoint: rebound } }).where(eq(heartbeatRuns.id, currentRunId));
        const controlPlaneInstanceId = randomUUID();
        const controlPlane = new PaperclipControlPlanePort(db, { companyId, agentId, issueId, runId: currentRunId, sessionId,
          completionContractId: completion.row.id, completionContractSha256: completion.row.canonicalSha256,
          sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: controlPlaneInstanceId });
        runtimeFailure = await executeNativeSession({ input: current, backend, controlPlane,
          runnerInstanceId, controlPlaneInstanceId }).then(() => null, error => error);
      }
      const failure = roadTransport.restoreFailure;
      const continuityArchives = await readdir(join(scopedRunnerdStateRoot(execution), "continuity-breaks")).catch(() => [] as string[]);
      console.log((replacementRoad ? "BUG91_CELL=" : "BUG101_CELL=") + JSON.stringify({ name: cell.name, continuityArchives: continuityArchives.length,
        destroyCalls, boxCount: box, lateBeforeCopy, laterEventId,
        failoverRecords: spans.filter(span => span.name === "harness_state.failover_restore"),
        companyId, issueId, sourceRunId, currentRunId,
        sourceLeaseId: source.id, targetLeaseId: target.id, sourceProviderLeaseId: source.providerLeaseId, targetProviderLeaseId: target.providerLeaseId,
        sessionId, lifecycle: cell.mode, reason: retired!.failureReason, receipt: cell.receipt, stamp,
        laterProviderWork: cell.later, failure, runtimeFailure: runtimeFailure === null ? null : String(runtimeFailure),
        runtimeFailureCode: (runtimeFailure as { code?: string } | null)?.code ?? null,
        freshConversationAttempts: roadTransport.freshCalls, resumedTurns,
        namedRefusalLogs: runLogs.filter(line => line.includes(lateBeforeCopy ? rewindReason : "runner_harness_backup_restore_refused")).length,
        restored, failoverRestore: spans.some(span => span.name === "harness_state.failover_restore" && span.attributes?.guardVerdict !== "refused") }));
      if (cell.restores) {
        expect(failure).toBeNull();
        expect(runtimeFailure).toBeNull();
        expect(resumedTurns).toBe(1);
        expect(roadTransport.freshCalls).toBe(0);
        expect(restored).toEqual(conversation);
        expect(continuityArchives).toHaveLength(0);
        expect(spans.some(span => span.name === "provider.session.archive_before_replacement")).toBe(false);
        expect(spans.some(span => span.name === "harness_state.failover_restore")).toBe(true);
        expect(spans.find(span => span.name === "harness_state.failover_restore")?.attributes).toMatchObject({
          backupId: stamp.manifestSha256, backupCompletedAt: stamp.completedAt,
          ...(replacementRoad ? { guardVerdict: "passed" } : {}),
        });
      } else {
        expect(failure).toContain(lateBeforeCopy ? rewindReason : "runner_harness_state_mismatch: backup_without_reusable_lease");
        expect(String(runtimeFailure)).toContain(lateBeforeCopy ? rewindReason : "runner_harness_backup_restore_refused");
        expect((runtimeFailure as { code?: string }).code).toBe("native_provider_state_incompatible");
        expect(roadTransport.freshCalls).toBe(0);
        expect(runLogs.filter(line => line.includes(lateBeforeCopy ? rewindReason : "runner_harness_backup_restore_refused"))).toHaveLength(1);
        expect(spans.some(span => span.name === "harness_state.failover_restore" && span.attributes?.guardVerdict !== "refused")).toBe(false);
        if (lateBeforeCopy) expect(spans.filter(span => span.name === "harness_state.failover_restore")).toEqual([
          expect.objectContaining({ outcome: "failed", attributes: expect.objectContaining({ backupId: stamp.manifestSha256,
            backupCompletedAt: stamp.completedAt, guardVerdict: "refused", laterEventId, bytesTransferred: 0 }) }),
        ]);
        expect(JSON.parse(await readFile(join(backupRoot, "codex-home/conversation.json"), "utf8"))).toEqual(conversation);
      }
      expect(heartbeat.getTaskDrainStatus().ownerId).toBe(hold.ownerId);
    } finally {
      capture.mockRestore();
      warnings.mockRestore();
      heartbeat.stopTaskDrain();
      await heartbeat.drainActiveRunExecutions();
      vi.unstubAllEnvs();
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
});
