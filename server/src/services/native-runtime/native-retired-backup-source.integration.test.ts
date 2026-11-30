import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { cp, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, plugins } from "@paperclipai/db";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { createReusableLeaseHandoff } from "../environment-lease-handoff.js";
import { environmentService } from "../environments.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { heartbeatService } from "../heartbeat.js";
import { issueRoutes } from "../../routes/issues.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { createRunnerdBackend, nativeControllerMigrationDescriptor, scopedRunnerdStateRoot } from "./native-session-executor.js";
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
  restoreFailure: null as string | null,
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
    { name: "per_turn_cancelled", mode: "per_turn", reason: "issue_terminal_cancelled", receipt: "stopped", later: false, restores: true },
    { name: "warm_older_save", mode: "warm", reason: "issue_terminal_done", receipt: "stopped", later: true, restores: false },
    { name: "warm_cancelled_older_save", mode: "warm", reason: "issue_terminal_cancelled", receipt: "stopped", later: true, restores: false },
    { name: "done_destroyed", mode: "per_turn", reason: "issue_terminal_done", receipt: "destroyed", later: false, restores: false },
    { name: "cancelled_destroyed", mode: "per_turn", reason: "issue_terminal_cancelled", receipt: "destroyed", later: false, restores: false },
    { name: "fingerprint_control", mode: "per_turn", reason: "lease_fingerprint_mismatch", receipt: "stopped", later: false, restores: true },
    { name: "expired_control", mode: "per_turn", reason: "lease_expired", receipt: "stopped", later: false, restores: true },
    { name: "unlisted_control", mode: "per_turn", reason: "pending_cleanup_retry", receipt: "stopped", later: false, restores: false },
  ] as const;

  // A alone deliberately retains today's replacement road. Keep every refusal
  // cell (especially older saves): the B-dependent named-stop expectation is
  // expected-to-differ here, NOT a skipped no-rewind safety assertion.
  it.each(roadCells.map(cell => ({ ...cell, roadExpectation: cell.restores
    ? "A-only same conversation" : "A-only; B-dependent named stop expected-to-differ" })))(
    "BUGS-101 real-row road: $name [$roadExpectation]", async cell => {
    roadTransport.freshCalls = 0;
    roadTransport.restoreFailure = null;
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
            const remoteCwd = join(root, `box-${++box}`); await mkdir(remoteCwd, { recursive: true });
            return { providerLeaseId: `box-${box}`, metadata: { remoteCwd, reuseLease: true, provider } };
          }
          if (method === "environmentResumeLease") throw new Error("expired source must never be resumed");
          return { providerLeaseId: input.providerLeaseId, state: method === "environmentDestroyLease" ? cell.receipt : "stopped" };
        } } as unknown as PluginWorkerManager;
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });
      const environment = (await environmentService(db).getById(environmentId))!;
      const acquire = (heartbeatRunId: string) => runtime.acquireRunLease({ companyId, environment, issueId, agentId, heartbeatRunId,
        persistedExecutionWorkspace: { id: workspaceId, mode: "shared_workspace" }, adapterType: "paperclip_runner" });
      const source = (await acquire(sourceRunId)).lease;
      const completion = await ensureNativeCompletionContract({ db, companyId, actorId: userId,
        issue: { id: issueId, title: "Remember the answered turn", description: "Remember amber-101." } });
      const execution: NativeExecutionInputV10 = { schema: "paperclip.native-execution-input.v10", provider: { kind: "codex", model: null, approvalPolicy: "never" },
        executionMode: "default", planningContext: null, runtimeContext: nativeRuntimeContextFixture(), homeMode: "isolated",
        binding: { companyId, agentId, issueId, runId: sourceRunId, executionWorkspaceId: workspaceId },
        task: { identifier: "BUGS-101", title: "Remember the answered turn", description: null, prompt: "Remember amber-101.", workMode: "standard" },
        workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: sessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: cell.mode === "warm" ? { mode: "warm", idleTimeoutMs: 300_000 } : { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: completion.row.id, sha256: completion.row.canonicalSha256,
          schemaVersion: completion.row.schemaVersion, contract: completion.contract },
        credentialBindings: [], interactionResponses: [] };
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
      if (cell.later) {
        // A real later durable row makes the saved copy older than the box.
        await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: sourceRunId, seq: 2, eventType: "provider.event",
          createdAt: new Date(Date.parse(stamp.completedAt) + 1), payload: { answer: "A later warm answer after the save." } });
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
      } else {
        await runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: cell.reason });
      }
      // The status route's post-write side effects are asynchronous; wait for
      // its real terminal-cleanup writer, not a hand-made expired source row.
      await vi.waitFor(async () => expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id)))[0]!.status).toBe("expired"));
      const [retired] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, source.id));
      expect(retired).toMatchObject({ status: "expired", failureReason: cell.reason,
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
      const target = (await acquire(currentRunId)).lease;
      expect(target.providerLeaseId).not.toBe(source.providerLeaseId);
      expect(target.metadata!.sandboxLeaseAcquisition).toMatchObject({ outcome: "created" });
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
      console.log("BUG101_CELL=" + JSON.stringify({ name: cell.name, roadExpectation: cell.roadExpectation,
        expectedToDifferWithoutB: !cell.restores, continuityArchives: continuityArchives.length,
        companyId, issueId, sourceRunId, currentRunId,
        sourceLeaseId: source.id, targetLeaseId: target.id, sourceProviderLeaseId: source.providerLeaseId, targetProviderLeaseId: target.providerLeaseId,
        sessionId, lifecycle: cell.mode, reason: retired!.failureReason, receipt: cell.receipt, stamp,
        laterProviderWork: cell.later, failure, runtimeFailure: runtimeFailure === null ? null : String(runtimeFailure),
        runtimeFailureCode: (runtimeFailure as { code?: string } | null)?.code ?? null,
        freshConversationAttempts: roadTransport.freshCalls, resumedTurns,
        namedRefusalLogs: runLogs.filter(line => line.includes("runner_harness_backup_restore_refused")).length,
        restored, failoverRestore: spans.some(span => span.name === "harness_state.failover_restore") }));
      if (cell.restores) {
        expect(failure).toBeNull();
        expect(runtimeFailure).toBeNull();
        expect(resumedTurns).toBe(1);
        expect(roadTransport.freshCalls).toBe(0);
        expect(restored).toEqual(conversation);
        expect(spans.some(span => span.name === "harness_state.failover_restore")).toBe(true);
      } else {
        expect(failure).toContain("runner_harness_state_mismatch: backup_without_reusable_lease");
        // A-only observation: refusal is not a named stop without B. The stock
        // road archives the old authority and attempts ONE fresh conversation;
        // the controlled provider tripwire ends that attempt before any turn.
        expect(String(runtimeFailure)).toContain("BUG101_NEW_CONVERSATION_ATTEMPT");
        expect(roadTransport.freshCalls).toBe(1);
        expect(runLogs.filter(line => line.includes("runner_harness_backup_restore_refused"))).toHaveLength(0);
        expect(resumedTurns).toBe(0);
        expect(restored).toBeNull();
        expect(spans.some(span => span.name === "harness_state.failover_restore")).toBe(false);
        expect(continuityArchives).toHaveLength(1);
        await expect(readFile(join(remoteSession(target), "filesystem/codex-home/conversation.json"), "utf8")).rejects.toThrow();
        const archivedBackup = join(scopedRunnerdStateRoot(execution), "continuity-breaks", continuityArchives[0]!,
          "failover-backups/current/codex-home/conversation.json");
        expect(JSON.parse(await readFile(archivedBackup, "utf8"))).toEqual(conversation);
      }
      expect(heartbeat.getTaskDrainStatus().ownerId).toBe(hold.ownerId);
    } finally {
      capture.mockRestore();
      heartbeat.stopTaskDrain();
      await heartbeat.drainActiveRunExecutions();
      vi.unstubAllEnvs();
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
});
