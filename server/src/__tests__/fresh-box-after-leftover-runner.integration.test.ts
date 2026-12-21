// Fork black-box suite. A task's first run failed and left its Runner holding the sandbox port; no harness
// backup exists. The retry records the replace-before-reuse marker, then the next acquisition must choose a
// fresh box from the committed snapshot (or the task's initial workspace) and keep the old box. The decision
// is gated on the predecessor run's state, not on the first failure's code.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { desc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, completionContracts, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, plugins,
} from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { remoteWorkspaceAuthoritySchema } from "@paperclipai/shared";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { preparePredecessorRetirementFallback } from "../services/heartbeat/predecessor-retirement-fallback.js";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA, NativePredecessorRetirementUnprovenError } from "../services/native-runtime/predecessor-retirement.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../services/reusable-sandbox-kept-marker.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const databaseSuite = support.supported ? describe : describe.skip;
const AUTHORITY_SCHEMA = remoteWorkspaceAuthoritySchema.shape.schema.value;
const RETIREMENT_FAILURE = "The previous run's session on this sandbox could not be retired (runner_port_holder_owner_not_settled).";
const FAILURE_CODES = ["runner_process_termination_unconfirmed", "native_restart_recovery_blocked"] as const;
type FailureCode = typeof FAILURE_CODES[number];

databaseSuite("a retry after a terminal-failed owner left its Runner on the box", () => {
  let db: ReturnType<typeof createDb>;
  let stopDb: (() => Promise<void>) | undefined;
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  const driverKey = "leftover-runner";
  const manifest: PaperclipPluginManifestV1 = {
    id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Leftover Runner box",
    description: "Reusable sandbox directory for leftover Runner tests", author: "Paperclip", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "reusable-leftover-runner.fork.mjs" },
    environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Leftover Runner box", supportsReusableLeases: true,
      configSchema: { type: "object", properties: { root: { type: "string" }, reuseLease: { type: "boolean" } } } }],
  };
  const roots: string[] = [];

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("fresh-box-leftover-runner-");
    stopDb = started.cleanup;
    db = createDb(started.connectionString);
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "reusable-leftover-runner.fork.mjs"), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {},
    });
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "leftover-runner",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
    await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
  });
  afterAll(async () => {
    await manager.stopAll();
    await db?.$client.end({ timeout: 5 });
    await stopDb?.();
  });

  const runtime = () => environmentRuntimeService(db, { pluginWorkerManager: manager });
  type Task = Awaited<ReturnType<typeof seedTask>>;

  async function seedTask(options: {
    failureCode?: FailureCode;
    owner: "terminal-failed" | "live" | "committed";
    snapshot?: "committed" | "none";
    workspaceDirty?: boolean;
  }) {
    const suffix = randomUUID().slice(0, 8);
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
    const run1Id = randomUUID(), run2Id = randomUUID(), run3Id = randomUUID();
    const root = await mkdtemp(join(tmpdir(), `paperclip-leftover-${suffix}-`));
    roots.push(root);
    await db.insert(companies).values({ id: companyId, name: `Leftover ${suffix}`,
      issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner agent", adapterType: "paperclip_runner", status: "idle" });
    const [environment] = await db.insert(environments).values({ name: `box-${suffix}`, driver: "sandbox", status: "active",
      config: { provider: driverKey, root, reuseLease: true } }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: `Continue on a fresh box ${suffix}`, status: "in_progress",
      assigneeAgentId: agentId });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRuns).values({ id: run1Id, companyId, agentId, issueId, nativeIssueId: issueId,
      invocationSource: "assignment", runtimeMode: "native", status: "running", startedAt: new Date() });
    const input = { companyId, agentId, issueId, environment: environment as unknown as Environment,
      adapterType: "paperclip_runner", persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" as const } };
    const { lease: box } = await runtime().acquireRunLease({ ...input, heartbeatRunId: run1Id });
    const providerLeaseId = box.providerLeaseId!;
    const snapshotId = options.snapshot === "none" ? null : randomUUID();
    if (snapshotId) {
      await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(), sourceRunId: run1Id, generation: 1, epoch: 1, status: "committed" });
    }
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: {
      schema: AUTHORITY_SCHEMA, epoch: 1, dirty: options.workspaceDirty ?? false, source: { kind: "empty" },
      writerRunId: null, snapshotId, location: { environmentId: environment.id, leaseId: box.id,
        providerLeaseId, remoteCwd: join(root, providerLeaseId) },
    } } }).where(eq(executionWorkspaces.id, workspaceId));
    return { companyId, agentId, issueId, workspaceId, environment, root, input, run1Id, run2Id, run3Id, providerLeaseId, snapshotId };
  }

  async function finishFirstRun(task: Task, options: { owner: "terminal-failed" | "live" | "committed"; failureCode?: FailureCode }) {
    if (options.owner === "live") return; // run1 stays running; its lease is released only to model the retry row below
    if (options.owner === "committed") {
      const contractId = randomUUID(), resultId = randomUUID();
      await db.insert(completionContracts).values({ id: contractId, companyId: task.companyId, issueId: task.issueId, revision: 1,
        schemaVersion: "paperclip.completion-contract.v1", policyVersion: "leftover-runner-test-v1", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { objective: "finish" }, canonicalSha256: `contract-${contractId}`,
        createdByActorType: "system", createdByActorId: "test" });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), completionContractId: contractId })
        .where(eq(heartbeatRuns.id, task.run1Id));
      await db.insert(nativeRunResults).values({ id: resultId, companyId: task.companyId, issueId: task.issueId, runId: task.run1Id,
        completionContractId: contractId, serverFingerprint: `result-${resultId}`, schemaStatus: "accepted",
        resultJson: { result: { reportedWorkDisposition: "done" } }, canonicalSha256: `result-${resultId}` });
      await db.insert(nativeRunFinalizations).values({ companyId: task.companyId, issueId: task.issueId, runId: task.run1Id,
        phase: "committed", resultId, leaseOwner: null });
    } else {
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: options.failureCode ?? "adapter_failed",
        error: options.failureCode ?? "run failed" }).where(eq(heartbeatRuns.id, task.run1Id));
      await db.insert(nativeRunFinalizations).values({ companyId: task.companyId, issueId: task.issueId, runId: task.run1Id,
        phase: "terminal_failure", failureCode: options.failureCode ?? "runner_process_termination_unconfirmed", leaseOwner: null });
    }
  }

  async function retryRefusedByLeftoverRunner(task: Task) {
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.heartbeatRunId, task.run1Id));
    await db.insert(heartbeatRuns).values({ id: task.run2Id, companyId: task.companyId, agentId: task.agentId,
      issueId: task.issueId, nativeIssueId: task.issueId, invocationSource: "assignment", runtimeMode: "native",
      status: "running", retryOfRunId: task.run1Id, startedAt: new Date() });
    const { lease: second } = await runtime().acquireRunLease({ ...task.input, heartbeatRunId: task.run2Id });
    expect(second.providerLeaseId).toBe(task.providerLeaseId);
    const fallback = await preparePredecessorRetirementFallback(db, { id: task.run2Id, companyId: task.companyId },
      new NativePredecessorRetirementUnprovenError(task.run1Id, task.providerLeaseId,
        new Error("runner_port_holder_owner_not_settled")));
    expect(fallback).toMatchObject({ predecessorRunId: task.run1Id, replacedProviderLeaseIds: [task.providerLeaseId] });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "adapter_failed",
      error: RETIREMENT_FAILURE, resultJson: { predecessorRetirementFallback: fallback } })
      .where(eq(heartbeatRuns.id, task.run2Id));
    await db.insert(nativeRunFinalizations).values({ companyId: task.companyId, issueId: task.issueId, runId: task.run2Id,
      phase: "terminal_failure", failureCode: "native_predecessor_retirement_unproven", leaseOwner: null });
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.heartbeatRunId, task.run2Id));
  }

  async function nextRunAcquires(task: Task) {
    await db.insert(heartbeatRuns).values({ id: task.run3Id, companyId: task.companyId, agentId: task.agentId,
      issueId: task.issueId, nativeIssueId: task.issueId, invocationSource: "assignment", runtimeMode: "native",
      status: "running", retryOfRunId: task.run2Id, startedAt: new Date() });
    const { lease } = await runtime().acquireRunLease({ ...task.input, heartbeatRunId: task.run3Id });
    const calls = (await readFile(join(task.root, "provider-calls.jsonl"), "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as { method: string; runId?: string; providerLeaseId?: string });
    return { lease, calls };
  }

  async function expectFreshBoxKept(task: Task) {
    const { lease: next, calls } = await nextRunAcquires(task);
    expect(next.providerLeaseId).not.toBe(task.providerLeaseId);
    expect(calls.filter(call => call.runId === task.run3Id)).toEqual([
      { method: "acquire", runId: task.run3Id, providerLeaseId: next.providerLeaseId },
    ]);
    expect(calls.some(call => call.method === "destroy")).toBe(false);
    const old = (await db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, task.providerLeaseId))
      .orderBy(desc(environmentLeases.createdAt)).limit(1))[0]!;
    expect(old).toMatchObject({ status: "released",
      metadata: { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: { runId: task.run3Id, replacementLeaseId: next.id } } });
  }

  it.each(FAILURE_CODES)("gives the next run a fresh box from the committed snapshot after a terminal failure (%s)", async failureCode => {
    const task = await seedTask({ failureCode, owner: "terminal-failed", snapshot: "committed" });
    await finishFirstRun(task, { owner: "terminal-failed", failureCode });
    await retryRefusedByLeftoverRunner(task);
    await expectFreshBoxKept(task);
  }, 60_000);

  it("gives the next run a fresh box from the task's initial workspace when nothing was ever saved", async () => {
    const task = await seedTask({ failureCode: "native_restart_recovery_blocked", owner: "terminal-failed", snapshot: "none" });
    await finishFirstRun(task, { owner: "terminal-failed", failureCode: "native_restart_recovery_blocked" });
    await retryRefusedByLeftoverRunner(task);
    await expectFreshBoxKept(task);
  }, 60_000);

  it("keeps today's fresh-box path for a committed owner of a task with an earlier successful run", async () => {
    const task = await seedTask({ owner: "committed", snapshot: "committed" });
    await finishFirstRun(task, { owner: "committed" });
    await retryRefusedByLeftoverRunner(task);
    await expectFreshBoxKept(task);
  }, 60_000);

  it("never retires a live owner even when a stale replace-before-reuse marker names it", async () => {
    const task = await seedTask({ owner: "live", snapshot: "committed" });
    await finishFirstRun(task, { owner: "live" });
    // The lease row is released under the retry that failed; the predecessor named by the marker is still running.
    await db.insert(heartbeatRuns).values({ id: task.run2Id, companyId: task.companyId, agentId: task.agentId,
      issueId: task.issueId, nativeIssueId: task.issueId, invocationSource: "assignment", runtimeMode: "native",
      status: "failed", finishedAt: new Date(), errorCode: "adapter_failed", startedAt: new Date() });
    await db.update(environmentLeases).set({
      heartbeatRunId: task.run2Id, status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({
        [REPLACE_BEFORE_REUSE_KEY]: { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: task.run2Id,
          predecessorRunId: task.run1Id, recordedAt: new Date().toISOString() },
      })}::jsonb`,
    }).where(eq(environmentLeases.heartbeatRunId, task.run1Id));
    const { lease: next, calls } = await nextRunAcquires(task);
    expect(next.providerLeaseId).toBe(task.providerLeaseId);
    expect(calls.filter(call => call.runId === task.run3Id)).toEqual([
      { method: "resume", runId: task.run3Id, providerLeaseId: task.providerLeaseId },
    ]);
    expect(calls.some(call => call.method === "destroy")).toBe(false);
  }, 60_000);

  it("keeps the old box when the terminal-failed owner's saved work is not settled", async () => {
    const task = await seedTask({ failureCode: "runner_process_termination_unconfirmed", owner: "terminal-failed",
      snapshot: "committed", workspaceDirty: true });
    await finishFirstRun(task, { owner: "terminal-failed", failureCode: "runner_process_termination_unconfirmed" });
    await retryRefusedByLeftoverRunner(task);
    const { lease: next, calls } = await nextRunAcquires(task);
    expect(next.providerLeaseId).toBe(task.providerLeaseId);
    expect(calls.filter(call => call.runId === task.run3Id)).toEqual([
      { method: "resume", runId: task.run3Id, providerLeaseId: task.providerLeaseId },
    ]);
    expect(calls.some(call => call.method === "destroy")).toBe(false);
  }, 60_000);
});
