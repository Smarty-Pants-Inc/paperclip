// Fork-only. When a server process stops, it closes the idle warm sessions it still holds. A close reaches the session's
// sandbox with a command, and a command can start a sandbox that the provider has stopped. These cases run the real
// shutdown step on embedded PostgreSQL and the real native execution path. The sandbox provider is a fake that starts a
// stopped sandbox on any command, and counts it.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  completionContracts,
  environmentLeases,
  environments,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import type { EnvironmentLease } from "@paperclipai/shared";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { createHeartbeatRecovery } from "../services/heartbeat/recovery.js";
import { environmentRuntimeService, type EnvironmentRuntimeDriver } from "../services/environment-runtime.js";
import { environmentService } from "../services/environments.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import {
  executePaperclipNativeSession,
  idleWarmNativeSessionOwners,
} from "../services/native-runtime/native-session-executor.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { coordinateHeartbeatSchedulerShutdown, createPreDrainShutdownBudget } from "../shutdown.js";

type BoxState = {
  state: "RUNNING" | "STOPPED";
  starts: number;
  resumes: number;
  ingressStarts: number;
  executeCalls: number;
  sessionCloses: number;
  sessionDetaches: number;
};

/** Where the finished warm run's sandbox stands when its server process stops. */
type Standing = "stopped" | "running" | "stopped_then_resumed" | "stopped_unconfirmed";

function fakeSandboxDriver(box: BoxState): EnvironmentRuntimeDriver {
  const wakeIfStopped = (path: "execute" | "ingress") => {
    if (box.state !== "STOPPED") return;
    box.state = "RUNNING";
    box.starts += 1;
    if (path === "ingress") box.ingressStarts += 1;
    box.resumes += 1;
  };
  return {
    driver: "sandbox",
    async acquireRunLease() { throw new Error("unexpected acquire in shutdown fixture"); },
    async releaseRunLease() { return null; },
    async resolveCapabilities() {
      return {
        reusableLeases: true,
        nativeSyncIn: false,
        nativeSyncOut: false,
        persistentProcessSessions: false,
        independentControlCommands: false,
        incrementalSessionOutput: false,
        concurrentSyncOperations: false,
        duplexCommandStream: false,
        runnerWebSocketIngress: true,
      } as never;
    },
    async execute() {
      box.executeCalls += 1;
      wakeIfStopped("execute");
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    },
    async getRunnerIngressEndpoint() {
      wakeIfStopped("ingress");
      return { url: "ws://127.0.0.1:1/runner", token: "fixture", headers: {} } as never;
    },
  };
}

function fakeBackend(
  box: BoxState,
  runnerInstanceId: string,
  runId: string,
  sessionId: string,
  normalizedSessionId: string,
  targetRunner: { execute: (command: { command: string; args?: string[]; cwd?: string }) => Promise<unknown> },
): NativeSessionBackend {
  const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
  let identity: NativeRunIdentity = { companyId: "", issueId: "", runId, agentId: "", sessionId: normalizedSessionId };
  let sourceInstanceId = "";
  let turnId = "";
  let turn = Promise.withResolvers<string>();
  const criteria = [
    { id: "objective", requirement: "Complete the fixture task" },
  ];
  const result = {
    ...CONTROL_PLANE_CONFORMANCE_RESULT,
    completionClaim: {
      ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
      contractRevision: "1",
      criteria: criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied" as const, evidenceRefs: ["event:2"] })),
    },
  };
  const session: NativeSession = {
    identity: () => identity,
    capabilities: async () => capabilities,
    attachRun: async input => { identity = input.identity; },
    startTurn: async () => {
      turnId = randomUUID();
      turn.resolve(turnId);
      return { turnId };
    },
    async *events() {
      const currentTurn = await turn.promise;
      const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
        schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId,
        sourceEventId: `${sourceInstanceId}:${runId}:${sourceSeq}`, sourceSeq,
        runId, normalizedSessionId, turnId: currentTurn,
        schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload,
      });
      yield event(1, "turn.started", {});
      yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: "Done." });
      turn = Promise.withResolvers<string>();
      yield event(3, "turn.completed", { status: "completed" });
    },
    result: async () => ({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId }),
    snapshot: async () => ({
      backendKind: "mock", sessionId, identity,
      providerSessionId: "provider-session-stopped-box", cursor: null, activeTurnId: null,
      pendingRuntimeRequests: [], lineage: [],
    }),
    detachControllerForRestart: async () => { box.sessionDetaches += 1; },
    close: async () => {
      box.sessionCloses += 1;
      // A real Runner session close reaches its sandbox through the provider command path.
      await targetRunner.execute({ command: "paperclip-runner", args: ["session", "close"], cwd: "/workspace" });
    },
  };
  const backend: NativeSessionBackend = {
    descriptor: async () => ({
      kind: "mock", name: "retained-lease-shutdown-fixture", version: "1", capabilities,
      runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" },
    }),
    openSession: async input => {
      identity = input.identity;
      sourceInstanceId = runnerInstanceId;
      return session;
    },
    recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
  };
  return backend;
}

function leaseSnapshot(row: typeof environmentLeases.$inferSelect): EnvironmentLease {
  return {
    id: row.id,
    companyId: row.companyId,
    environmentId: row.environmentId,
    executionWorkspaceId: row.executionWorkspaceId,
    issueId: row.issueId,
    heartbeatRunId: row.heartbeatRunId,
    status: row.status,
    leasePolicy: row.leasePolicy,
    provider: row.provider,
    providerLeaseId: row.providerLeaseId,
    acquiredAt: row.acquiredAt,
    lastUsedAt: row.lastUsedAt,
    expiresAt: row.expiresAt,
    releasedAt: row.releasedAt,
    failureReason: row.failureReason,
    cleanupStatus: row.cleanupStatus,
    metadata: row.metadata,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  } as EnvironmentLease;
}

async function runFixture(input: {
  fixture: ReturnType<typeof nativeRestartFixture>;
  label: string;
  box: BoxState;
  standing: Standing;
}) {
  const fixture = input.fixture;
  const seeded = await fixture.seedRun(input.label);
  const { db, issueId, runId, native, preparedProfile } = seeded;
  const { companyId, agentId, runtimeRoot } = fixture.current;
  const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
  const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
  const execution = buildNativeExecutionInput({
    companyId,
    agentId,
    runId,
    provider: "codex",
    model: "test-model",
    issue: { id: issueId, identifier: null, title: issue!.title, description: null, workMode: "standard" },
    taskPrompt: "Finish the fixture task.",
    workspace: { id: runId, cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
    normalizedSessionId: native.normalizedSessionId,
    runtimeContext: nativeRuntimeContextFixture(),
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
    completionContract: {
      id: contract!.id,
      sha256: contract!.canonicalSha256,
      schemaVersion: "paperclip.completion-contract.v1",
      contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
    },
  });
  await db.update(heartbeatRuns).set({ runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution } })
    .where(eq(heartbeatRuns.id, runId));

  const environmentId = randomUUID();
  const environment = {
    id: environmentId,
    name: `Stopped sandbox environment ${input.label}`,
    driver: "sandbox",
    status: "active",
    config: {
      provider: "fake",
      image: "ubuntu:24.04",
      reuseLease: true,
      runnerLifecycleMode: "warm",
      runnerIdleTimeoutMs: 600_000,
    },
  } as const;
  await db.insert(environments).values({
    id: environment.id,
    name: environment.name,
    driver: environment.driver,
    status: environment.status,
    config: environment.config as never,
  });
  const providerLeaseId = "stopped-box-1";
  const leaseId = randomUUID();
  const now = new Date();
  await db.insert(environmentLeases).values({
    id: leaseId,
    companyId,
    environmentId,
    executionWorkspaceId: null,
    issueId,
    heartbeatRunId: runId,
    status: "active",
    leasePolicy: "reuse_by_environment",
    provider: "fake",
    providerLeaseId,
    acquiredAt: now,
    lastUsedAt: now,
    metadata: { driver: "sandbox", remoteCwd: "/workspace", sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId } },
  });
  const [leaseRow] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
  const runtime = environmentRuntimeService(db, { drivers: [fakeSandboxDriver(input.box)] });
  const target = await resolveEnvironmentExecutionTarget({
    db,
    companyId,
    adapterType: "paperclip_runner",
    environment: { id: environment.id, driver: environment.driver, config: environment.config as unknown as Record<string, unknown> },
    leaseId,
    leaseMetadata: leaseRow!.metadata,
    lease: leaseSnapshot(leaseRow!),
    environmentRuntime: runtime,
  });
  if (!target || target.kind !== "remote" || target.transport !== "sandbox" || !target.runner) {
    throw new Error("Fixture did not resolve a remote sandbox target with a provider runner");
  }

  const backend = fakeBackend(input.box, native.runnerInstanceId, runId, native.normalizedSessionId, native.normalizedSessionId, target.runner);
  const runResult = await executePaperclipNativeSession({
    db,
    execution,
    backend,
    runnerInstanceId: native.runnerInstanceId,
    runnerExecutionTarget: target,
    useRunnerd: true,
    runnerIngressAuthorized: true,
  });
  expect(runResult.exitCode).toBe(0);
  await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
    .where(eq(nativeRunFinalizations.runId, runId));
  // A finished warm run leaves its lease `retained` with a successful cleanup, and its sandbox running.
  const leases = environmentService(db);
  const kept = await leases.releaseLease(leaseId, "retained", { cleanupStatus: "success" });
  expect(kept).toMatchObject({ status: "retained", cleanupStatus: "success", releasedAt: null });
  expect(idleWarmNativeSessionOwners().some(entry => entry.runId === runId), "the finished run leaves an idle warm session").toBe(true);
  expect(input.box.state).toBe("RUNNING");

  // Another server process stopped the sandbox. This one still holds the session in its memory.
  if (input.standing !== "running") {
    input.box.state = "STOPPED";
    const termination = remoteTerminationReceipt(kept!, { providerLeaseId, state: "stopped" });
    expect(termination).toBeTruthy();
    await leases.releaseLease(leaseId, "released", { cleanupStatus: "success",
      ...(input.standing === "stopped_unconfirmed" ? {} : { remoteExecutionTermination: termination }) });
  }
  if (input.standing === "stopped_then_resumed") {
    // A later run has the same sandbox running again, under its own lease.
    input.box.state = "RUNNING";
    await db.insert(environmentLeases).values({ companyId, environmentId, executionWorkspaceId: null, issueId, heartbeatRunId: null,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId,
      acquiredAt: new Date(), lastUsedAt: new Date(), metadata: { driver: "sandbox", remoteCwd: "/workspace" } });
  }
  const before = { ...input.box };

  // The shutdown step as the server wires it: the idle sessions close inside the pre-drain budget.
  const log = { info: () => {}, error: () => {} };
  const enterShutdown = () => {};
  const recovery = createHeartbeatRecovery({} as Db, { enterShutdown } as Parameters<typeof createHeartbeatRecovery>[1]);
  const budget = createPreDrainShutdownBudget({ signal: "SIGTERM", budgetMs: 20_000, log });
  const coordinated = await coordinateHeartbeatSchedulerShutdown({
    signal: "SIGTERM",
    prepareHotRestartShutdown: async signal => {
      const preparation = await budget.run("hot_restart_prepare", abort =>
        recovery.prepareHotRestartShutdown(signal, undefined, abort));
      if (preparation.outcome === "completed") return preparation.value;
      if (preparation.outcome === "failed") throw preparation.error;
      throw new Error("hot-restart shutdown preparation timed out");
    },
    waitForHeartbeatSchedulerIdle: async () =>
      (await budget.stops.run("scheduler_idle", async () => true)).outcome === "completed",
    closeIdleSessions: async () => {
      await budget.run("idle_session_close", abort => recovery.closeIdleWarmSessionsForShutdown(abort));
    },
  });
  expect(coordinated.waitedForSchedulerIdle).toBe(true);
  expect(coordinated.preparationError).toBeNull();
  expect(idleWarmNativeSessionOwners().some(entry => entry.runId === runId), "no idle session is left behind").toBe(false);
  return {
    state: input.box.state,
    starts: input.box.starts - before.starts,
    commands: input.box.executeCalls - before.executeCalls,
    sessionCloses: input.box.sessionCloses - before.sessionCloses,
  };
}

describeEmbeddedPostgres("idle warm sessions when a server process stops", () => {
  const fixture = nativeRestartFixture();
  const stopServerWith = (standing: Standing) => runFixture({ fixture, label: standing.toUpperCase(), standing,
    box: { state: "RUNNING", starts: 0, resumes: 0, ingressStarts: 0, executeCalls: 0, sessionCloses: 0, sessionDetaches: 0 } });

  it("leaves a sandbox stopped that the provider confirmed as stopped", async () => {
    expect(await stopServerWith("stopped")).toEqual({ state: "STOPPED", starts: 0, commands: 0, sessionCloses: 0 });
  }, 120_000);

  it("still closes, and so saves, the idle session of a sandbox that runs", async () => {
    expect(await stopServerWith("running")).toEqual({ state: "RUNNING", starts: 0, commands: 1, sessionCloses: 1 });
  }, 120_000);

  it("closes as before when a later lease has the same sandbox running", async () => {
    expect(await stopServerWith("stopped_then_resumed")).toEqual({ state: "RUNNING", starts: 0, commands: 1, sessionCloses: 1 });
  }, 120_000);

  it("closes as before when no receipt proves the stop", async () => {
    expect(await stopServerWith("stopped_unconfirmed")).toMatchObject({ sessionCloses: 1, commands: 1 });
  }, 120_000);
});
