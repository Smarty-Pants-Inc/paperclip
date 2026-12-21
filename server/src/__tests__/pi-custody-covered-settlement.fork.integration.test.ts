// Fork-only follow-on: after history coverage, a quarantined Pi run settles and
// releases its task. A debt that is still open or pinned must keep it held.
import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  completionContracts,
  environmentLeases,
  environments,
  heartbeatRuns,
  issues,
  piCustodyDebts,
  providerTraceRecords,
} from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/index.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { createNativeSessionBackend } from "../vendor/paperclip-runner/index.js";
import { executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";

type Transport = ReturnType<NonNullable<NonNullable<Parameters<typeof createNativeSessionBackend>[1]>["codexTransportFactory"]>>;
const { FakeCodexTransport } = await import(new URL("../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url).href) as {
  FakeCodexTransport: new () => Transport & { queue: { fail(error: Error): void; closed: boolean }; calls: { method: string }[] };
};
type Fixture = ReturnType<typeof nativeRestartFixture>;

const sha = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");

function boardApp(db: Awaited<ReturnType<Fixture["seedRun"]>["db"]>, companyId: string) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = {
      type: "board",
      userId: "local-board",
      companyIds: [companyId],
      source: "local_implicit",
      isInstanceAdmin: true,
    };
    next();
  });
  app.use("/api", agentRoutes(db));
  app.use(errorHandler);
  return app;
}

async function seedQuarantinedPiRun(environment: Fixture) {
  const { companyId, agentId, runtimeRoot } = environment.current;
  const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(`pi-covered-${randomUUID()}`);
  const leaseId = randomUUID(), providerLeaseId = `bx_${leaseId.slice(0, 8)}`, environmentId = randomUUID();
  const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1",
    binding: { companyId, agentId, issueId, runId, executionWorkspaceId: randomUUID() },
    provider: { kind: "pi_rpc", model: "test/model" },
    task: { identifier: "SUPERVISION", title: "Continue", description: null, prompt: "Continue this task.", workMode: "standard" },
    workspace: { cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
    session: {
      normalizedSessionId: native.normalizedSessionId,
      driverKind: "pi_rpc",
      protocolVersion: 1,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
    },
    completionContract: {
      id: contract!.id,
      sha256: contract!.canonicalSha256,
      schemaVersion: "paperclip.completion-contract.v1",
      contract: { ...contract!.contractJson, revision: String(contract!.revision) },
    } as NativeExecutionInputV1["completionContract"],
    interactionResponses: [],
    credentialBindings: [],
  };
  await db.insert(environments).values({ id: environmentId, name: `sandbox-${leaseId}`, driver: "sandbox", config: { provider: "boat" } });
  await db.insert(environmentLeases).values({
    id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId,
    provider: "boat", providerLeaseId, status: "active", leasePolicy: "reuse_by_environment",
    metadata: { agentId, pluginId: randomUUID(), sandboxProviderPlugin: true },
  });
  await db.update(heartbeatRuns)
    .set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution } })
    .where(eq(heartbeatRuns.id, runId));
  const traceId = randomUUID();
  await db.insert(providerTraceRecords).values({
    id: traceId, companyId, runId, status: "complete", provider: "pi_rpc",
    traceRef: `${randomUUID()}.ndjson`, frameCount: 1, byteCount: 64,
    digest: "a".repeat(64), requestedBy: "fixture",
    expiresAt: new Date(Date.now() + 24 * 60 * 60_000),
  });

  const transport = new FakeCodexTransport();
  const backend = createNativeSessionBackend(execution, {
    runnerInstanceId: native.runnerInstanceId,
    workingDirectoryAuthority: "remote_runner",
    environment: { PAPERCLIP_WORKSPACE_CWD: runtimeRoot },
    codexTransportFactory: () => transport,
  });
  const originalRequest = transport.request.bind(transport);
  transport.request = async (method, params) => {
    const result = await originalRequest(method, params);
    if (method === "thread/start" || method === "thread/resume") {
      return { ...result, cwd: runtimeRoot, thread: { ...result.thread as object, cwd: runtimeRoot } };
    }
    if (method === "turn/start") {
      setImmediate(() => transport.queue.fail(new Error(
        "runner_process_termination_unconfirmed: runnerd process supervision failed: Boat command result_unconfirmed, evidence=unknown (possibly ran).",
      )));
    }
    return result;
  };
  await executePaperclipNativeSession({
    db,
    execution,
    runnerInstanceId: native.runnerInstanceId,
    backend,
    runnerExecutionTarget: {
      kind: "remote", transport: "sandbox", remoteCwd: runtimeRoot, environmentId, leaseId,
      providerKey: "boat", sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
    } as never,
  }).catch(() => undefined);
  const [held] = await db.execute<{ epoch: string; status: string; evidence: Record<string, unknown> }>(
    sql`select epoch, status, evidence from pi_custody_debts where lease_id = ${leaseId} and provider_lease_id = ${providerLeaseId}`,
  ).then(rows => rows);
  expect(held).toMatchObject({ status: "open" });
  return { db, companyId, agentId, runtimeRoot, runId, issueId, leaseId, providerLeaseId, traceId, held: held! };
}

async function confirmStopReceipt(db: Awaited<ReturnType<Fixture["seedRun"]>["db"]>, leaseId: string, providerLeaseId: string) {
  const stopOperationId = `stop_${randomUUID()}`;
  const dispatchedAt = new Date().toISOString();
  await heartbeatService(db, {
    environmentRuntime: {
      retryPendingSandboxTeardown: async ({ lease }: { lease: typeof environmentLeases.$inferSelect }) => {
        if (lease.id !== leaseId || lease.providerLeaseId !== providerLeaseId) throw new Error("unrelated_sandbox");
        return { providerLeaseId, state: "stopped", stopOperationId, dispatchedAt };
      },
    } as unknown as HeartbeatEnvironmentRuntime,
  }).sweepPendingCleanupLeases({ backoffMs: 0 });
  return { stopOperationId, dispatchedAt };
}

async function startHistoryEndpoint(f: Awaited<ReturnType<typeof seedQuarantinedPiRun>>, stopOperationId: string) {
  const { db, companyId, leaseId, providerLeaseId, held } = f;
  const evidence = held.evidence;
  const runs = evidence.runs as Array<{
    runId: string; agentId: string; normalizedSessionId: string; sessionIds?: string[]; lastTurnAt?: string;
  }>;
  const acquiredMs = Date.parse(String(evidence.acquiredAt));
  const lastTurnMs = Math.max(0, ...runs.map(run => run.lastTurnAt ? Date.parse(run.lastTurnAt) : 0));
  const completedMs = Math.max(Date.now(), acquiredMs, lastTurnMs) + 1_000;
  const requestedAt = new Date(acquiredMs).toISOString();
  const completedAt = new Date(completedMs).toISOString();
  const stoppedAt = new Date(completedMs + 1_000).toISOString();
  const pin = {
    sandboxId: providerLeaseId, snapshotId: randomUUID(), generation: 1,
    requestedAt, completedAt, stoppedAt, stopOperationId,
  };
  const sessionIds = new Set<string>();
  for (const run of runs) {
    sessionIds.add(run.normalizedSessionId);
    for (const id of run.sessionIds ?? []) sessionIds.add(id);
  }
  const sessions = [...sessionIds].map(sessionId => {
    const owner = runs.find(run => run.normalizedSessionId === sessionId || run.sessionIds?.includes(sessionId))!;
    return {
      sessionId, agentId: owner.agentId, end: 0, bytes: 4,
      throughSha256: sha(Buffer.alloc(0)), sha256: sha(Buffer.from("seed")),
      receiptVersionId: randomUUID(), payloadVersionId: randomUUID(), reservations: [],
    };
  });
  const epoch = held.epoch, runIds = evidence.runIds as string[];
  const debtId = createHash("sha256").update(JSON.stringify([companyId, providerLeaseId, leaseId, epoch])).digest("hex");
  const scope = { companyId, box: providerLeaseId, leaseId, generation: epoch, runIds, debtId };
  let pinnedSent = false;
  const endpoint = createServer((req, res) => {
    req.resume();
    if (req.method === "POST") {
      res.writeHead(202, { "content-type": "application/json" })
        .end(JSON.stringify({ debtId, generation: epoch }));
      return;
    }
    const body = pinnedSent
      ? { ...scope, pin, state: "covered", covered: true, sessions }
      : (pinnedSent = true, { ...scope, pin, state: "pinned" });
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(body));
  });
  endpoint.listen(0, "127.0.0.1");
  await once(endpoint, "listening");
  const oldUrl = process.env.PAPERCLIP_PI_CUSTODY_URL, oldKeys = process.env.PAPERCLIP_PI_CUSTODY_KEYS;
  process.env.PAPERCLIP_PI_CUSTODY_URL = `http://127.0.0.1:${(endpoint.address() as { port: number }).port}/v1/pi-custody`;
  process.env.PAPERCLIP_PI_CUSTODY_KEYS = JSON.stringify({ [companyId]: { kid: "fixture", key: "fixture-key" } });
  const workerPath = "../services/pi-custody-worker.js";
  const { sweepPiCustody } = await import(/* @vite-ignore */ workerPath) as { sweepPiCustody: (db: unknown) => Promise<void> };
  const sweep = async () => { await sweepPiCustody(db); };
  const close = () => {
    endpoint.close();
    if (oldUrl === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_URL; else process.env.PAPERCLIP_PI_CUSTODY_URL = oldUrl;
    if (oldKeys === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_KEYS; else process.env.PAPERCLIP_PI_CUSTODY_KEYS = oldKeys;
  };
  return { sweep, close };
}

async function readState(db: Awaited<ReturnType<Fixture["seedRun"]>["db"]>, runId: string, issueId: string, leaseId: string, traceId: string) {
  const [run] = await db.select({
    status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
    errorCode: heartbeatRuns.errorCode, nativePhase: heartbeatRuns.nativePhase,
  }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  const [task] = await db.select({
    executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId, status: issues.status,
  }).from(issues).where(eq(issues.id, issueId));
  const [trace] = await db.select({ id: providerTraceRecords.id, deletedAt: providerTraceRecords.deletedAt })
    .from(providerTraceRecords).where(eq(providerTraceRecords.id, traceId));
  const [debt] = await db.select({ status: piCustodyDebts.status, evidence: piCustodyDebts.evidence })
    .from(piCustodyDebts).where(eq(piCustodyDebts.leaseId, leaseId));
  return { run: run!, task: task!, trace: trace!, debt: debt! };
}

describeEmbeddedPostgres("Pi custody coverage settles a quarantined run", () => {
  const environment = nativeRestartFixture();

  it("settles and unlocks the quarantined run when the custody worker covers its debt without a Stop", async () => {
    const f = await seedQuarantinedPiRun(environment);
    const { stopOperationId } = await confirmStopReceipt(f.db, f.leaseId, f.providerLeaseId);
    const history = await startHistoryEndpoint(f, stopOperationId);
    try {
      await history.sweep();
      const pinned = await readState(f.db, f.runId, f.issueId, f.leaseId, f.traceId);
      expect(pinned.debt).toMatchObject({ status: "open" });
      expect(pinned.debt.evidence.pin).toBeTruthy();
      expect(pinned.run).toMatchObject({ status: "running", finishedAt: null });
      expect(pinned.task).toMatchObject({ executionRunId: f.runId, checkoutRunId: null });

      await history.sweep();
    } finally {
      history.close();
    }

    const state = await readState(f.db, f.runId, f.issueId, f.leaseId, f.traceId);
    expect(state.debt).toMatchObject({ status: "covered" });
    expect(state.run.finishedAt).not.toBeNull();
    expect(state.run.status).toBe("failed");
    expect(state.task).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null });
    expect(state.trace).toMatchObject({ id: f.traceId, deletedAt: null });
  }, 90_000);

  it("keeps the quarantined run held while the debt is open when the board presses Stop", async () => {
    const f = await seedQuarantinedPiRun(environment);
    await confirmStopReceipt(f.db, f.leaseId, f.providerLeaseId);

    const response = await request(boardApp(f.db, f.companyId))
      .post(`/api/heartbeat-runs/${f.runId}/cancel`)
      .send({});

    const state = await readState(f.db, f.runId, f.issueId, f.leaseId, f.traceId);
    expect(response.status, `Stop route answered ${response.status}: ${JSON.stringify(response.body)}`).toBe(200);
    expect(state.debt).toMatchObject({ status: "open" });
    expect(state.run).toMatchObject({ status: "running", finishedAt: null, errorCode: "native_runner_exit_unverified" });
    expect(state.task).toMatchObject({ executionRunId: f.runId, checkoutRunId: null });
    expect(state.trace).toMatchObject({ id: f.traceId, deletedAt: null });
  }, 90_000);

  it("keeps the quarantined run held while the debt is pinned when the board presses Stop", async () => {
    const f = await seedQuarantinedPiRun(environment);
    const { stopOperationId } = await confirmStopReceipt(f.db, f.leaseId, f.providerLeaseId);
    const history = await startHistoryEndpoint(f, stopOperationId);
    try {
      await history.sweep();
    } finally {
      history.close();
    }
    const pinned = await readState(f.db, f.runId, f.issueId, f.leaseId, f.traceId);
    expect(pinned.debt).toMatchObject({ status: "open" });
    expect(pinned.debt.evidence.pin).toBeTruthy();

    const response = await request(boardApp(f.db, f.companyId))
      .post(`/api/heartbeat-runs/${f.runId}/cancel`)
      .send({});

    const state = await readState(f.db, f.runId, f.issueId, f.leaseId, f.traceId);
    expect(response.status, `Stop route answered ${response.status}: ${JSON.stringify(response.body)}`).toBe(200);
    expect(state.debt).toMatchObject({ status: "open" });
    expect(state.run).toMatchObject({ status: "running", finishedAt: null, errorCode: "native_runner_exit_unverified" });
    expect(state.task).toMatchObject({ executionRunId: f.runId, checkoutRunId: null });
    expect(state.trace).toMatchObject({ id: f.traceId, deletedAt: null });
  }, 90_000);

  it("lets the board Stop settle the run when its debt is already covered", async () => {
    const f = await seedQuarantinedPiRun(environment);
    await confirmStopReceipt(f.db, f.leaseId, f.providerLeaseId);
    await f.db.update(piCustodyDebts).set({ status: "covered", dueAt: null, updatedAt: new Date() })
      .where(eq(piCustodyDebts.epoch, f.held.epoch));

    const response = await request(boardApp(f.db, f.companyId))
      .post(`/api/heartbeat-runs/${f.runId}/cancel`)
      .send({});

    const state = await readState(f.db, f.runId, f.issueId, f.leaseId, f.traceId);
    expect(response.status, `Stop route answered ${response.status}: ${JSON.stringify(response.body)}`).toBe(200);
    expect(state.run.finishedAt).not.toBeNull();
    expect(["failed", "cancelled", "timed_out", "interrupted"]).toContain(state.run.status);
    expect(state.task).toMatchObject({ executionRunId: null, checkoutRunId: null });
    expect(state.trace).toMatchObject({ id: f.traceId, deletedAt: null });
  }, 90_000);
});
