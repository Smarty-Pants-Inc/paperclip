// Fork-only: a Pi run quarantined after a lost sandbox monitor stays held by
// runner ownership even after History covers its session, so the board's Stop
// cannot settle it or release the task.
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

const sha = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");

function boardApp(db: Awaited<ReturnType<typeof nativeRestartFixture>["seedRun"]>["db"], companyId: string) {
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

describeEmbeddedPostgres("Pi monitor loss after history coverage", () => {
  const environment = nativeRestartFixture();

  it("a quarantined Pi run settles and unlocks its task after history coverage when the board presses Stop", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(`pi-stop-after-cover-${randomUUID()}`);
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

    // Drive the real native session path until the Runner loses its sandbox monitor after turn start.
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

    const [{ table }] = await db.execute<{ table: string | null }>(
      sql`select to_regclass('public.pi_custody_debts')::text as table`,
    );
    if (table) {
      // The monitor-loss run is held for History coverage.
      const [held] = await db.execute<{ epoch: string; status: string; evidence: Record<string, unknown> }>(
        sql`select epoch, status, evidence from pi_custody_debts where lease_id = ${leaseId} and provider_lease_id = ${providerLeaseId}`,
      ).then(rows => rows);
      expect(held).toMatchObject({ status: "open" });
      const evidence = held!.evidence;
      const runs = evidence.runs as Array<{
        runId: string; agentId: string; normalizedSessionId: string; sessionIds?: string[]; lastTurnAt?: string;
      }>;
      expect(runs.length).toBeGreaterThan(0);

      // Confirm the stop-only cleanup receipt so History can cover the stopped box.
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
      const [stopped] = await db.execute<{ evidence: Record<string, unknown> }>(
        sql`select evidence from pi_custody_debts where lease_id = ${leaseId} and provider_lease_id = ${providerLeaseId}`,
      ).then(rows => rows);
      expect(stopped!.evidence.stopOperationId).toBe(stopOperationId);

      // Make the real History store cover every session on this stopped box.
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
      const leaseCompany = companyId, leaseBox = providerLeaseId, leaseRowId = leaseId;
      const epoch = held!.epoch, runIds = evidence.runIds as string[];
      const debtId = createHash("sha256").update(JSON.stringify([leaseCompany, leaseBox, leaseRowId, epoch])).digest("hex");
      const scope = { companyId: leaseCompany, box: leaseBox, leaseId: leaseRowId, generation: epoch, runIds, debtId };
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
      process.env.PAPERCLIP_PI_CUSTODY_KEYS = JSON.stringify({ [leaseCompany]: { kid: "fixture", key: "fixture-key" } });
      try {
        const workerPath = "../services/pi-custody-worker.js";
        const { sweepPiCustody } = await import(/* @vite-ignore */ workerPath) as { sweepPiCustody: (db: unknown) => Promise<void> };
        await sweepPiCustody(db);
        await sweepPiCustody(db);
      } finally {
        endpoint.close();
        if (oldUrl === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_URL; else process.env.PAPERCLIP_PI_CUSTODY_URL = oldUrl;
        if (oldKeys === undefined) delete process.env.PAPERCLIP_PI_CUSTODY_KEYS; else process.env.PAPERCLIP_PI_CUSTODY_KEYS = oldKeys;
      }
      const [covered] = await db.execute<{ status: string; evidence: Record<string, unknown> }>(
        sql`select status, evidence from pi_custody_debts where lease_id = ${leaseId} and provider_lease_id = ${providerLeaseId}`,
      ).then(rows => rows);
      expect(covered).toMatchObject({ status: "covered" });
    }

    // Press Stop as the board through the real route.
    const response = await request(boardApp(db, companyId))
      .post(`/api/heartbeat-runs/${runId}/cancel`)
      .send({});

    // The run must settle, the task must be unlocked, and the trace must be kept.
    const [run] = await db.select({
      status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt, errorCode: heartbeatRuns.errorCode,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [task] = await db.select({
      executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId, status: issues.status,
    }).from(issues).where(eq(issues.id, issueId));
    const [trace] = await db.select({
      id: providerTraceRecords.id, deletedAt: providerTraceRecords.deletedAt,
    }).from(providerTraceRecords).where(eq(providerTraceRecords.id, traceId));
    expect(response.status, `Stop route answered ${response.status}: ${JSON.stringify(response.body)}`).toBe(200);
    expect(run?.finishedAt, `run stayed ${run?.status} (${run?.errorCode}); task executionRunId=${task?.executionRunId}, checkoutRunId=${task?.checkoutRunId}; Stop answered ${response.status}`).not.toBeNull();
    expect(["failed", "cancelled", "timed_out", "interrupted"]).toContain(run?.status);
    expect(task, "task execution lock").toMatchObject({ executionRunId: null, checkoutRunId: null });
    expect(trace, "provider trace must stay").toMatchObject({ id: traceId, deletedAt: null });
  }, 90_000);
});
