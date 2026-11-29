// Operator door cells: real Express, authorization, executor warm ownership and PostgreSQL.
// Only the provider execution boundary is scripted, as in native warm-session tests.
import { createHash, randomUUID } from "node:crypto";
import { NativeSessionCloseUnrecoverableError } from "../vendor/paperclip-runner/index.js";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import express, { Router } from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, companies, completionContracts, createDb, environmentLeases, environments,
  heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/error-handler.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";

const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../vendor/paperclip-runner/index.js", async original => ({
  ...await original<typeof import("../vendor/paperclip-runner/index.js")>(), executeNativeSession: provider.execute,
}));
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";

const endpoint = "/api/instance/warm-sessions/close";
describe("operator put-away cells", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();
  const scripts = new Map<string, (options: any) => Promise<unknown>>();
  const originalHome = process.env.PAPERCLIP_HOME;
  let routes: (database: ReturnType<typeof createDb>) => ReturnType<typeof Router>;
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "operator-put-away-"));
    process.env.PAPERCLIP_HOME = root;
    temporary = await startEmbeddedPostgresTestDatabase("operator-put-away-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Put-away regression", issuePrefix: "PAW" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Warm owner", adapterType: "paperclip_runner", status: "active" });
    await db.insert(environments).values({ id: environmentId, name: "Kept boxes", driver: "sandbox" });
    // On the unchanged base there is no door: all four cells must fail with 404,
    // rather than passing a stub of the close service or failing test collection.
    if (existsSync(new URL("./instance-warm-sessions.ts", import.meta.url))) {
      const path = new URL("./instance-warm-sessions.js", import.meta.url).href;
      routes = (await import(path)).instanceWarmSessionRoutes;
    } else routes = () => Router();
    provider.execute.mockImplementation(options => scripts.get(options.input.binding.runId)!(options));
  }, 120_000);
  afterEach(async () => { await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "cell cleanup" }); });
  afterAll(async () => {
    await temporary?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
    if (originalHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = originalHome;
  });

  function app(admin = true) {
    const application = express();
    application.use(express.json());
    application.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: "put-away-operator", companyIds: [companyId], isInstanceAdmin: admin };
      next();
    });
    application.use("/api", routes(db));
    application.use(errorHandler);
    return application;
  }
  async function audit(providerLeaseId: string, outcome: string) {
    const rows = await db.select().from(activityLog).where(and(eq(activityLog.action, "instance.warm_session.close"),
      eq(activityLog.entityId, providerLeaseId)));
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ actorType: "user", actorId: "put-away-operator", details: { environmentId, providerLeaseId, outcome } });
    expect(JSON.stringify(rows)).not.toContain("PRIVATE-CONVERSATION-CONTENT");
  }
  async function warm(label: string, busy = false, unsettled = false) {
    const runId = randomUUID(), issueId = randomUUID(), providerLeaseId = randomUUID();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: label, status: "in_progress", workMode: "standard", assigneeAgentId: agentId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running",
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: providerLeaseId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, runId, issueId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: label, description: null, prompt: "PRIVATE-CONVERSATION-CONTENT", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue, { revision: contract.revision }) }, interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, issueId, heartbeatRunId: runId,
      status: "retained", leasePolicy: "reuse_by_environment", provider: "fixture", providerLeaseId }).returning();
    const closed: string[] = [];
    let refuseSuspend = unsettled;
    const signals: string[] = [];
    let alive = true;
    const close = async ({ reason }: { reason: string }) => {
      closed.push(reason);
      if (refuseSuspend) throw new NativeSessionCloseUnrecoverableError({ runnerSuspended: false, runnerRetained: true,
        providerDrained: true, suspensionState: { commandStatus: "failed", runnerLifecycle: "ready", runnerIdentityMatches: true },
        proofWindowEnd: "suspend_not_completed" });
    };
    const sessionDirectory = createHash("sha256").update(native.normalizedSessionId).digest("hex");
    const stateDirectory = `${root}/.paperclip-runtime/paperclip-runner/sessions/${sessionDirectory}/runner`;
    const identity = `retainednonce\n522\n2026-11-16T00:47:54.000Z\n${native.runnerInstanceId}\nlinux:abcd-1234:100\n`;
    const runnerState = { runnerInstanceId: native.runnerInstanceId, runId, normalizedSessionId: native.normalizedSessionId,
      lifecycle: "ready", outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null, warmTransition: null };
    const encode = (value: string) => Buffer.from(value).toString("base64");
    const runner = { execute: async (request: { args?: string[] }) => {
      const result = { signal: null, pid: null, startedAt: null, timedOut: false, stdout: "", stderr: "" };
      const args = request.args ?? [], label = args[2] ?? "";
      if (label === "paperclip-runner-port-holders") return { ...result, exitCode: 0,
        stdout: `${stateDirectory}/runner-process.identity\t${encode(identity)}\t${encode(JSON.stringify(runnerState))}\n` };
      if (label === "paperclip-runner-port-holder-check" || label === "paperclip-runner-exit-check") {
        if (args[8]) { signals.push(args[8]); alive = false; return { ...result, exitCode: 0 }; }
        return { ...result, exitCode: alive ? 0 : 45 };
      }
      if (label === "paperclip-runner-session-inspect") return { ...result, exitCode: 0, stdout: JSON.stringify({
        state: { ...runnerState, settled: true }, markerPid: 522, markerRunnerIdMatchesState: true, procfs: true, unreadableProcesses: 0,
        processes: alive ? [{ pid: 522, state: "S", carriesRunnerId: true }] : [] }) };
      return { ...result, exitCode: 1 };
    } };

    let finish!: () => void, entered!: () => void;
    const gate = new Promise<void>(resolve => { finish = resolve; });
    const ready = new Promise<void>(resolve => { entered = resolve; });
    scripts.set(runId, async options => {
      await options.onSession({ close });
      entered();
      if (busy) await gate;
      const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT,
        completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: execution.completionContract.contract.revision } };
      await options.controlPlane.openRun({ identity: { companyId, agentId, runId, issueId, sessionId: native.normalizedSessionId }, backendKind: "mock", sourceInstanceId: native.runnerInstanceId });
      await options.controlPlane.completeRun({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: native.turnId });
      return { result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: native.turnId, normalizedSessionId: native.normalizedSessionId,
        providerSessionId: `same-conversation-${label}`, driverKind: "codex_app_server", driverVersion: "fixture", nativeEventCount: 0, highestContiguousSourceSeq: 0, usage: null };
    });
    const running = executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
      backend: { descriptor: async () => { throw new Error("Unexpected provider descriptor"); }, openSession: async () => { throw new Error("Unexpected provider launch"); } },
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, remoteCwd: root, leaseId: lease.id,
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId }, ...(unsettled ? { runner } : {}) } });
    // Race against failure so fixture setup cannot hang when the executor refuses.
    await Promise.race([ready, running.then(() => { throw new Error("Provider session was not published"); })]);
    if (!busy) expect((await running).exitCode).toBe(0);
    return { providerLeaseId, lease, closed, finish, running, signals, allowClose: () => { refuseSuspend = false; }, runId };
  }

  it("(5) refuses a finished owner's unsettled close without TERM/KILL or a false checkpoint claim", async () => {
    const owner = await warm("unsettled-finished", false, true);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, owner.runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, owner.runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.executionRunId, owner.runId));
    try {
      const response = await request(app()).post(endpoint).send({ environmentId, providerLeaseId: owner.providerLeaseId });
      expect(owner.signals).toEqual([]);
      expect(response.body).toMatchObject({ outcome: "failed", closed: 0, busy: 0, failed: 1,
        lease: { status: "retained", hasStopAndRetainReceipt: false } });
      await audit(owner.providerLeaseId, "failed");
    } finally { owner.allowClose(); }
  });
  it("(1) closes exactly the selected settled warm session and keeps the other", async () => {
    const first = await warm("chosen"), other = await warm("untouched");
    const response = await request(app()).post(endpoint).send({ environmentId, providerLeaseId: first.providerLeaseId });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(response.body).toMatchObject({ outcome: "closed", closed: 1, busy: 0, failed: 0, failures: [],
      lease: { id: first.lease.id, status: "retained", hasStopAndRetainReceipt: false } });
    expect(first.closed).toEqual(["operator put-away before restart"]);
    expect(other.closed).toEqual([]);
    expect(await closeWarmNativeSessionsForEnvironment({ environmentId, providerLeaseId: other.providerLeaseId, reason: "other still warm" }))
      .toEqual({ closed: 1, busy: 0, failed: 0, failures: [] });
    await audit(first.providerLeaseId, "closed");
  });
  it("(2) refuses a busy session without stopping or fencing it", async () => {
    const owner = await warm("busy", true);
    try {
      const response = await request(app()).post(endpoint).send({ environmentId, providerLeaseId: owner.providerLeaseId });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(response.body).toMatchObject({ outcome: "busy", closed: 0, busy: 1, failed: 0 });
      expect(owner.closed).toEqual([]);
      await audit(owner.providerLeaseId, "busy");
    } finally { owner.finish(); await owner.running; }
    expect(owner.closed).toEqual([]);
  });
  it("(3) refuses a non-admin with 403 and leaves the warm owner alone", async () => {
    const owner = await warm("non-admin");
    const response = await request(app(false)).post(endpoint).send({ environmentId, providerLeaseId: owner.providerLeaseId });
    expect(response.status).toBe(403);
    expect(owner.closed).toEqual([]);
    await audit(owner.providerLeaseId, "forbidden");
  });
  it("(4) reports not_warm_here for an unknown lease without closing another owner", async () => {
    const owner = await warm("unknown-neighbor"), providerLeaseId = randomUUID();
    const response = await request(app()).post(endpoint).send({ environmentId, providerLeaseId });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(response.body).toEqual({ outcome: "not_warm_here", closed: 0, busy: 0, failed: 0, failures: [], lease: null });
    expect(owner.closed).toEqual([]);
    await audit(providerLeaseId, "not_warm_here");
  });
});
