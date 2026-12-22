// Fork-only proof on the production path. Heartbeat selects, builds and launches everything itself: no backend
// factory, and nothing here writes Runner or provider state. The sandbox provider is a directory whose commands are
// real processes. Releasing a lease deletes that directory, so only the store can bring the conversation back.
import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { chmod, cp, mkdir, readdir, readFile, stat, writeFile } from "node:fs/promises";
import https, { createServer as createHttpsServer } from "node:https";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname, join, relative } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, asc, eq, sql } from "drizzle-orm";
import WebSocket, { WebSocketServer, type RawData } from "ws";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT, type RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { agents, agentTaskSessions, agentWakeupRequests, chatActions, companies, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns,
  issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { PluginSyncOperation } from "@paperclipai/plugin-sdk";
import type { EnvironmentLease } from "@paperclipai/shared";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { runnerPrpWebSocketInternals, setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "../../services/environment-runtime.js";
import { environmentService } from "../../services/environments.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { findNativeChatWorkspaceScope, materializeNativeChatTaskRoot } from "../../services/native-runtime/native-chat-workspace.js";
import { removeNativeHarnessBackup } from "../../services/native-runtime/native-harness-backup-cleanup.js";
import { nativeProviderRecoveryEvidence, scopedRunnerdStateRoot } from "../../services/native-runtime/native-session-executor.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { defaultCapabilityRunnerdBinary, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { createIsolatedTestHome } from "../helpers/isolated-test-home.js";
import { createMaintenanceS3Boundary } from "../helpers/maintenance/s3-boundary.js";
import { fakeCodexAppServer, realProcessIt } from "../helpers/native-restart.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";
import { describeEmbeddedPostgres } from "./providers.js";

describeEmbeddedPostgres("a chat Retry restores its conversation on the production path", () => {
  const h = createChatChannelHarness();
  const rf = createRetryFixtures(h, createGitHubHarness(h));
  const server = createServer(), store = createMaintenanceS3Boundary();
  const sockets = new Set<WebSocket>(), websocket = new WebSocketServer({ noServer: true });
  let isolated: ReturnType<typeof createIsolatedTestHome> | undefined;
  let ingress: https.Server, oldCAs: string[] = [], oldAgent = https.globalAgent;
  type Box = { id: string; root: string };
  const boxes = new Map<string, Box>();

  beforeAll(async () => {
    registerLocalRuntimeApiServer(server);
    await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
    setupRunnerPrpWebSocketServer(server);
    await new Promise<void>(done => store.server.listen(0, "127.0.0.1", done));
    const tls = createIsolatedTestHome(), key = join(tls.home, "tls.key"), certificate = join(tls.home, "tls.crt");
    execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", certificate,
      "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
    ingress = createHttpsServer({ key: readFileSync(key), cert: readFileSync(certificate) });
    oldCAs = getCACertificates("default"); oldAgent = https.globalAgent;
    const certificates = [...oldCAs, readFileSync(certificate, "utf8")];
    setDefaultCACertificates(certificates); https.globalAgent = new https.Agent({ ca: certificates });
    tls.cleanup();
    // The provider's authenticated preview address: TLS in front of the Runner's fixed ingress port.
    // The port is part of the saved Runner authority, so it is not remapped: this suite needs it free on the machine.
    ingress.on("upgrade", (request, socket, head) => {
      const [, id, ...path] = (request.url ?? "").split("/");
      const box = boxes.get(id!);
      if (!box || request.headers["x-fixture-preview-token"] !== "fixture-preview") { socket.destroy(); return; }
      websocket.handleUpgrade(request, socket, head, front => {
        const back = new WebSocket(`ws://127.0.0.1:${PAPERCLIP_RUNNER_INGRESS_PORT}/${path.join("/")}`, { perMessageDeflate: false });
        const pending: Array<{ data: RawData; binary: boolean }> = [];
        sockets.add(front); sockets.add(back);
        front.on("message", (data, binary) => { if (back.readyState === WebSocket.OPEN) back.send(data, { binary }); else pending.push({ data, binary }); });
        back.on("open", () => { for (const message of pending.splice(0)) back.send(message.data, { binary: message.binary }); });
        back.on("message", (data, binary) => { if (front.readyState === WebSocket.OPEN) front.send(data, { binary }); });
        front.on("close", () => { sockets.delete(front); back.terminate(); }); back.on("close", () => { sockets.delete(back); front.terminate(); });
        front.on("error", () => back.terminate()); back.on("error", () => front.terminate());
      });
    });
    await new Promise<void>(done => ingress.listen(0, "127.0.0.1", done));
  });
  afterEach(async () => {
    for (const box of [...boxes.values()]) await destroy(box);
    vi.unstubAllEnvs();
    isolated?.cleanup();
    isolated = undefined;
  });
  afterAll(async () => {
    runnerPrpWebSocketInternals.resetForTests();
    for (const socket of sockets) socket.terminate();
    https.globalAgent.destroy(); https.globalAgent = oldAgent; setDefaultCACertificates(oldCAs);
    for (const listener of [server, store.server, ingress]) {
      listener?.closeAllConnections();
      await new Promise<void>(done => listener ? listener.close(() => done()) : done());
    }
  });

  /** Stop every process that names or works in the box, then delete its files. */
  async function destroy(box: Box) {
    for (const pid of readdirSync("/proc").filter(name => /^[1-9]\d*$/.test(name)).map(Number)) {
      try { if (pid !== process.pid && readFileSync(`/proc/${pid}/cmdline`, "utf8").includes(box.root)) process.kill(pid, "SIGKILL"); }
      catch { /* already gone */ }
    }
    boxes.delete(box.id);
    await removeNativeHarnessBackup(box.root);
  }

  async function start() {
    const db = h.db as Db;
    isolated = createIsolatedTestHome();
    const root = isolated.home, calls = join(root, "provider-calls"), codex = join(root, "codex");
    vi.stubEnv("PAPERCLIP_HOME", root);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "state"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    for (const [name, value] of Object.entries({ PROVIDER: "s3", S3_REGION: "us-east-1", S3_BUCKET: "maintenance-test", S3_PREFIX: `store-${randomUUID()}`,
      S3_FORCE_PATH_STYLE: "true", S3_ENDPOINT: `http://127.0.0.1:${(store.server.address() as AddressInfo).port}` })) vi.stubEnv(`PAPERCLIP_STORAGE_${name}`, value);
    vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
    // The provider fixture keeps its thread in CODEX_HOME, refuses to resume a thread it has no file for, and logs outside the box.
    await writeFile(codex, `#!/bin/sh\nif [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi\nexec '${fakeCodexAppServer}' --state-file-in-codex-home --require-existing-resume-state --durable-turn-ids --call-log '${calls}' "$@"\n`, { mode: 0o755 });

    registerAssignedMcpGateway(db, createToolGatewayService(db));
    const fixture = await h.seedCompany();
    const { companyId, assignedAgentId: agentId } = fixture;
    const environmentId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: "Disposable box", driver: "sandbox", config: { provider: "fake", image: "fixture:box", reuseLease: false } });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ defaultEnvironmentId: environmentId,
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" } }).where(eq(agents.id, agentId));
    const service = environmentService(db);
    const boxOf = (lease: EnvironmentLease) => {
      const box = boxes.get(lease.providerLeaseId ?? "");
      if (!box) throw new Error("The box is gone");
      return box;
    };
    /** The provider's file transfer. Both sides are directories of this machine. */
    const transfer = async (input: { lease: EnvironmentLease; operations: PluginSyncOperation[] }) => {
      boxOf(input.lease);
      const operations = [];
      for (const { operationId, files, postUploadCommands = [] } of input.operations) {
        let bytesTransferred = 0;
        for (const file of files) {
          await mkdir(dirname(file.targetPath), { recursive: true });
          await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", preserveTimestamps: true, verbatimSymlinks: true,
            filter: path => !(file.exclude ?? []).some(entry => `${relative(file.sourcePath, path)}/`.startsWith(`${entry}/`)) });
          if (file.kind === "file") { if (file.mode !== undefined) await chmod(file.targetPath, file.mode); bytesTransferred += (await stat(file.targetPath)).size; }
        }
        for (const { command } of postUploadCommands) execFileSync("sh", ["-c", command], { cwd: boxOf(input.lease).root });
        operations.push({ operationId, filesTransferred: files.length, bytesTransferred });
      }
      return { operations };
    };
    const environmentRuntime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox",
      acquireRunLease: async input => {
        const id = randomUUID(), box = { id, root: join(root, "box") };
        // Every box shows its work at the same path, and only one exists at a time: this creates an empty one.
        await mkdir(box.root, { mode: 0o700 });
        boxes.set(id, box);
        return service.acquireLease({ companyId: input.companyId, environmentId: input.environment.id, issueId: input.issueId,
          executionWorkspaceId: input.executionWorkspaceId, heartbeatRunId: input.heartbeatRunId, leasePolicy: "ephemeral", provider: "fake", providerLeaseId: id,
          metadata: { driver: "sandbox", agentId: input.agentId, remoteCwd: box.root, sandboxLeaseAcquisition: { outcome: "created" } } });
      },
      releaseRunLease: async input => {
        const box = boxes.get(input.lease.providerLeaseId ?? "");
        if (box) await destroy(box);
        return service.releaseLease(input.lease.id, input.status, { cleanupStatus: "success" });
      },
      realizeWorkspace: async input => ({ cwd: boxOf(input.lease).root, metadata: { remoteCwd: boxOf(input.lease).root } }),
      execute: async input => {
        const box = boxOf(input.lease), startedAt = new Date().toISOString();
        const child = spawn(input.command, input.args ?? [], { cwd: input.cwd ?? box.root, timeout: input.timeoutMs,
          env: { PATH: `${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`, HOME: box.root, TMPDIR: "/tmp", ...input.env } });
        const out: Buffer[] = [], err: Buffer[] = [];
        child.stdout.on("data", bytes => out.push(bytes)); child.stderr.on("data", bytes => err.push(bytes));
        child.stdin.on("error", () => undefined); child.stdin.end(input.stdin ?? "");
        const exitCode = await new Promise<number>(done => { child.once("error", () => done(127)); child.once("close", code => done(code ?? 1)); });
        return { exitCode, signal: child.signalCode, timedOut: child.signalCode === "SIGTERM", pid: child.pid, startedAt,
          stdout: Buffer.concat(out).toString("utf8"), stderr: Buffer.concat(err).toString("utf8") };
      },
      supportsSync: () => true, syncIn: transfer, syncOut: transfer,
      getRunnerIngressEndpoint: async input => {
        const endpoint = async (): Promise<RunnerIngressEndpoint> => ({ kind: "authenticated_websocket", generation: input.lease.id,
          websocketUrl: `wss://127.0.0.1:${(ingress.address() as AddressInfo).port}/${boxOf(input.lease).id}${input.path}`,
          secretHeaders: [{ name: "X-Fixture-Preview-Token", value: "fixture-preview" }], refresh: endpoint, close: async () => {} });
        return endpoint();
      },
      resolveCapabilities: async () => ({ ...classifyEnvironmentCapabilities({ verifiedMethods: ["environmentExecute", "environmentSyncIn", "environmentSyncOut"], declared: null, narrowing: null }),
        runnerWebSocketIngress: true }),
    }] });
    let paused = true;
    const heartbeat = heartbeatService(db, { environmentRuntime, runStartHandover: { isYielding: () => paused, refreshIfStale: () => null },
      runtimeEnv: { ...process.env, PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: defaultCapabilityRunnerdBinary(), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: codex } });
    const configured = await h.configuredSlackEndpoint(fixture, { wakeup: heartbeat.wakeup });
    const f = await rf.safeNativeProgressFixture("slack", "91", "channel", undefined, true, false, false, false, { fixture, configured, suffix: "91" });
    const issueId = f.conversation.issueId;
    // The task's own durable workspace, as the previous turns of a chat leave it.
    const workspace = await findNativeChatWorkspaceScope(db, { companyId, agentId, issueId, adapterType: "paperclip_runner", environmentDriver: "local" });
    const cwd = await materializeNativeChatTaskRoot(workspace!);
    const [owned] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "project_primary", name: "Retry", cwd, providerRef: cwd }).returning();
    await db.update(issues).set({ executionWorkspaceId: owned!.id, executionWorkspacePreference: "reuse_existing",
      executionWorkspaceSettings: { mode: "isolated_workspace" } }).where(eq(issues.id, issueId));
    const work = async () => {
      paused = false;
      try { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); } finally { paused = true; }
    };
    const providerCalls = async () => (await readFile(calls, "utf8").catch(() => "")).split("\n").filter(call => ["thread/start", "thread/resume", "turn/start"].includes(call));
    const logOf = async (runId: string) => (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq)))
      .map(event => `${event.eventType} ${event.message ?? ""}`).slice(-25).join("\n");
    return { db, companyId, agentId, issueId, f, work, providerCalls, logOf };
  }

  realProcessIt("the Retry resumes the same provider thread in a new box from the store copy alone", async () => {
    const { db, companyId, agentId, issueId, f, work, providerCalls, logOf } = await start();
    await work();
    const [first] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(first?.status, `${first?.error}\n${first ? await logOf(first.id) : ""}`).toBe("succeeded");
    expect(await providerCalls()).toEqual(["thread/start", "turn/start"]);
    expect(boxes.size, "the first box is deleted").toBe(0);
    const runId = first!.id, execution = first!.runnerProfileJson!.nativeExecutionInput as NativeExecutionInput;
    const scope = scopedRunnerdStateRoot(execution), current = join(scope, "failover-backups/current");
    const [saved] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.companyId, companyId));
    expect(saved).toMatchObject({ status: "current", runId });

    // Make the task's records say that this run stopped after its save and before its result, and used up its
    // automatic attempts. Only database rows change: the store object and the controller's files are the real ones.
    await db.transaction(async tx => {
      await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 4, recoveryState: "blocked", resultId: null, assessmentId: null,
        decisionId: null, leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: null, failureCode: "native_session_retry_exhausted" })
        .where(eq(nativeRunFinalizations.runId, runId));
      for (const table of ["chat_publications", "status_decision_effects", "status_decisions", "work_assessments"]) {
        await tx.execute(sql.raw(`delete from ${table} where company_id = '${companyId}'`));
      }
      await tx.execute(sql`delete from native_run_results where run_id = ${runId}`);
      await tx.execute(sql`delete from issue_comments where created_by_run_id = ${runId}`);
      await tx.update(heartbeatRuns).set({ status: "failed", nativePhase: "terminal_failure", errorCode: "adapter_failed", error: "provider_process_exited", resultJson: null }).where(eq(heartbeatRuns.id, runId));
      await tx.update(issues).set({ status: "blocked", completedAt: null, executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      await tx.update(agentWakeupRequests).set({ status: "failed" }).where(eq(agentWakeupRequests.id, first!.wakeupRequestId!));
    });
    const evidence = await nativeProviderRecoveryEvidence({ db, runId, metadataOnly: true, sourceFailureCode: "provider_process_exited" });
    await db.update(nativeRunFinalizations).set({ failureDetail: { originalFailureCode: "provider_process_exited", ...evidence } })
      .where(eq(nativeRunFinalizations.runId, runId));
    // The controller lost its local copy, as a replaced server does.
    await removeNativeHarnessBackup(current);

    const { actionId } = await db.transaction(tx => f.service.prepareFailedChatRunRetry(tx,
      { companyId, issueId, agentId, failedRunId: runId, initiatedByUserId: "owner-user" }));
    const { runId: nextId } = await f.service.processFailedChatRunRetry(actionId);
    const [action] = await db.select().from(chatActions).where(eq(chatActions.id, actionId));
    expect(nextId, JSON.stringify(action!.result)).toBeTruthy();
    expect(action!.payload.restore).toMatchObject({ backupId: saved!.id, manifestSha256: saved!.manifestSha256 });
    await work();
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextId!));
    expect(next!.status, `${next!.error}\n${await logOf(nextId!)}`).toBe("succeeded");
    expect(next).toMatchObject({ retryOfRunId: runId, nativeSessionId: first!.nativeSessionId });
    // One thread for both turns, from a provider that has no file for it except the restored one.
    expect(await providerCalls()).toEqual(["thread/start", "turn/start", "thread/resume", "turn/start"]);
    const turns = (await readdir(join(current, "codex-home"), { recursive: true })).filter(name => name.endsWith(".turns"));
    expect(turns).toHaveLength(1);
    expect(await readFile(join(current, "codex-home", turns[0]!), "utf8")).toBe("provider-turn-1\nprovider-turn-2\n");
    const leases = await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId)).orderBy(asc(environmentLeases.createdAt));
    expect(leases.map(lease => lease.heartbeatRunId)).toEqual([runId, nextId]);
    expect(new Set(leases.map(lease => lease.providerLeaseId)).size).toBe(2);
    // Both saves were displaced and proven in the ordinary way: nothing piled up beside the current one.
    expect(await readdir(join(scope, "failover-backups"))).toEqual(["current"]);
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.lastRunId, nextId!)));
    expect(pointer).toBeTruthy();
  }, 180_000);
});
