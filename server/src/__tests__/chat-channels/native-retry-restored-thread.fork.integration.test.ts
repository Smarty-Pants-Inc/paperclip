import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { cp, mkdir, readFile, rename, symlink, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import express from "express";
import request from "supertest";
import { agentRoutes } from "../../routes/agents.js";
import { errorHandler } from "../../middleware/index.js";
import { createIsolatedTestHome } from "../helpers/isolated-test-home.js";
import { join } from "node:path";
import { CreateBucketCommand, PutBucketVersioningCommand, S3Client } from "@aws-sdk/client-s3";
import { agents, agentTaskSessions, agentWakeupRequests, chatActions, companies, environmentLeases, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getStorageService } from "../../storage/index.js";
import { requestTaskRetry } from "../../services/task-retry.js";
import { persistNativeHarnessBackup } from "../../services/native-runtime/native-harness-backup-storage.js";
import { buildNativeHarnessBackupManifest, scopedRunnerdStateRoot } from "../../services/native-runtime/native-session-executor.js";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { registerRunnerPrpAuthority, runnerPrpWebSocketInternals, setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { fakeCodexAppServer, realProcessIt, stopOwnedProcessGroup } from "../helpers/native-restart.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";
import { boardActor, describeEmbeddedPostgres, makeMessage } from "./providers.js";

const endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
async function useStore() {
  if (!endpoint || new URL(endpoint).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback S3 endpoint");
  const bucket = `retry-${randomUUID()}`;
  const client = new S3Client({ endpoint, region: "us-east-1", forcePathStyle: true });
  try {
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    await client.send(new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status: "Enabled" } }));
  } finally { client.destroy(); }
  vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
  vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", bucket);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
  vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
}

describeEmbeddedPostgres.runIf(endpoint)("restored external chat history at provider dispatch", () => {
  const h = createChatChannelHarness();
  const rf = createRetryFixtures(h, createGitHubHarness(h));
  const server = createServer();
  const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
  let isolated: ReturnType<typeof createIsolatedTestHome>;
  let root: string;
  beforeAll(async () => {
    registerLocalRuntimeApiServer(server);
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    setupRunnerPrpWebSocketServer(server);
  });
  afterEach(async () => {
    for (const bundle of transports.splice(0)) await stopOwnedProcessGroup(bundle.evidence().runnerPid, root);
    vi.unstubAllEnvs();
    isolated?.cleanup();
  });
  afterAll(async () => {
    runnerPrpWebSocketInternals.resetForTests();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  });

  async function failedRequest() {
    const db = h.db as Db;
    isolated = createIsolatedTestHome();
    root = isolated.home;
    vi.stubEnv("PAPERCLIP_HOME", root);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "state"));
    await useStore();
    const fixture = await h.seedCompany();
    const { companyId, assignedAgentId: agentId } = fixture;
    const cwd = join(root, "task");
    await mkdir(cwd);
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterConfig: { cwd, provider: "codex", model: "test-model", lifecycleMode: "per_turn" } }).where(eq(agents.id, agentId));
    const calls = join(root, "calls");
    let home = join(root, "first-home");
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const runnerInstanceId = run!.runnerInstanceId!;
      const contract = execution.completionContract.contract;
      const report = join(root, `${runId}.json`);
      await mkdir(join(home, "sessions"), { recursive: true });
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Task completed.", completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const environment = { CODEX_HOME: home, PATH: process.env.PATH };
      return createNativeSessionBackend(execution, { runnerInstanceId, environment, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
          codexArgs: ["--state-file", join(home, "sessions", "provider.json"), "--call-log", calls, "--durable-turn-ids", "--terminal-result-file", report],
          stateDirectory: join(root, runId), environment, sourceCodexHome: home,
          ...("runtimeContext" in execution ? { runtimeContext: execution.runtimeContext, runnerRuntimeContext: execution.runtimeContext } : {}),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: randomUUID(), itemId: randomUUID() },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    let paused = false;
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => paused, refreshIfStale: () => null }, nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options) };
    } });
    const configured = await h.configuredSlackEndpoint(fixture, { wakeup: heartbeat.wakeup });
    const f = await rf.safeNativeProgressFixture("slack", "91", "channel", undefined, true, false, false, false,
      { fixture, configured, suffix: "91" });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [prior] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(prior?.status, prior?.error ?? "opening turn").toBe("succeeded");
    const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.companyId, companyId));
    expect(pointer?.lastRunId).toBe(prior.id);
    expect(f.conversation.issueId).toBe(prior.nativeIssueId);
    expect(await readFile(calls, "utf8")).toContain("thread/start");
    const issueId = f.conversation.issueId;
    const firstTurn = await readFile(join(home, "sessions/provider.json.turns"), "utf8");
    expect(firstTurn.trim()).toBe("provider-turn-1");
    const profile = prior.runnerProfileJson!;
    const checkpoint = profile.sessionCheckpoint as { identity: Record<string, unknown>; sessionId: string; providerSessionId: string };
    const original = profile.nativeExecutionInput as NativeExecutionInput;
    paused = true;
    await h.deliverMessage({ callbacks: configured.callbacks, endpointId: f.endpoint.id, provider: "slack", thread: f.thread.thread,
      message: makeMessage({ id: "178900092.100002", mentioned: true, text: "@maya continue the task", userId: "U-SAFE-PROGRESS" }), trigger: "mention" });
    const failed = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))).find(row => row.id !== prior.id);
    expect(failed?.status).toBe("queued");
    const runId = failed!.id;
    const normalizedSessionId = prior.nativeSessionId!, runnerInstanceId = prior.runnerInstanceId!;
    const environmentLeaseId = randomUUID(), providerLeaseId = randomUUID();
    const execution = { ...original, binding: { ...original.binding, runId } };
    const identity = { runId, runnerInstanceId, environmentLeaseId, normalizedSessionId };
    const scope = scopedRunnerdStateRoot(execution);
    const current = join(scope, "failover-backups/current");
    const scopeDigest = scope.slice(scope.lastIndexOf("/") + 1);
    await mkdir(join(scope, "control-plane"), { recursive: true, mode: 0o700 });
    await writeFile(join(scope, "control-plane/control-plane-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.control-plane-state.v1", identity, ackedSourceSeq: 7 }), { mode: 0o600 });
    await mkdir(join(current, "runner"), { recursive: true, mode: 0o700 });
    await rename(home, join(current, "codex-home"));
    await writeFile(join(current, "runner/runner-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.state.v1",
      ...identity, lifecycle: "suspended", outbox: [], nextSourceSeq: 8 }), { mode: 0o600 });
    await writeFile(join(current, "runner/codex-provider-state.json"), JSON.stringify({
      schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "session_open", config: { provider: "codex", driver: "codex_app_server" },
      threadId: checkpoint.sessionId, providerSessionId: checkpoint.providerSessionId, activeProviderTurnId: null,
      pendingEvents: [], queuedEvents: [], toolBridge: { pending: {} }, activeProviderResultFingerprint: null }), { mode: 0o600 });
    const manifest = buildNativeHarnessBackupManifest({ backupRoot: current, execution, runnerInstanceId,
      providerSessionIdentity: { providerSessionId: checkpoint.sessionId, providerBackendSessionId: checkpoint.providerSessionId }, sourceProviderLeaseId: providerLeaseId });
    await writeFile(join(current, "manifest.json"), JSON.stringify(manifest), { mode: 0o600 });
    const finishedAt = new Date();
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, nativePhase: "terminal_failure",
      nativeSessionId: normalizedSessionId, runnerInstanceId, status: "failed", errorCode: "adapter_failed", error: "provider_process_exited",
      finishedAt, processPid: 999_999_999, processGroupId: 999_999_999,
      runnerProfileJson: { ...profile, nativeExecutionInput: execution, sessionCheckpoint: { ...checkpoint,
        identity: { ...checkpoint.identity, runId }, cursor: null, terminal: null, semanticResult: null, terminalTurns: [] } },
    }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "blocked", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    // Failed attempts write the same task pointer with this run as its last writer.
    await db.update(agentTaskSessions).set({ lastRunId: runId }).where(eq(agentTaskSessions.id, pointer.id));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt }).where(eq(agentWakeupRequests.id, failed!.wakeupRequestId!));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", attempt: 4, recoveryState: "blocked",
      failureCode: "native_session_retry_exhausted", failureDetail: { originalFailureCode: "provider_process_exited", recoveryMode: "exact_checkpoint_resume",
        providerSessionEstablished: true, providerEventsExist: false, checkpointExists: true } }).onConflictDoNothing();
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, provider: "daytona", providerLeaseId,
      status: "released", leasePolicy: "ephemeral", cleanupStatus: "success", releasedAt: finishedAt });
    const storage = getStorageService();
    await persistNativeHarnessBackup({ db, storage, owner: { kind: "offline_migration", companyId, issueId, runId, writersStopped: true },
      scopeDigest, root: current, signal: AbortSignal.timeout(30_000) });
    await rename(current, join(root, "offline"));
    const [row] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    expect(row.status).toBe("current");
    const queue = async () => {
      const retry = await requestTaskRetry({ db, companyId, issueId, actorId: "owner-user", actorSource: "cloud_tenant", observedRunId: runId,
        idempotencyKey: randomUUID(), prepareChatRetry: f.service.prepareFailedChatRunRetry });
      expect(retry).toMatchObject({ accepted: true, chatActionId: expect.any(String) });
      const result = await f.service.processFailedChatRunRetry(retry.chatActionId!);
      const [action] = await db.select().from(chatActions).where(eq(chatActions.id, retry.chatActionId!));
      return { result, action };
    };
    const dispatch = async (id: string) => {
      home = join(root, "second-home");
      await cp(join(current, "codex-home"), home, { recursive: true });
      expect(await readFile(join(home, "sessions/provider.json.turns"), "utf8")).toBe(firstTurn);
      paused = false;
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      return run;
    };
    return { db, companyId, issueId, agentId, runId, prior, checkpoint, normalizedSessionId, pointer, firstTurn, heartbeat,
      calls, history: () => readFile(join(home, "sessions/provider.json.turns"), "utf8"), row, current, scope, queue, dispatch, service: f.service };
  }

  realProcessIt("the recovered provider sees the prior thread's last turn, without a second thread/start", async () => {
    const { queue, dispatch, history, firstTurn, calls, normalizedSessionId, checkpoint } = await failedRequest();
    const { result, action } = await queue();
    expect(result.runId, JSON.stringify(action.result)).toBeTruthy();
    const successor = await dispatch(result.runId!);
    expect(successor.status, successor.error ?? "retry").toBe("succeeded");
    expect.soft(successor.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(successor.nativeSessionId).toBe(normalizedSessionId);
    expect.soft(successor.runnerProfileJson?.sessionCheckpoint).toMatchObject({ sessionId: checkpoint.sessionId });
    expect.soft((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume"].includes(call))).toEqual(["thread/start", "thread/resume"]);
    expect(await history()).toBe(`${firstTurn}provider-turn-2\n`);
  }, 90_000);

  realProcessIt("a Reset between restore and dispatch cannot fork or resume a deleted session", async () => {
    const { queue, dispatch, calls, heartbeat, agentId, issueId } = await failedRequest();
    const { result, action } = await queue();
    expect(result.runId, JSON.stringify(action.result)).toBeTruthy();
    expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
    const run = await dispatch(result.runId!);
    expect.soft(run.status).not.toBe("succeeded");
    expect((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume"].includes(call))).toEqual(["thread/start"]);
  }, 90_000);

  realProcessIt.each(["pending", "stale run", "stale cursor", "unreadable slots", "symlink parent"])("does not publish over uncertain history: %s", async fault => {
    const { db, row, prior, current, scope, queue } = await failedRequest();
    const backups = join(scope, "failover-backups");
    if (fault === "pending") await db.insert(nativeHarnessBackups).values({ ...row, status: "pending", id: randomUUID() });
    if (fault === "stale run") await db.update(nativeHarnessBackups).set({ runId: prior.id }).where(eq(nativeHarnessBackups.id, row.id));
    if (fault === "stale cursor") {
      const path = join(scope, "control-plane/control-plane-state.json");
      await writeFile(path, JSON.stringify({ ...JSON.parse(await readFile(path, "utf8")), ackedSourceSeq: 8 }));
    }
    if (fault === "symlink parent") {
      await rename(backups, join(root, "other"));
      await symlink(join(root, "other"), backups, "dir");
    }
    const originals = [join(current, "history"), join(backups, "previous/history")];
    if (fault === "unreadable slots") for (const slot of [current, join(backups, "previous")]) {
      await mkdir(slot);
      await writeFile(join(slot, "history"), slot);
      await writeFile(join(slot, "manifest.json"), "incomplete");
    }
    const { result, action } = await queue();
    expect.soft(result.runId).toBeNull();
    expect.soft(action.result).toMatchObject({ code: "failed_chat_retry_backup_unavailable", retryable: true });
    if (fault === "unreadable slots") {
      for (const file of originals) expect.soft(await readFile(file, "utf8").catch(() => null)).toBe(file.slice(0, -8));
    } else expect(existsSync(current)).toBe(false);
  }, 90_000);

  realProcessIt("the direct retry route reports a bounded refusal when no current save exists", async () => {
    const { db, companyId, agentId, runId, row, service } = await failedRequest();
    await db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.id, row.id));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = boardActor(companyId); next(); });
    app.use("/api", agentRoutes(db, { chatRunRetries: service }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/agents/${agentId}/wakeup`).send({ reason: "retry_failed_run", failedRunId: runId });
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    expect(response.body.details).toMatchObject({ code: "failed_chat_retry_backup_unavailable", reason: "store_copy_missing", retryable: true });
  }, 90_000);
});
