import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { cp, mkdir, readFile, rename, symlink, writeFile } from "node:fs/promises";
import { cpSync, existsSync } from "node:fs";
import express from "express";
import request from "supertest";
import { agentRoutes } from "../../routes/agents.js";
import { errorHandler } from "../../middleware/index.js";
import { createIsolatedTestHome } from "../helpers/isolated-test-home.js";
import { join } from "node:path";
import { CreateBucketCommand, PutBucketVersioningCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, chatActions, companies, environmentLeases, executionWorkspaces, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getStorageService } from "../../storage/index.js";
import { requestTaskRetry } from "../../services/task-retry.js";
import { findNativeChatWorkspaceScope, materializeNativeChatTaskRoot } from "../../services/native-runtime/native-chat-workspace.js";
import { persistNativeHarnessBackup } from "../../services/native-runtime/native-harness-backup-storage.js";
import { buildNativeHarnessBackupManifest, scopedRunnerdStateRoot } from "../../services/native-runtime/native-session-executor.js";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, vi } from "vitest";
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
  vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", "");
  return bucket;
}

(endpoint ? describeEmbeddedPostgres : describe.skip)("restored external chat history at provider dispatch", () => {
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

  async function failedRequest(options: { unbound?: boolean; refuseResume?: boolean; resetDuringOpen?: boolean } = {}) {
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
    // Cold attach needs the same protected launch arguments, but none of
    // the original files. Only the verified store copy supplies the new home.
    const home = join(root, "codex");
    let hydrated = false;
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const runnerInstanceId = run!.runnerInstanceId!;
      const contract = execution.completionContract.contract;
      const report = join(root, "report.json");
      await mkdir(join(home, "sessions"), { recursive: true });
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Task completed.", completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const environment = { CODEX_HOME: home, PATH: process.env.PATH };
      return createNativeSessionBackend(execution, { runnerInstanceId, environment, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
          codexArgs: ["--state-file", join(home, "sessions", "provider.json"), "--call-log", calls, "--durable-turn-ids",
            "--terminal-result-file", report, ...(options.refuseResume ? ["--require-existing-resume-state"] : [])],
          stateDirectory: join(home, "prp"), environment, sourceCodexHome: home,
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
    let paused = true;
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => paused, refreshIfStale: () => null }, nativeSessionBackendFactory: execution => {
      if (hydrated) {
        // The local Runner requires its suspended state beside its controller.
        // Materialize that part of the verified copy at backend provisioning.
        const scope = scopedRunnerdStateRoot(execution);
        const restored = join(scope, "failover-backups/current/runner");
        if (existsSync(restored)) cpSync(restored, join(scope, "runner"),
          { recursive: true, force: false, errorOnExist: true });
      }
      const backend = driver(execution);
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, recovery) => {
          const result = await (await backend).recoverSession!(session, recovery);
          if (hydrated && options.resetDuringOpen) {
            await db.update(agentTaskSessions).set({ lastRunId: null }).where(eq(agentTaskSessions.companyId, companyId));
          }
          return result;
        } };
    } });
    const configured = await h.configuredSlackEndpoint(fixture, { wakeup: heartbeat.wakeup });
    const f = await rf.safeNativeProgressFixture("slack", "91", "channel", undefined, true, false, false, false,
      { fixture, configured, suffix: "91" });
    const issueId = f.conversation.issueId;
    let workspaceId: string | undefined;
    if (!options.unbound) {
      const workspace = await findNativeChatWorkspaceScope(db, { companyId, agentId, issueId,
        adapterType: "paperclip_runner", environmentDriver: "local" });
      const taskRoot = await materializeNativeChatTaskRoot(workspace!);
      const [owned] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId,
        mode: "isolated_workspace", strategyType: "project_primary", name: "Retry", cwd: taskRoot, providerRef: taskRoot }).returning();
      workspaceId = owned.id;
      await db.update(issues).set({ executionWorkspaceId: workspaceId, executionWorkspacePreference: "reuse_existing",
        executionWorkspaceSettings: { mode: "isolated_workspace" } }).where(eq(issues.id, issueId));
    }
    paused = false;
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [prior] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(prior?.status, prior?.error ?? "opening turn").toBe("succeeded");
    const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.companyId, companyId));
    expect(pointer?.lastRunId).toBe(prior.id);
    expect(f.conversation.issueId).toBe(prior.nativeIssueId);
    expect(await readFile(calls, "utf8")).toContain("thread/start");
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
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
      provider: options.unbound ? "daytona" : "local", executionWorkspaceId: workspaceId, providerLeaseId,
      status: "released", leasePolicy: "ephemeral", cleanupStatus: "success", releasedAt: finishedAt });
    const storage = getStorageService();
    await persistNativeHarnessBackup({ db, storage, owner: { kind: "offline_migration", companyId, issueId, runId, writersStopped: true },
      scopeDigest, root: current, signal: AbortSignal.timeout(30_000) });
    await rename(current, join(root, "offline"));
    const [row] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    expect(row.status).toBe("current");
    const requestRetry = async () => {
      const retry = await requestTaskRetry({ db, companyId, issueId, actorId: "owner-user", actorSource: "cloud_tenant", observedRunId: runId,
        idempotencyKey: randomUUID(), prepareChatRetry: f.service.prepareFailedChatRunRetry });
      expect(retry).toMatchObject({ accepted: true, chatActionId: expect.any(String) });
      return retry.chatActionId!;
    };
    const queue = async (actionId = "") => {
      const id = actionId || await requestRetry();
      const result = await f.service.processFailedChatRunRetry(id);
      const [action] = await db.select().from(chatActions).where(eq(chatActions.id, id));
      return { result, action };
    };
    const dispatch = async (id: string) => {
      expect(existsSync(home)).toBe(false);
      await cp(join(current, "codex-home"), home, { recursive: true, force: false, errorOnExist: true });
      hydrated = true;
      expect(await readFile(join(home, "sessions/provider.json.turns"), "utf8")).toBe(firstTurn);
      if (options.refuseResume) await rename(join(home, "sessions/provider.json"), join(root, "refused-provider.json"));
      paused = false;
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      return run;
    };
    return { db, companyId, issueId, agentId, runId, prior, checkpoint, normalizedSessionId, pointer, firstTurn, heartbeat,
      calls, history: () => readFile(join(home, "sessions/provider.json.turns"), "utf8"), row, current, scope, requestRetry, queue, dispatch, service: f.service };
  }

  realProcessIt.each(["task", "direct"])("%s Retry: the recovered provider sees the prior thread's last turn, without a second thread/start", async kind => {
    const { db, service, companyId, agentId, issueId, runId, queue, dispatch, history, firstTurn, calls, normalizedSessionId, checkpoint } = await failedRequest();
    const direct = kind === "direct" ? await db.transaction(tx => service.prepareFailedChatRunRetry(tx,
      { companyId, issueId, agentId, failedRunId: runId, initiatedByUserId: "owner-user" })) : undefined;
    const { result, action } = await queue(direct?.actionId);
    expect(result.runId, JSON.stringify(action.result)).toBeTruthy();
    const successor = await dispatch(result.runId!);
    expect(successor.status, successor.error ?? "retry").toBe("succeeded");
    expect.soft(successor.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(successor.nativeSessionId).toBe(normalizedSessionId);
    expect.soft(successor.runnerProfileJson?.sessionCheckpoint).toMatchObject({ sessionId: checkpoint.sessionId,
      providerSessionId: checkpoint.providerSessionId });
    expect.soft((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume"].includes(call))).toEqual(["thread/start", "thread/resume"]);
    expect(await history()).toBe(`${firstTurn}provider-turn-2\n`);
  }, 90_000);

  realProcessIt("a Retry that needs a fresh isolated workspace cannot silently replace the session", async () => {
    const { queue, dispatch, calls } = await failedRequest({ unbound: true });
    const { result } = await queue();
    expect(result.runId).toBeTruthy();
    const run = await dispatch(result.runId!);
    expect(run.status).toBe("failed");
    expect((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume"].includes(call))).toEqual(["thread/start"]);
  }, 90_000);

  realProcessIt.each(["missing", "corrupt"])("a %s store object leaves a bounded, retriable refusal", async fault => {
    const { row, current, queue } = await failedRequest();
    // A new private bucket presents a missing or damaged object at the
    // same key, leaving the original version intact.
    const bucket = await useStore();
    if (fault === "corrupt") {
      const client = new S3Client({ endpoint, region: "us-east-1", forcePathStyle: true });
      try {
        await client.send(new PutObjectCommand({ Bucket: bucket, Key: String(row.reference.objectKey), Body: "bad object" }));
      } finally { client.destroy(); }
    }
    const { result, action } = await queue();
    expect(result.runId).toBeNull();
    expect(action).toMatchObject({ status: "issued", result: { code: "failed_chat_retry_backup_unavailable",
      reason: "store_copy_unverified", retryable: true, retryAt: expect.any(String), attemptCount: 1 } });
    expect(existsSync(current)).toBe(false);
  }, 90_000);

  realProcessIt("a provider refusal cannot replace the saved chat with a fresh run", async () => {
    const { db, companyId, queue, calls, dispatch } = await failedRequest({ refuseResume: true });
    const { result } = await queue();
    const run = await dispatch(result.runId!);
    expect(run.status).toBe("failed");
    expect((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume"].includes(call)))
      .toEqual(["thread/start", "thread/resume"]);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(runs.filter(r => r.retryOfRunId === run.id)).toHaveLength(0);
  }, 90_000);

  realProcessIt("losing the saved writer during open stops before turn/start", async () => {
    const { queue, dispatch, calls, history, firstTurn } = await failedRequest({ resetDuringOpen: true });
    const { result } = await queue();
    const run = await dispatch(result.runId!);
    expect(run.status).toBe("failed");
    expect((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume", "turn/start"].includes(call)))
      .toEqual(["thread/start", "turn/start", "thread/resume"]);
    expect(await history()).toBe(firstTurn);
  }, 90_000);

  realProcessIt("changed history after admission is refused before provider dispatch", async () => {
    const { db, queue, current, dispatch, calls } = await failedRequest();
    const { result } = await queue();
    const extra = join(current, "codex-home", "sessions", "later-turn");
    await writeFile(extra, "another turn");
    const run = await dispatch(result.runId!);
    expect.soft(run.status).toBe("failed");
    expect.soft((await readFile(calls, "utf8")).split("\n").filter(call => ["thread/start", "thread/resume"].includes(call)))
      .toEqual(["thread/start"]);
    expect(await readFile(extra, "utf8")).toBe("another turn");
    const events = await db.select().from(activityLog).where(eq(activityLog.runId, run.id));
    expect(events.find(event => event.action === "chat.failed_run_retry_backup_refused")?.details)
      .toMatchObject({ code: "failed_chat_retry_backup_unavailable", slot: "current" });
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

  realProcessIt.each(["pending", "stale run", "stale pointer", "stale cursor", "unreadable slots", "symlink parent"])("does not publish over uncertain history: %s", async fault => {
    const { db, row, prior, pointer, current, scope, queue } = await failedRequest();
    if (fault === "stale pointer") await db.update(agentTaskSessions).set({ lastRunId: prior.id }).where(eq(agentTaskSessions.id, pointer.id));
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

  realProcessIt("a publication becoming pending after the pin still prevents the rename", async () => {
    const { db, row, current, queue } = await failedRequest();
    // At the pin's commit, after the first ownership check but before
    // download, record the opening half of another upload in this scope.
    await db.execute(sql`create function uploading_after_pin() returns trigger language plpgsql as $$
      begin
        insert into native_harness_backups (company_id, issue_id, run_id, scope_digest, manifest_sha256, reference)
          select company_id, issue_id, run_id, scope_digest, manifest_sha256, reference from native_harness_backups
          where id = (new.payload #>> '{restore,backupId}')::uuid;
        return new;
      end $$`);
    await db.execute(sql`create trigger upload_on_pin after update of payload on chat_actions
      for each row when (new.kind = 'failed_run_retry' and new.payload->'restore' is not null)
      execute function uploading_after_pin()`);
    try {
      const { result, action } = await queue();
      expect(action.payload.restore).toMatchObject({ backupId: row.id });
      expect(result.runId).toBeNull();
      expect(action.result).toMatchObject({ code: "failed_chat_retry_backup_unavailable", retryable: true });
      expect(existsSync(current)).toBe(false);
    } finally {
      await db.execute(sql`drop trigger upload_on_pin on chat_actions`);
      await db.execute(sql`drop function uploading_after_pin()`);
    }
  }, 90_000);

  realProcessIt("a killed restore worker leaves its pin and never replaces a damaged slot on recheck", async () => {
    const { db, companyId, issueId, row, current, requestRetry, queue } = await failedRequest();
    const id = await requestRetry();
    // Kill this isolated worker on the actual rename. Its scheduler never
    // starts a run; resumption must not trust the newly present directory.
    const child = spawn(process.execPath, ["--import", import.meta.resolve("tsx"), "--input-type=module", "-e", `
      import { existsSync, watch } from 'node:fs';
      import { dirname } from 'node:path';
      import { createDb } from '@paperclipai/db';
      import { chatChannelService } from './src/services/chat-channels.ts';
      import { heartbeatService } from './src/services/heartbeat.ts';
      const db = createDb(process.env.TEST_DB);
      const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
      const service = chatChannelService(db, { heartbeat });
      watch(dirname(process.env.TEST_SLOT), (event, name) => {
        if (event === 'rename' && name === 'current' && existsSync(process.env.TEST_SLOT)) process.kill(process.pid, 'SIGKILL');
      });
      await service.processFailedChatRunRetry(process.env.TEST_ACTION);
      process.exit(1);
    `], { cwd: join(import.meta.dirname, "../../.."), env: { ...process.env, TSX_DISABLE_CACHE: "1",
      TEST_DB: h.connectionString, TEST_ACTION: id, TEST_SLOT: current },
      stdio: "ignore", timeout: 60_000 });
    const [, signal] = await once(child, "exit");
    expect(signal).toBe("SIGKILL");
    const history = join(current, "codex-home/sessions/provider.json.turns");
    expect(await readFile(history, "utf8")).toBe("provider-turn-1\n");
    const [interrupted] = await db.select().from(chatActions).where(eq(chatActions.id, id));
    expect.soft(interrupted).toMatchObject({ status: "processing", payload: { restore: { backupId: row.id } } });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id))).toHaveLength(0);
    await writeFile(history, "unique later turn\n", { flag: "a" });
    for (let i = 0; i < 2; i++) {
      await db.update(chatActions).set({ updatedAt: new Date(0), result: { attemptCount: i } }).where(eq(chatActions.id, id));
      const { result, action } = await queue(id);
      expect.soft(result.runId).toBeNull();
      expect.soft(action.result).toMatchObject({ code: "failed_chat_retry_backup_unavailable", slot: "current", retryable: true });
      expect.soft(await readFile(history, "utf8")).toBe("provider-turn-1\nunique later turn\n");
    }
    const events = await db.select().from(activityLog).where(eq(activityLog.companyId, companyId));
    expect(events.filter(event => event.entityId === issueId && event.action === "chat.failed_run_retry_backup_refused"))
      .toMatchObject([{ details: { slot: "current" } }, { details: { slot: "current" } }]);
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
