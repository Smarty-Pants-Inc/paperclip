import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  environmentLeases,
  heartbeatRuns,
  nativeHarnessBackups,
  nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import { requestTaskRetry } from "../../services/task-retry.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { persistNativeHarnessBackup, verifyDurableNativeHarnessBackup } from "../../services/native-runtime/native-harness-backup-storage.js";
import {
  buildNativeHarnessBackupManifest,
  scopedRunnerdStateRoot,
} from "../../services/native-runtime/native-session-executor.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";

const fakeS3 = vi.hoisted(() => ({ current: null as StorageService | null }));
vi.mock("../../storage/index.js", async (importOriginal) => {
  const original = await importOriginal<typeof import("../../storage/index.js")>();
  return {
    ...original,
    getStorageService: () => fakeS3.current ?? original.getStorageService(),
  };
});

describeEmbeddedPostgres("chat retry after a verified idle backup is evicted locally", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rf = createRetryFixtures(h, gh);
  const roots: string[] = [];

  afterEach(async () => {
    fakeS3.current = null;
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
  });

  it("restores the S3-verified backup and continues the failed chat request", async () => {
    const f = await rf.failedChatRetryFixture("slack");
    const companyId = f.fixture.companyId;
    const issueId = f.issue.id;
    const agentId = f.fixture.assignedAgentId;
    const runId = f.runId;
    const normalizedSessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    const environmentLeaseId = randomUUID();
    const providerLeaseId = randomUUID();
    const providerSessionId = `thread-${randomUUID()}`;
    const providerBackendSessionId = `backend-${randomUUID()}`;
    const executionWorkspaceId = randomUUID();
    const execution = {
      schema: "paperclip.native-execution-input.v1",
      provider: { kind: "codex", model: null },
      binding: {
        companyId,
        issueId,
        runId,
        agentId,
        executionWorkspaceId,
      },
      task: {
        identifier: f.issue.identifier,
        title: f.issue.title,
        description: null,
        prompt: "Continue the failed chat request.",
        workMode: "standard",
      },
      workspace: {
        cwd: "/workspace",
        repoUrl: null,
        repoRef: null,
        branchName: null,
      },
      session: {
        normalizedSessionId,
        driverKind: "codex_app_server",
        protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      },
      completionContract: {
        id: "contract",
        sha256: "a".repeat(64),
        schemaVersion: "paperclip.completion-contract.v1",
        contract: {
          revision: "1",
          objective: "Continue the failed chat request.",
          criteria: [{ id: "objective", requirement: "The request continues." }],
        },
      },
      interactionResponses: [],
      credentialBindings: [],
    } as never;

    const root = await mkdtemp(join(tmpdir(), "native-retry-s3-"));
    roots.push(root);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", root);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));

    const scopedRoot = scopedRunnerdStateRoot(execution as never);
    const backupRoot = join(scopedRoot, "failover-backups");
    const currentRoot = join(backupRoot, "current");
    const scopeDigest = scopedRoot.slice(scopedRoot.lastIndexOf("/") + 1);
    const identity = {
      runId,
      runnerInstanceId,
      environmentLeaseId,
      normalizedSessionId,
    };

    // The controller journal remains locally, but the box state (runner state)
    // is gone: only the S3-verified manifest still holds the suspended copy.
    await mkdir(join(scopedRoot, "control-plane"), { recursive: true, mode: 0o700 });
    await writeFile(
      join(scopedRoot, "control-plane", "control-plane-state.json"),
      JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1", identity }),
      { mode: 0o600 },
    );
    await mkdir(join(currentRoot, "runner"), { recursive: true, mode: 0o700 });
    await mkdir(join(currentRoot, "codex-home", "sessions"), { recursive: true, mode: 0o700 });
    await writeFile(
      join(currentRoot, "codex-home", "sessions", "history.json"),
      JSON.stringify({ threadId: providerSessionId }),
      { mode: 0o600 },
    );
    await writeFile(
      join(currentRoot, "runner", "runner-state.json"),
      JSON.stringify({
        schema: "paperclip.runner.durable.state.v1",
        ...identity,
        lifecycle: "suspended",
        outbox: [],
      }),
      { mode: 0o600 },
    );
    await writeFile(
      join(currentRoot, "runner", "codex-provider-state.json"),
      JSON.stringify({
        schema: "paperclip.runner.codex-provider-state.v1",
        lifecycle: "session_open",
        config: { provider: "codex", driver: "codex_app_server" },
        threadId: providerSessionId,
        providerSessionId: providerBackendSessionId,
        activeProviderTurnId: null,
        pendingEvents: [],
        queuedEvents: [],
        toolBridge: { pending: {} },
        activeProviderResultFingerprint: null,
      }),
      { mode: 0o600 },
    );
    const manifest = buildNativeHarnessBackupManifest({
      backupRoot: currentRoot,
      execution: execution as never,
      runnerInstanceId,
      providerSessionIdentity: {
        providerSessionId,
        providerBackendSessionId,
      },
      sourceProviderLeaseId: providerLeaseId,
    });
    const manifestBytes = Buffer.from(JSON.stringify(manifest));
    await writeFile(join(currentRoot, "manifest.json"), manifestBytes, { mode: 0o600 });
    const manifestSha256 = `sha256:${createHash("sha256").update(manifestBytes).digest("hex")}`;

    const finishedAt = new Date();
    await db.update(heartbeatRuns).set({
      runtimeMode: "native",
      nativeIssueId: issueId,
      nativePhase: "terminal_failure",
      status: "failed",
      errorCode: "adapter_failed",
      error: "provider_process_exited",
      finishedAt,
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      processPid: 999_999_999,
      processGroupId: 999_999_999,
      runnerProfileJson: {
        nativeExecutionInput: execution,
        sessionCheckpoint: {
          sessionId: providerSessionId,
          providerSessionId: providerBackendSessionId,
        },
      },
    }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId,
      issueId,
      phase: "terminal_failure",
      attempt: 4,
      recoveryState: "blocked",
      failureCode: "native_session_retry_exhausted",
      failureDetail: {
        originalFailureCode: "provider_process_exited",
        recoveryMode: "exact_checkpoint_resume",
        providerSessionEstablished: true,
        providerEventsExist: false,
        checkpointExists: true,
      },
    });
    const [lease] = await db.insert(environmentLeases).values({
      companyId,
      issueId,
      heartbeatRunId: runId,
      provider: "daytona",
      providerLeaseId,
      status: "released",
      leasePolicy: "ephemeral",
      cleanupStatus: "success",
      releasedAt: new Date(),
    }).returning();

    const storage = createStorageService({
      ...createLocalDiskStorageProvider(join(root, "fake-s3")),
      id: "s3",
    });
    fakeS3.current = storage;
    await persistNativeHarnessBackup({
      db: db as unknown as Db,
      storage,
      owner: {
        kind: "offline_migration",
        companyId,
        issueId,
        runId,
        writersStopped: true,
      },
      scopeDigest,
      root: currentRoot,
      signal: AbortSignal.timeout(30_000),
    });
    const [row] = await db
      .select()
      .from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    expect(row).toMatchObject({ status: "current", manifestSha256 });
    expect(await verifyDurableNativeHarnessBackup({
      db: db as unknown as Db,
      storage,
      companyId,
      scopeDigest,
      manifestSha256,
    })).toBe(true);

    // Evict the local current copy; only S3 holds the same verified manifest.
    await rm(currentRoot, { recursive: true, force: true });
    expect(existsSync(currentRoot)).toBe(false);
    const getObject = vi.spyOn(storage, "getObject");
    getObject.mockClear();

    const retry = await requestTaskRetry({
      db: db as unknown as Db,
      companyId,
      issueId,
      actorId: "owner-user",
      actorSource: "cloud_tenant",
      observedRunId: runId,
      idempotencyKey: randomUUID(),
      prepareChatRetry: f.service.prepareFailedChatRunRetry,
    });
    expect(retry).toMatchObject({ accepted: true, chatActionId: expect.any(String) });

    expect(await f.service.processFailedChatRunRetry(retry.chatActionId!)).toMatchObject({ status: "queued" });
    expect(getObject).toHaveBeenCalled();
    expect(existsSync(join(currentRoot, "manifest.json"))).toBe(true);
    expect(JSON.parse(await readFile(join(currentRoot, "manifest.json"), "utf8"))).toMatchObject({
      normalizedSessionId,
      runnerInstanceId,
    });
    const [receipt] = await h.readAgentWakeupRequestsById(retry.chatActionId!);
    expect(receipt).toMatchObject({
      status: "queued",
      reason: "retry_failed_run",
      payload: {
        issueId,
        retryOfRunId: runId,
        wakeCommentIds: [f.action.payload.commentId],
        chatFailedRunRetry: { actionId: retry.chatActionId, failedRunId: runId },
      },
    });
    expect(lease.releasedAt).not.toBeNull();
  }, 90_000);
});
