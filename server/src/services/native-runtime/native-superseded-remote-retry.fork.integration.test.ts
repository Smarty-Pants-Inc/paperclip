import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import type { TelemetryEventEnvelope } from "@paperclipai/shared/telemetry";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "../../__tests__/helpers/embedded-postgres.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { UNCHANGED_BASELINE_SCHEMA } from "../remote-workspace-unchanged-baseline.js";
import { initTelemetry, isPostHogDirectTelemetryActive, resetTelemetryForTests } from "../../telemetry.js";
import type { PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)(
  "a superseded failed remote retry keeps its first cause",
  () => {
    let db!: ReturnType<typeof createDb>;
    let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
    let companyId = "";
    let agentId = "";
    let environmentId = "";

    beforeAll(async () => {
      temporary = await startEmbeddedPostgresTestDatabase("native-superseded-remote-retry-");
      db = createDb(temporary.connectionString, { maxConnections: 1 });
      companyId = randomUUID();
      agentId = randomUUID();
      environmentId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Supersession", issuePrefix: "SUP" });
      await db.insert(agents).values({
        id: agentId,
        companyId,
        name: "Reviewer",
        adapterType: "paperclip_runner",
      });
      await db.insert(environments).values({
        id: environmentId,
        name: "Sandbox",
        driver: "sandbox",
        status: "active",
        config: { provider: "fake" },
      });
    }, 30_000);

    afterAll(async () => {
      await db?.$client.end();
      await temporary?.cleanup();
    });

    async function seedSupersededFailedRemoteRun() {
      const issueId = randomUUID();
      const runId = randomUUID();
      const nativeSessionId = randomUUID();
      const providerSessionId = randomUUID();
      const workspaceId = randomUUID();
      const leaseId = randomUUID();
      const snapshotId = randomUUID();
      const providerLeaseId = `sandbox-${leaseId}`;
      const remoteCwd = `/home/daytona/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseId}`;
      const startedAt = new Date(Date.now() - 180_000);
      const finishedAt = new Date(Date.now() - 120_000);
      const newerRunId = randomUUID();
      const errorCode = "paperclip_runner_attachment_staging_not_authorized";
      const error = "Attachment staging for this runner was not authorized.";

      await db.insert(issues).values({
        id: issueId,
        companyId,
        title: "Review PR",
        status: "in_progress",
        assigneeAgentId: agentId,
      });

      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        issueId,
        nativeIssueId: issueId,
        nativeSessionId,
        runtimeMode: "native",
        status: "failed",
        nativePhase: "retryable_failure",
        createdAt: startedAt,
        startedAt,
        finishedAt,
        nextEventSeq: 2,
        errorCode,
        error,
        contextSnapshot: { issueId },
        runnerProfileJson: {
          mode: "native",
          sessionCheckpoint: {
            backendKind: "runner",
            sessionId: providerSessionId,
            providerSessionId,
            workingDirectory: remoteCwd,
            identity: { companyId, issueId, agentId, runId, sessionId: nativeSessionId },
          } satisfies PersistedNativeSession,
          remoteWorkspace: {
            schema: remoteWorkspaceRunReferenceSchema.shape.schema.value,
            state: "prepared",
            workspaceId,
            epoch: 1,
            leaseId,
            providerLeaseId,
            remoteCwd,
            snapshotId,
          },
        },
      });

      await db
        .update(issues)
        .set({ executionRunId: runId, checkoutRunId: runId, executionLockedAt: startedAt })
        .where(eq(issues.id, issueId));

      await db.insert(executionWorkspaces).values({
        id: workspaceId,
        companyId,
        sourceIssueId: issueId,
        mode: "isolated_workspace",
        strategyType: "git_worktree",
        name: "Task workspace",
        status: "active",
        providerType: "cloud_sandbox",
        metadata: {
          remoteWorkspace: {
            schema: remoteWorkspaceAuthoritySchema.shape.schema.value,
            epoch: 1,
            snapshotId,
            source: { kind: "git", repoUrl: "https://github.com/paperclipai/paperclip", ref: null },
            location: { environmentId, leaseId, providerLeaseId, remoteCwd },
            writerRunId: runId,
            dirty: true,
          },
          remoteWorkspaceUnchangedBaseline: {
            schema: UNCHANGED_BASELINE_SCHEMA,
            epoch: 1,
            runId,
            snapshotId,
          },
        },
      });

      await db.insert(environmentLeases).values({
        id: leaseId,
        companyId,
        environmentId,
        issueId,
        heartbeatRunId: runId,
        executionWorkspaceId: workspaceId,
        status: "active",
        leasePolicy: "ephemeral",
        provider: "fake",
        providerLeaseId,
        metadata: { driver: "sandbox", remoteCwd },
      });

      await db.insert(heartbeatRunEvents).values({
        companyId,
        runId,
        agentId,
        seq: 1,
        eventType: PROCESS_START_REQUESTED,
        message: "Native execution requested; prior local stop evidence no longer applies.",
      });

      await db.insert(nativeRunFinalizations).values({
        runId,
        companyId,
        issueId,
        phase: "retryable_failure",
        attempt: 1,
        nextAttemptAt: new Date(Date.now() - 60_000),
        recoveryState: "resuming_session",
        failureCode: errorCode,
        failureDetail: {
          message: error,
          originalFailureCode: errorCode,
          recoverable: true,
          recoveryMode: "exact_checkpoint_resume",
          providerSessionEstablished: true,
          providerEventsExist: false,
          checkpointExists: true,
        },
      });

      await db.insert(heartbeatRuns).values({
        id: newerRunId,
        companyId,
        agentId,
        issueId,
        nativeIssueId: issueId,
        runtimeMode: "native",
        status: "queued",
        createdAt: new Date(finishedAt.getTime() + 5_000),
        contextSnapshot: { issueId },
      });

      return { issueId, runId, newerRunId, errorCode, error };
    }

    it("keeps the original error code and records the superseded reason beside it", async () => {
      const f = await seedSupersededFailedRemoteRun();

      const dispositions = await claimNativeRestartRecoveries({
        db,
        restartKind: "hard",
        runIds: [f.runId],
      });

      expect(dispositions).toEqual([
        { kind: "blocked", runId: f.runId, reason: "native_retry_source_superseded" },
      ]);

      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run).toMatchObject({
        status: "failed",
        nativePhase: "terminal_failure",
        errorCode: f.errorCode,
        error: f.error,
      });

      const [coordinator] = await db
        .select()
        .from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator).toMatchObject({
        phase: "terminal_failure",
        failureCode: "native_retry_superseded",
        failureDetail: {
          originalFailureCode: f.errorCode,
          reason: "native_retry_source_superseded",
          successorRunId: f.newerRunId,
        },
      });
    });

    it("records the matching checkpoint identity when retiring a superseded retry", async () => {
      const { runId } = await seedSupersededFailedRemoteRun();

      await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [runId] });

      const [coordinator] = await db
        .select()
        .from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId));
      expect(coordinator.phase).toBe("terminal_failure");
      expect(coordinator.recoveryHistory.at(-1)).toMatchObject({
        disposition: "blocked",
        reason: "native_retry_source_superseded",
        hasCheckpoint: true,
        checkpointIdentityMatches: true,
      });
    });

    it("reports the superseded run's terminal failure once, after the retirement commits", async () => {
      // A real telemetry client sends its batches to a local collector; nothing is stubbed.
      const received: string[] = [];
      const collector: Server = createServer((request, response) => {
        let body = "";
        request.on("data", (chunk) => { body += chunk; });
        request.on("end", () => {
          received.push(body);
          response.writeHead(200, { "Content-Type": "application/json" });
          response.end("{}");
        });
      });
      await new Promise<void>((resolve) => collector.listen(0, "127.0.0.1", resolve));
      const home = await mkdtemp(join(tmpdir(), "superseded-retry-telemetry-"));
      const ciKeys = ["CI", "CONTINUOUS_INTEGRATION", "BUILD_NUMBER", "GITHUB_ACTIONS", "GITLAB_CI",
        "PAPERCLIP_TELEMETRY_DISABLED", "DO_NOT_TRACK"];
      vi.stubEnv("PAPERCLIP_TELEMETRY_ENDPOINT", `http://127.0.0.1:${(collector.address() as AddressInfo).port}/`);
      vi.stubEnv("PAPERCLIP_HOME", home);
      for (const key of ciKeys) vi.stubEnv(key, "");
      resetTelemetryForTests();
      try {
        // Route only to the collector, even when the host has Cloud delivery configured.
        const client = initTelemetry({ enabled: true }, { env: { PAPERCLIP_POSTHOG_DIRECT: "0" } })!;
        expect(client).not.toBeNull();
        expect(isPostHogDirectTelemetryActive()).toBe(false);
        const f = await seedSupersededFailedRemoteRun();

        const scanAndFlush = async () => {
          await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] });
          // On one connection this read queues behind the reporter's async agent lookup.
          // Drain it before flushing so a duplicate on either scan cannot arrive too late.
          const [run] = await db.select({ phase: heartbeatRuns.nativePhase })
            .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
          expect(run.phase).toBe("terminal_failure");
          await client.flush();
          return received
            .flatMap((body) => (JSON.parse(body) as TelemetryEventEnvelope).events)
            .filter((event) => event.name === "agent.task_run");
        };

        const reports = await scanAndFlush();
        expect(reports).toHaveLength(1);
        expect(reports[0].dimensions.state).toBe("failed");

        // A second scan of the same run reports nothing more.
        expect(await scanAndFlush()).toHaveLength(1);
      } finally {
        resetTelemetryForTests();
        vi.unstubAllEnvs();
        await new Promise<void>((resolve) => collector.close(() => resolve()));
        await rm(home, { recursive: true, force: true });
      }
    });

    it("leaves a superseded retry with its controller while that controller is still alive", async () => {
      const f = await seedSupersededFailedRemoteRun();
      // Another server boot in this process space claimed the retry. Its lease
      // lapsed, but its process still runs, so no takeover is proven.
      const live = await currentNativeControllerIdentity();
      expect(live.hostHash).not.toBe("unknown");
      const leaseOwner = `${randomUUID()}:1:${randomUUID()}`;
      await db.update(nativeRunFinalizations).set({
        leaseOwner,
        leaseExpiresAt: new Date(Date.now() - 1_000),
        controllerBootId: randomUUID(),
        controllerHostHash: live.hostHash,
        controllerPid: live.pid,
        controllerProcessStartedAt: live.processStartedAt,
        controllerGeneration: 1,
      }).where(eq(nativeRunFinalizations.runId, f.runId));

      const dispositions = await claimNativeRestartRecoveries({
        db,
        restartKind: "hard",
        runIds: [f.runId],
      });

      expect(dispositions).toEqual([
        { kind: "awaiting_evidence", runId: f.runId, reason: "controller_still_alive", retryAt: expect.any(Date) },
      ]);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run).toMatchObject({
        status: "failed",
        nativePhase: "retryable_failure",
        errorCode: f.errorCode,
        error: f.error,
      });
      const [coordinator] = await db
        .select()
        .from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator).toMatchObject({ phase: "retryable_failure", failureCode: f.errorCode, leaseOwner });
      expect(coordinator.failureDetail).not.toHaveProperty("successorRunId");
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(issue).toMatchObject({ executionRunId: f.runId, checkoutRunId: f.runId });

      // Once that controller's process has exited, the retry is retired and keeps its first error.
      const exited = spawnSync(process.execPath, ["-e", ""]);
      expect(exited.status).toBe(0);
      await db.update(nativeRunFinalizations).set({ controllerPid: exited.pid, controllerProcessStartedAt: null })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
        { kind: "blocked", runId: f.runId, reason: "native_retry_source_superseded" },
      ]);
      const [retired] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(retired).toMatchObject({ nativePhase: "terminal_failure", errorCode: f.errorCode, error: f.error });
      const [retiredCoordinator] = await db
        .select()
        .from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(retiredCoordinator).toMatchObject({
        phase: "terminal_failure",
        failureCode: "native_retry_superseded",
        failureDetail: { originalFailureCode: f.errorCode, successorRunId: f.newerRunId },
      });
    });

    it("does not write a superseded retry whose run has already ended", async () => {
      const f = await seedSupersededFailedRemoteRun();
      // The run already shows a terminal failure; only its coordinator still holds the retry.
      await db.update(heartbeatRuns).set({ nativePhase: "terminal_failure" }).where(eq(heartbeatRuns.id, f.runId));
      const read = async () => ({
        run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0],
        coordinator: (await db
          .select()
          .from(nativeRunFinalizations)
          .where(eq(nativeRunFinalizations.runId, f.runId)))[0],
        issue: (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0],
      });
      const before = await read();
      expect(before.issue).toMatchObject({ executionRunId: f.runId, checkoutRunId: f.runId });

      const dispositions = await claimNativeRestartRecoveries({
        db,
        restartKind: "hard",
        runIds: [f.runId],
      });

      expect(dispositions).toEqual([]);
      expect(await read()).toEqual(before);
    });
  },
);
