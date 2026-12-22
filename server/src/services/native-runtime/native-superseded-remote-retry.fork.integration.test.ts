import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import type { TelemetryEventEnvelope } from "@paperclipai/shared/telemetry";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "../../__tests__/helpers/embedded-postgres.js";
import { TRY_AGAIN_HELD_TASK_ROWS } from "../../__tests__/helpers/try-again-held-task-rows.js";
import { executionProjectionForRun } from "../execution-projection.js";
import { settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueRecoveryActionService, type UpsertIssueRecoveryActionInput } from "../issue-recovery-actions.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { UNCHANGED_BASELINE_SCHEMA } from "../remote-workspace-unchanged-baseline.js";
import { initTelemetry, isPostHogDirectTelemetryActive, resetTelemetryForTests } from "../../telemetry.js";
import type { PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";

// What the executor saves with a retryable failure: on the finalization, and on the task's recovery notice.
const RESUME_INSTRUCTION = "Resume this same run from its exact persisted native provider checkpoint after the retry delay.";
const RESUME_NOTICE_ACTION = "Resume the exact persisted native session on the same heartbeat run.";
// The acknowledged Stop of a run that the system cancelled, from captured rows.
const ACKNOWLEDGED_STOP = (TRY_AGAIN_HELD_TASK_ROWS.heartbeat_runs![0]!.result_json as {
  nativeCancellation: Record<string, unknown>;
}).nativeCancellation;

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

    /** `lockLost`: a bootstrap retry whose task lock moved off it. `stopped`: a retry that a system Stop
     * ended, with no newer run; `stoppedFollowed`: the same with one. `filesUnchanged`: the run never asked for its provider process, so its
     * retirement hands the workspace on and records no saved-files hold. */
    async function seedSupersededFailedRemoteRun(
      kind: "superseded" | "lockLost" | "stopped" | "stoppedFollowed" = "superseded",
      filesUnchanged = false,
    ) {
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
        resultJson: kind !== "stopped" && kind !== "stoppedFollowed" ? null : {
          startupCancellation: { errorCode: "github_review_superseded", recordedAt: finishedAt.toISOString() },
          nativeCancellation: { ...ACKNOWLEDGED_STOP, companyId, issueId, runId },
        },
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

      if (kind === "superseded") await db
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

      if (!filesUnchanged) await db.insert(heartbeatRunEvents).values({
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
          recoveryMode: kind === "lockLost" ? "bootstrap_retry" : "exact_checkpoint_resume",
          providerSessionEstablished: true,
          providerEventsExist: false,
          checkpointExists: true,
          nextAction: RESUME_INSTRUCTION,
        },
      });

      if (kind !== "stopped") await db.insert(heartbeatRuns).values({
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

    /** Opens the task's recovery notice as the executor does after a retryable failure of `runId`. */
    const openResumeNotice = (issueId: string, runId: string, input: Partial<UpsertIssueRecoveryActionInput> = {}) =>
      issueRecoveryActionService(db).upsertSourceScoped({
        companyId,
        sourceIssueId: issueId,
        kind: "active_run_watchdog",
        ownerType: "agent",
        ownerAgentId: agentId,
        returnOwnerAgentId: agentId,
        cause: "native_session_interrupted",
        fingerprint: `resume:${runId}`,
        evidence: { runId, coordinatorAttempt: 1 },
        nextAction: RESUME_NOTICE_ACTION,
        wakePolicy: { kind: "resume_native_run", runId, notBefore: new Date(Date.now() - 60_000).toISOString() },
        maxAttempts: 3,
        supersedeOnIdentityChange: true,
        ...input,
      });
    const readNotice = async (id: string) =>
      (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)))[0]!;
    /** The hold that a retirement records when the run's files need recovery. */
    const readWorkspaceHold = async (issueId: string, runId: string) => {
      const holds = await db.select().from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.cause, "native_continuation_requires_reconciliation"),
      ));
      expect(holds).toMatchObject([{ status: "resolved", evidence: { runId, automaticRecovery: { replay: "blocked" } } }]);
      return holds[0]!;
    };
    const readSettledActivity = (noticeId: string) =>
      db.select().from(activityLog).where(and(
        eq(activityLog.action, "issue.execution_recovery_settled"),
        sql`${activityLog.details}->>'recoveryActionId' = ${noticeId}`,
      ));

    /** Another company whose rows name this company's task and retired run. The schema allows both. */
    async function seedOtherCompany(f: { issueId: string; runId: string }) {
      const otherCompanyId = randomUUID();
      const otherAgentId = randomUUID();
      const otherRunId = randomUUID();
      await db.insert(companies).values({ id: otherCompanyId, name: "Other", issuePrefix: otherCompanyId.slice(0, 8) });
      await db.insert(agents).values({
        id: otherAgentId,
        companyId: otherCompanyId,
        name: "Other",
        adapterType: "paperclip_runner",
      });
      await db.insert(heartbeatRuns).values({
        id: otherRunId,
        companyId: otherCompanyId,
        agentId: otherAgentId,
        issueId: f.issueId,
        nativeIssueId: f.issueId,
        runtimeMode: "native",
        status: "queued",
        createdAt: new Date(),
        contextSnapshot: { issueId: f.issueId },
      });
      const notice = await openResumeNotice(f.issueId, f.runId, {
        companyId: otherCompanyId,
        ownerAgentId: otherAgentId,
        returnOwnerAgentId: otherAgentId,
      });
      const read = async () => ({
        run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, otherRunId)))[0],
        notice: await readNotice(notice.id),
      });
      return { otherRunId, read };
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

    it.each(["superseded", "lockLost"] as const)(
      "stops telling people to resume a retired run (%s)",
      async (kind) => {
        const f = await seedSupersededFailedRemoteRun(kind, true);
        expect(await executionProjectionForRun(db, companyId, f.runId)).toMatchObject({ nextAction: RESUME_INSTRUCTION });

        expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
          { kind: "blocked", runId: f.runId, reason: "native_retry_source_superseded" },
        ]);

        expect(await executionProjectionForRun(db, companyId, f.runId)).toMatchObject({
          label: "Continued in another run",
          successorRunId: f.newerRunId,
          nextAction: "This run stopped before it finished. Your saved work is kept.",
        });
      },
    );

    it.each(["superseded", "lockLost"] as const)(
      "settles the retired run's own resume notice in the transaction that retires it (%s)",
      async (kind) => {
        const f = await seedSupersededFailedRemoteRun(kind);
        const notice = await openResumeNotice(f.issueId, f.runId);
        // Record the top-level transaction of each write, so the case can show that both commit together.
        await db.execute(sql`create table notice_writes (source text, row_id text, xid text)`);
        await db.execute(sql`create function record_notice_write() returns trigger language plpgsql as $$ begin
          insert into notice_writes values (tg_table_name, to_jsonb(new)->>tg_argv[0], pg_current_xact_id()::text);
          return null; end $$`);
        await db.execute(sql`create trigger record_notice_write after update on native_run_finalizations
          for each row when (new.phase = 'terminal_failure') execute function record_notice_write('run_id')`);
        await db.execute(sql`create trigger record_notice_write after update on issue_recovery_actions
          for each row when (new.status = 'cancelled') execute function record_notice_write('id')`);
        try {
          expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
            { kind: "blocked", runId: f.runId, reason: "native_retry_source_superseded" },
          ]);

          expect(await readNotice(notice.id)).toMatchObject({
            status: "cancelled",
            outcome: "cancelled",
            resolvedAt: expect.any(Date),
          });
          expect(await issueRecoveryActionService(db).getActiveForIssue(companyId, f.issueId)).toBeNull();
          expect((await executionProjectionForRun(db, companyId, f.runId))?.nextAction).not.toBe(RESUME_INSTRUCTION);
          const writes = [...await db.execute<{ source: string; row_id: string; xid: string }>(
            sql`select distinct source, row_id, xid from notice_writes order by source`)];
          expect(writes).toEqual([
            { source: "issue_recovery_actions", row_id: notice.id, xid: expect.any(String) },
            { source: "native_run_finalizations", row_id: f.runId, xid: writes[0]!.xid },
          ]);
        } finally {
          await db.execute(sql`drop function record_notice_write() cascade`);
          await db.execute(sql`drop table notice_writes`);
        }
      },
    );

    it.each([
      "the newer run's own resume",
      "a person's",
      "a board hold on the same run",
      "one whose evidence names another run",
    ] as const)(
      "leaves a notice alone that is not the retired run's own resume: %s",
      async (owner) => {
        const f = await seedSupersededFailedRemoteRun();
        const notice = owner === "the newer run's own resume" ? await openResumeNotice(f.issueId, f.newerRunId)
          : owner === "a person's"
            ? await openResumeNotice(f.issueId, f.runId, { ownerType: "user", ownerAgentId: null, ownerUserId: "person" })
            : owner === "a board hold on the same run"
              ? await openResumeNotice(f.issueId, f.runId, { ownerType: "board", ownerAgentId: null, wakePolicy: null })
              : await openResumeNotice(f.issueId, f.runId, { evidence: { runId: f.newerRunId, coordinatorAttempt: 1 } });
        const before = await readNotice(notice.id);
        expect(before.status).toBe("active");

        expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
          { kind: "blocked", runId: f.runId, reason: "native_retry_source_superseded" },
        ]);

        expect(await readNotice(notice.id)).toEqual(before);
      },
    );

    it("stops telling people to resume a retry that a Stop ended", async () => {
      const f = await seedSupersededFailedRemoteRun("stopped", true);

      expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
        { kind: "blocked", runId: f.runId, reason: "native_retry_cancelled" },
      ]);

      expect(await executionProjectionForRun(db, companyId, f.runId)).toMatchObject({
        successorRunId: null,
        nextAction: "This run stopped before it finished. Your saved work is kept.",
      });
    });

    it.each(["superseded", "lockLost"] as const)(
      "loses no workspace recovery link when it settles a superseded retry's notice (%s)",
      async (kind) => {
        const f = await seedSupersededFailedRemoteRun(kind);
        const notice = await openResumeNotice(f.issueId, f.runId);

        await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] });
        const hold = await readWorkspaceHold(f.issueId, f.runId);
        await settleUnrecoverableExecutions(db);

        // The later pass skips a run with a recorded successor: it links and logs nothing for this notice.
        expect(await readSettledActivity(notice.id)).toEqual([]);
        expect((await readNotice(notice.id)).evidence).not.toHaveProperty("supersedingRecoveryActionId");
        expect(await readWorkspaceHold(f.issueId, f.runId)).toEqual(hold);
        // So only the retirement can close it.
        expect(await readNotice(notice.id)).toMatchObject({ status: "cancelled", outcome: "cancelled" });
      },
    );

    it("leaves a stopped retry's notice to the pass that links its workspace recovery", async () => {
      const f = await seedSupersededFailedRemoteRun("stoppedFollowed");
      const notice = await openResumeNotice(f.issueId, f.runId);

      expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
        { kind: "blocked", runId: f.runId, reason: "native_retry_cancelled" },
      ]);
      const hold = await readWorkspaceHold(f.issueId, f.runId);
      await settleUnrecoverableExecutions(db);

      expect(await readNotice(notice.id)).toMatchObject({
        status: "cancelled",
        outcome: "cancelled",
        wakePolicy: null,
        monitorPolicy: null,
        evidence: { runId: f.runId, supersedingRecoveryActionId: hold.id },
      });
      expect(await readSettledActivity(notice.id)).toMatchObject([
        { runId: f.runId, details: { outcome: "cancelled", supersedingRecoveryActionId: hold.id } },
      ]);
    });

    it("leaves the notice of a stopped retry to the pass that continues the task from it", async () => {
      const f = await seedSupersededFailedRemoteRun("stopped", true);
      const notice = await openResumeNotice(f.issueId, f.runId);
      const before = await readNotice(notice.id);

      await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] });
      expect(await readNotice(notice.id)).toEqual(before);

      await settleUnrecoverableExecutions(db);
      expect(await readNotice(notice.id)).toMatchObject({
        status: "resolved",
        outcome: "restored",
        evidence: { freshContinuation: { sourceRunId: f.runId } },
      });
    });

    it("does not take another company's run that names the task as the successor", async () => {
      const f = await seedSupersededFailedRemoteRun();
      const other = await seedOtherCompany(f);
      const before = await other.read();
      // Only the other company's run is newer now, so nothing supersedes this retry.
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, f.newerRunId));

      const dispositions = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] });

      expect(dispositions).toHaveLength(1);
      expect(dispositions[0]).not.toMatchObject({ reason: "native_retry_source_superseded" });
      const [coordinator] = await db
        .select()
        .from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator.failureCode).not.toBe("native_retry_superseded");
      expect(coordinator.failureDetail).not.toHaveProperty("successorRunId");
      expect(await other.read()).toEqual(before);
    });

    it("retires a superseded retry without a change to another company's rows that name it", async () => {
      const f = await seedSupersededFailedRemoteRun();
      const other = await seedOtherCompany(f);
      const before = await other.read();
      expect(before.notice).toMatchObject({ status: "active", wakePolicy: { runId: f.runId } });
      const notice = await openResumeNotice(f.issueId, f.runId);

      expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([
        { kind: "blocked", runId: f.runId, reason: "native_retry_source_superseded" },
      ]);

      expect(await other.read()).toEqual(before);
      const [coordinator] = await db
        .select()
        .from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator.failureDetail).toMatchObject({ successorRunId: f.newerRunId });
      expect(await readNotice(notice.id)).toMatchObject({ status: "cancelled" });
    });
  },
);
