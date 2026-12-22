import { randomUUID } from "node:crypto";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { agentTaskSessions, agentWakeupRequests, chatActions, chatPublications, environmentLeases,
  heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createChatChannelHarness } from "./harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";
import { createGitHubHarness } from "./github-harness.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { scopedRunnerdStateRoot } from "../../services/native-runtime/native-session-executor.js";

describeEmbeddedPostgres("failed chat Retry backup exhaustion", () => {
  const h = createChatChannelHarness();
  const rf = createRetryFixtures(h, createGitHubHarness(h));
  let db!: typeof h.db;
  beforeAll(() => { db = h.db; });
  afterEach(() => vi.unstubAllEnvs());

  it("retires the linked deferred wake and publishes the not-started notice when backup refusals run out", async () => {
    const context = await rf.deferredFailedRetryNoticeFixture();
    const actionId = context.retry.chatActionId!;
    // The first attempt saved the Retry behind the fixture's recovery hold.
    await context.admit();
    const companyId = context.fixture.companyId;
    const issueId = context.issue.id;
    const agentId = context.fixture.assignedAgentId;
    const runId = context.runId;
    const stateRoot = mkdtempSync(join(tmpdir(), "paperclip-backup-exhaustion-"));
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", stateRoot);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "test-bucket");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    try {
      const [action] = await db.select().from(chatActions).where(eq(chatActions.id, actionId));
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, actionId));
      expect(action?.kind).toBe("failed_run_retry");
      expect(wake?.status).toBe("deferred_issue_execution");
      expect(wake?.runId).toBeNull();

      // Remove the remote-cleanup hold used by the shared fixture and install
      // an exact suspended local checkpoint that only the durable store lacks.
      await db.delete(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId)));
      await db.delete(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null, status: "blocked" }).where(eq(issues.id, issueId));
      const nativeSessionId = randomUUID(), runnerInstanceId = randomUUID();
      const execution = {
        schema: "paperclip.native-execution-input.v1",
        provider: { kind: "codex", model: null },
        binding: { companyId, runId, issueId, agentId, executionWorkspaceId: randomUUID() },
        task: { identifier: context.issue.identifier, title: "Retried task", description: null,
          prompt: "Retried task", workMode: "standard" },
        workspace: { cwd: join(stateRoot, "workspace"), repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: nativeSessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: randomUUID(), sha256: "a".repeat(64), schemaVersion: "paperclip.completion-contract.v1",
          contract: { revision: "retry-v1", objective: "Retried task",
            criteria: [{ id: "response", requirement: "Return the requested answer" }] } },
        interactionResponses: [], credentialBindings: [],
      } as never;
      const checkpoint = { identity: { companyId, issueId, agentId, runId, sessionId: nativeSessionId },
        sessionId: nativeSessionId, providerSessionId: randomUUID(), cursor: null, terminal: null,
        semanticResult: null, terminalTurns: [] };
      const finishedAt = new Date();
      await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId,
        nativePhase: "terminal_failure", nativeSessionId, runnerInstanceId, status: "failed",
        errorCode: "adapter_failed", error: "provider_process_exited", finishedAt,
        processPid: 999_999_999, processGroupId: 999_999_999,
        runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: checkpoint },
      }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 4,
        recoveryState: "blocked", failureCode: "native_session_retry_exhausted",
        failureDetail: { originalFailureCode: "provider_process_exited", recoveryMode: "exact_checkpoint_resume",
          providerSessionEstablished: true, providerEventsExist: false, checkpointExists: true },
        leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: null, resultId: null,
      }).where(eq(nativeRunFinalizations.runId, runId));
      await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
        provider: "local", providerLeaseId: randomUUID(), status: "released", leasePolicy: "ephemeral",
        cleanupStatus: "success", releasedAt: finishedAt });
      const scope = scopedRunnerdStateRoot(execution);
      mkdirSync(join(scope, "control-plane"), { recursive: true, mode: 0o700 });
      writeFileSync(join(scope, "control-plane", "control-plane-state.json"), JSON.stringify({
        schema: "paperclip.runner.durable.control-plane-state.v1",
        identity: { runId, runnerInstanceId, environmentLeaseId: randomUUID(), normalizedSessionId: nativeSessionId },
        ackedSourceSeq: 7,
      }), { mode: 0o600 });
      await db.delete(agentTaskSessions).where(eq(agentTaskSessions.companyId, companyId));
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner",
        taskKey: issueId, lastRunId: runId, sessionParamsJson: { sessionId: nativeSessionId } });

      // Nine attempts share the same retryable-nothing refusal: no store copy.
      for (let attempt = 0; attempt < 9; attempt++) {
        await db.update(chatActions).set({ status: "issued", updatedAt: new Date(0),
          result: { code: "failed_chat_retry_queued", attemptCount: attempt } }).where(eq(chatActions.id, actionId));
        const receipt = await context.service.processFailedChatRunRetry(actionId);
        const [settledAction] = await db.select().from(chatActions).where(eq(chatActions.id, actionId));
        expect(settledAction?.result).toMatchObject({ code: "failed_chat_retry_backup_unavailable" });
        if (attempt < 8) {
          expect(settledAction?.result).toMatchObject({ retryable: true });
          expect(receipt.status).toBe("deferred");
        } else {
          expect(settledAction?.result).toMatchObject({ retryable: false, reason: "store_copy_missing", slot: "store" });
          expect(receipt.status).toBe("failed");
        }
      }
      const [finalWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, actionId));
      const [finalAction] = await db.select().from(chatActions).where(eq(chatActions.id, actionId));
      expect(finalWake).toMatchObject({ status: "failed", runId: null });
      expect(finalAction).toMatchObject({ status: "failed" });
      expect(finalAction?.result).toMatchObject({ code: "failed_chat_retry_backup_unavailable", retryable: false });

      await context.service.reconcileFailedRetryNotices({ scope: { companyId, issueId } });
      const publications = await db.select().from(chatPublications)
        .where(sql`${chatPublications.issueId} = ${issueId}`).orderBy(desc(chatPublications.createdAt));
      const notice = publications.find(row => JSON.stringify(row.payload).includes("This retry was not started."));
      expect(notice).toBeTruthy();
      expect(JSON.stringify(notice?.payload)).not.toContain("Your retry is queued.");
      expect(notice?.payload).toMatchObject({ text: "This retry was not started. Open the task in Paperclip for details.",
        progressState: "failed" });
    } finally {
      rmSync(stateRoot, { recursive: true, force: true });
    }
  }, 60_000);
});
