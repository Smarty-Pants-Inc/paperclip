import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { RunnerIngressConnectionError, type RunnerIngressSignInProgress } from "../../realtime/runner-prp-outbound.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "../../__tests__/helpers/attention-service-harness.js";

process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");

// Caught RED only: the stand-in backend at the provider boundary exists for this
// one reproduction of the persistence bug across same-run retries. On the
// pre-fix tree the first failure history entry has no runnerIngressSignIn
// because the retry path clears failureDetail, and this test fails there. This
// case proves only that persistence fix; it is not evidence for the sign-in
// progress path itself. That path is exercised black-box over a real WebSocket
// in server/src/realtime/runner-prp-auth-progress.integration.test.ts and the
// production provider credential path in
// server/src/__tests__/resumed-warm-ingress-current-run-identity.fork.integration.test.ts;
// booting the Rust runnerd binary here would add a heavy build without changing
// what this persistence reproduction proves.

interface HistoryEntry {
  disposition?: string;
  reason?: string;
  providerAttempt?: number;
  controllerBootId?: string;
  controllerGeneration?: number | null;
  runnerIngressSignIn?: RunnerIngressSignInProgress;
  [key: string]: unknown;
}

const RUNNER_VERSION = "0.3.0";
const RUNNER_DIGEST = `sha256:${"a".repeat(64)}`;

function failingIngress(progress: RunnerIngressSignInProgress) {
  const error = new RunnerIngressConnectionError(
    "runner_ingress_unavailable",
    "Runner ingress connection failed.",
    {
      cause: Object.assign(new Error("runner_ingress_upgrade_rejected"), { statusCode: null }),
      signInProgress: progress,
    },
  );
  const abort = async () => { throw error; };
  return { descriptor: abort, openSession: abort };
}

describeAttentionEmbeddedPostgres("failed ingress sign-in diagnostics survive a same-run retry", () => {
  const h = createAttentionServiceHarness();

  it("keeps both attempts' allowlisted sign-in diagnostics in durable recovery history", async () => {
    const db = h.db;
    const tempRoot = mkdtempSync(resolve(tmpdir(), "native-ingress-signin-"));
    try {
      const companyId = randomUUID();
      const agentId = randomUUID();
      const userId = randomUUID();
      const runId = randomUUID();
      await db.insert(authUsers).values({
        id: userId,
        name: "Owner",
        email: `${userId}@example.invalid`,
        createdAt: new Date(),
        updatedAt: new Date(),
      });
      await db.insert(companies).values({
        id: companyId,
        name: "Ingress sign-in",
        issuePrefix: "SGN",
        requireBoardApprovalForNewAgents: false,
        defaultResponsibleUserId: userId,
      });
      await db.insert(companyMemberships).values({
        companyId,
        principalType: "user",
        principalId: userId,
        status: "active",
        membershipRole: "owner",
      });
      await db.insert(agents).values({
        id: agentId,
        companyId,
        name: "Ingress runner",
        role: "engineer",
        status: "active",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "test-model" },
        runtimeConfig: {},
        permissions: {},
      });
      const [issue] = await db.insert(issues).values({
        companyId,
        title: "Sign in to the runner",
        status: "in_progress",
        workMode: "standard",
        assigneeAgentId: agentId,
        createdByUserId: userId,
        responsibleUserId: userId,
      }).returning();
      const issueId = issue!.id;
      const [run] = await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        issueId,
        nativeIssueId: issueId,
        status: "running",
        runtimeMode: "native",
        startedAt: new Date(),
        responsibleUserId: userId,
        contextSnapshot: { issueId },
      }).returning();
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
      const native = await prepareNativeHeartbeatRun({
        db,
        run: run!,
        issue: issue!,
        environmentLeaseId: `lease-${runId}`,
      });
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
      const execution: NativeExecutionInputV1 = {
        schema: "paperclip.native-execution-input.v1",
        binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
        provider: { kind: "codex", model: "test-model" },
        task: {
          identifier: issueId,
          title: issue!.title,
          description: null,
          prompt: "Sign in and continue.",
          workMode: "standard",
        },
        workspace: { cwd: tempRoot, repoUrl: null, repoRef: null, branchName: null },
        session: {
          normalizedSessionId: native.normalizedSessionId,
          driverKind: "codex_app_server",
          protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
        },
        completionContract: {
          id: contract!.id,
          sha256: contract!.canonicalSha256,
          schemaVersion: "paperclip.completion-contract.v1",
          contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
        },
        interactionResponses: [],
        credentialBindings: [],
      };
      await db.update(heartbeatRuns).set({
        runnerProfileJson: { nativeExecutionInput: execution },
      }).where(eq(heartbeatRuns.id, runId));

      // A real durable controller checkpoint of a Runner that never authenticated: both
      // bootstrap commands are still pending and no connection or event exists. This is
      // what lets the executor prove the failure happened before any provider work.
      const identity = {
        runnerInstanceId: native.runnerInstanceId,
        environmentLeaseId: native.environmentLeaseId,
        runId,
        normalizedSessionId: native.normalizedSessionId,
        turnId: native.turnId,
        itemId: native.itemId,
      };
      const seedCore = new DurablePrpControlPlane({
        stateDirectory: resolve(tempRoot, "control-plane"),
        identity,
        expectedRunnerVersion: RUNNER_VERSION,
        expectedRunnerDigest: RUNNER_DIGEST,
      });
      let captured!: Parameters<Parameters<typeof seedCore.setCheckpointPersistence>[0]>[0];
      seedCore.setCheckpointPersistence(async checkpoint => { captured = checkpoint; });
      seedCore.persistRunAttachTemplate({
        provider: { kind: "codex", command: "codex", instructions: "fixture" },
        authorizedTools: {},
      });
      seedCore.queueCommand("run.prepare", {
        provider: { kind: "codex", command: "codex", instructions: "fixture" },
        authorizedTools: {},
      });
      seedCore.queueCommand("session.open", { reuse: "same_session" });
      await seedCore.flushCheckpoint();
      await seedCore.stop();
      const cipher = createLocalEncryptedCipher("write");
      await db.insert(nativeRunnerCheckpoints).values([...captured.records].map(([part, contents]) => ({
        companyId,
        issueId,
        runId,
        part,
        material: cipher.encrypt(JSON.stringify({ companyId, issueId, runId, part, contents })),
      })));

      const firstDiagnostic: RunnerIngressSignInProgress = {
        stage: "challenge_sent",
        outcome: "deadline",
        attempts: 3,
      };
      await expect(executePaperclipNativeSession({
        db,
        execution,
        runnerInstanceId: native.runnerInstanceId,
        backend: failingIngress(firstDiagnostic),
      })).rejects.toThrow("runner_ingress_unavailable");

      const [afterFirst] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(afterFirst).toMatchObject({
        phase: "retryable_failure",
        failureCode: "native_session_interrupted",
        failureDetail: {
          originalFailureCode: "runner_ingress_startup_failed",
          recoveryMode: "bootstrap_retry",
        },
      });
      const firstHistory = (afterFirst!.recoveryHistory ?? []) as HistoryEntry[];
      expect(firstHistory.at(-1)).toMatchObject({
        disposition: "retryable_failure",
        reason: "runner_ingress_startup_failed",
        providerAttempt: 1,
        runnerIngressSignIn: firstDiagnostic,
      });

      const claims = await claimNativeSessionResumptions({
        db,
        runIds: [runId],
        runnerInstanceId: native.runnerInstanceId,
        now: afterFirst!.nextAttemptAt!,
        onError: error => { throw error; },
      });
      expect(claims).toMatchObject([{ runId, attempt: 1 }]);
      const [claimed] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(claimed!.failureDetail).toEqual({ runnerIngressSignIn: firstDiagnostic });

      const secondDiagnostic: RunnerIngressSignInProgress = {
        stage: "auth_hello_received",
        outcome: "rejected",
        httpStatus: 403,
        closeCode: 1008,
        attempts: 5,
      };
      await expect(executePaperclipNativeSession({
        db,
        execution,
        runnerInstanceId: native.runnerInstanceId,
        leaseOwner: claims[0]!.leaseOwner,
        backend: failingIngress(secondDiagnostic),
      })).rejects.toThrow("runner_ingress_unavailable");

      const [afterRetry] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(afterRetry).toMatchObject({
        phase: "retryable_failure",
        failureCode: "native_session_interrupted",
        failureDetail: {
          originalFailureCode: "runner_ingress_startup_failed",
          recoveryMode: "bootstrap_retry",
        },
      });
      const failures = ((afterRetry!.recoveryHistory ?? []) as HistoryEntry[])
        .filter(entry => entry.disposition === "retryable_failure" && entry.reason === "runner_ingress_startup_failed");
      expect(failures).toHaveLength(2);
      expect(failures.map(entry => entry.providerAttempt)).toEqual([1, 2]);
      expect(failures.map(entry => entry.runnerIngressSignIn)).toEqual([firstDiagnostic, secondDiagnostic]);
      expect(afterRetry!.failureDetail).toMatchObject({ runnerIngressSignIn: secondDiagnostic });
      const [runAfterSecond] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(runAfterSecond!.resultJson).toMatchObject({ runnerIngressSignIn: secondDiagnostic });

      // A further same-run attempt that fails before sign-in is attempted must not
      // erase the last diagnostic: only a newer diagnostic replaces it.
      const nextClaims = await claimNativeSessionResumptions({
        db,
        runIds: [runId],
        runnerInstanceId: native.runnerInstanceId,
        now: afterRetry!.nextAttemptAt!,
        onError: error => { throw error; },
      });
      expect(nextClaims).toMatchObject([{ runId, attempt: 2 }]);
      const initializeFailed = async () => { throw new Error("provider_initialize_timeout"); };
      await expect(executePaperclipNativeSession({
        db,
        execution,
        runnerInstanceId: native.runnerInstanceId,
        leaseOwner: nextClaims[0]!.leaseOwner,
        backend: { descriptor: initializeFailed, openSession: initializeFailed },
      })).rejects.toThrow("provider_initialize_timeout");
      const [afterThird] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const retained = ((afterThird!.recoveryHistory ?? []) as HistoryEntry[])
        .filter(entry => entry.reason === "runner_ingress_startup_failed");
      expect(retained.map(entry => entry.runnerIngressSignIn)).toEqual([firstDiagnostic, secondDiagnostic]);
      expect(afterThird!.failureDetail).toMatchObject({ runnerIngressSignIn: secondDiagnostic });
      const [runAfterThird] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(runAfterThird!.resultJson).toMatchObject({ runnerIngressSignIn: secondDiagnostic });
    } finally {
      rmSync(tempRoot, { recursive: true, force: true });
    }
  }, 60_000);
});
