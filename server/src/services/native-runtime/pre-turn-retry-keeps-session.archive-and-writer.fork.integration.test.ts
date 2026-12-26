import { spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { and, asc, eq, sql } from "drizzle-orm";
import { WebSocketServer } from "ws";
import express from "express";
import request from "supertest";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import { DurablePrpControlPlane, type DurablePrpCheckpoint, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { detachNativeSessionsForRestart, nativeSessionFailureSourceCode, REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT } from "./native-session-executor.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { assertPreTurnRetrySession } from "./pre-turn-session.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { describeEmbeddedPostgres, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { ensureFreshContinuation, nativeSessionUntouchedBySourceRun } from "../fresh-continuation-fallback.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { writeDeferredExecutionWait } from "../deferred-execution-wait.js";
import { requestTaskRetry } from "../task-retry.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { issueService } from "../issues.js";
import { retireSandboxRunnerPortHolders } from "./sandbox-runner-port-holders.js";
import { verifiedTurnSignalSequence } from "./native-tool-receipt-limit.js";
import { NATIVE_TOOL_CALL_LIMIT_NOTICE } from "./native-tool-call-limit.js";
import { runRemoteProviderVerification } from "./remote-provider-pack.js";
import { next, neverAttached, refuseRetirement, remoteWriter, saveCommentBeforeRelease, type Task } from "../../__tests__/helpers/pre-turn-retry-fixture.js";

describeEmbeddedPostgres("a failed start never spent a turn of the saved conversation", () => {
  const open = piConversationFixture();
  // Use the same disposable key from the opening turn through the last checkpoint read.
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex")); });
  afterEach(() => { vi.unstubAllEnvs(); });

  realProcessIt.each(["follow-up", "task Retry"])("an authority archive failure before the turn preserves the saved conversation: %s", async start => {
    const t = await open("chat", start === "task Retry");
    let retrySource: string | undefined;
    if (start === "task Retry") {
      t.edits.beforeResume = async execution => {
        delete t.edits.beforeResume;
        await refuseRetirement(t, execution.binding.runId);
      };
      const [, prior] = await t.wake();
      expect(prior?.resultJson).toMatchObject({ failureCause: "native_predecessor_retirement_unproven" });
      retrySource = prior!.id;
    }
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await remoteWriter(t, execution.binding.runId);
      const archive = join(t.root, "empty", "archive");
      const moved = spawnSync("sh", ["-c", REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT, "paperclip-runner-authority-archive",
        join(t.root, "empty", "runner-state.json"), archive, join(archive, "runner-state.json")]);
      if (moved.status !== 0) throw new Error("native_session_recovery_failed: runner_remote_authority_archive_failed");
    };
    const failed = (retrySource ? await next(t, retrySource, start) : await t.wake()).at(-1);
    if (retrySource) expect(failed?.contextSnapshot?.taskRetryRequestId).toBeTruthy();
    expect(failed, failed?.error ?? "archive").toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: t.first.nativeSessionId });
    expect(failed!.error).toContain("runner_remote_authority_archive_failed");
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed!.id));
    expect(owner).toMatchObject({ attempt: 1, resultId: null, failureDetail: { providerEventsExist: false } });
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const runs = await next(t, failed!.id, "system");
    expect(runs.at(-1)?.contextSnapshot?.wakeReason).toBe("issue_recovery_action_restored");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(runs.at(-1)!.status).toBe("succeeded");
    expect(owner!.failureDetail?.beforeFirstTurn).toBe(true);
  }, 60_000);

  realProcessIt.each(["duringSetup", "afterResume"] as const)("Reset Sessions wins before the retry's first turn: %s", async phase => {
    const t = await open("chat");
    const id = await neverAttached(t);
    t.edits[phase] = async () => {
      delete t.edits[phase];
      expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    };
    const runs = await next(t, id, "comment");
    expect(await readFile(t.turns, "utf8")).toBe("turn\n");
    expect(runs[2]?.errorCode).toBe("native_checkpoint_resume_refused");
    expect(await t.opens()).toEqual(phase === "duringSetup" ? ["thread/start:-"] : ["thread/start:-", t.resume]);
    expect(await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId))).toHaveLength(0);
  }, 60_000);

  realProcessIt.each(["system", "task Retry", "changed workspace", "run Retry", "comment", "/new"])("unsettled predecessor, then %s", async carrier => {
    const t = await open("chat", carrier === "task Retry");
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed, failed?.error ?? "retirement").toMatchObject({ status: "failed", errorCode: "native_predecessor_retirement_unproven",
      resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    expect(failed!.error).toContain("runner_port_holder_owner_not_settled");
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const runs = await next(t, failed!.id, carrier === "changed workspace" ? "task Retry" : carrier);
    const continued = runs[2];
    expect(runs).toHaveLength(3);
    if (carrier === "changed workspace") {
      expect(await t.opens()).toEqual(["thread/start:-"]);
      expect(continued!.errorCode).toBe("native_checkpoint_resume_refused");
      const [saved] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
      expect(saved?.sessionParamsJson?.sessionId).toBe(t.first.nativeSessionId);
      return;
    }
    expect(await t.opens()).toEqual(["thread/start:-", carrier === "/new" ? "thread/start:-" : t.resume]);
    expect(continued!.status, continued!.error ?? "reply").toBe("succeeded");
    if (carrier !== "/new") expect(continued!.nativeSessionId).toBe(t.first.nativeSessionId);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);
});
