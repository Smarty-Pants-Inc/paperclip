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
import { freshAfterReset } from "../../__tests__/helpers/reset-before-turn.fork.js";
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

  realProcessIt.each([
    ["manual", false], ["forced manual", true], ["assignment", true], ["comment", false], ["monitor", false],
  ] as const)("run Retry after failed setup: %s wake, reset %s", async (kind, fresh) => {
    const t = await open(undefined, true);
    const { agentId, heartbeat, issueId, owner } = t;
    // Lose the preparation write before native selection. Neither the provider
    // nor completion's task-session publisher has been entered at this point.
    await t.db.execute(sql.raw(`create or replace function refuse_preparation() returns trigger language plpgsql as $$ begin
      raise exception 'setup ledger unavailable'; end $$;
      create trigger refuse_preparation before update of usage_json on heartbeat_runs for each row
        when (new.status = 'running' and new.usage_json ? 'ledgerScope') execute function refuse_preparation()`));
    const wake = async () => {
      if (kind === "comment") return next(t, t.first.id, "comment");
      if (kind === "monitor") {
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due",
          requestedByActorType: "system", requestedByActorId: "heartbeat_scheduler", payload: { issueId, source: "scheduled" },
          contextSnapshot: { issueId, source: "issue.monitor", wakeReason: "issue_monitor_due" } });
      } else if (kind === "assignment") {
        await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, mutation: "update" },
          contextSnapshot: { issueId, source: "issue.update", wakeReason: "issue_assigned" } });
      } else {
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true,
          requestedByActorType: "user", requestedByActorId: owner, payload: { issueId },
          contextSnapshot: { triggeredBy: "board", actorId: owner, responsibleUserId: owner, forceFreshSession: fresh } });
      }
      return t.drain();
    };
    const runs = await wake().finally(() => t.db.execute(sql`drop trigger refuse_preparation on heartbeat_runs`));
    const failed = runs[1]!;
    expect(failed?.contextSnapshot?.forceFreshSession === true).toBe(kind === "forced manual");
    expect(failed).toMatchObject({ status: "failed", runtimeMode: "legacy",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(runs).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const [pointer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    expect(pointer?.sessionParamsJson?.sessionId).toBe(t.first.nativeSessionId);
    const [, , retried] = await next(t, failed.id, "run Retry");
    expect(retried?.status, retried?.error ?? "retry").toBe("succeeded");
    expect.soft(retried?.nativeSessionId === t.first.nativeSessionId).toBe(!fresh);
    expect(await t.opens()).toEqual(["thread/start:-", fresh ? "thread/start:-" : t.resume]);
  }, 60_000);


  realProcessIt.each(["resume", "reset during setup"])("a failed Runner bootstrap before native selection: %s", async mode => {
    const t = await open("chat", true);
    t.edits.beforeDispatch = async () => {
      delete t.edits.beforeDispatch;
      if (mode !== "resume") t.edits.duringSetup = async () => {
        delete t.edits.duringSetup;
        await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      };
      throw new Error("Workspace preparation failed before selection");
    };
    const [, failed, continuation] = await t.wake();
    expect(failed).toMatchObject({ status: "failed", runtimeMode: "legacy", runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    const source = { companyId: t.companyId, runId: failed!.id };
    for (const change of [
      { resultJson: sql`${heartbeatRuns.resultJson} #- '{executionRecovery,providerWorkStarted}'` },
      { runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{adapterDispatch,adapterType}', '"process"'::jsonb)` },
    ]) {
      const rollback = new Error("rollback probe");
      await expect(t.db.transaction(async tx => {
        await tx.update(heartbeatRuns).set(change).where(eq(heartbeatRuns.id, source.runId));
        expect(await nativeSessionUntouchedBySourceRun(tx, source)).toBe(false);
        throw rollback;
      })).rejects.toBe(rollback);
    }
    expect(continuation?.retryOfRunId).toBe(source.runId);
    expect(await t.opens()).toEqual(mode === "resume" ? ["thread/start:-", t.resume] : ["thread/start:-"]);
    expect(continuation).toMatchObject({ status: mode === "resume" ? "succeeded" : "cancelled", nativeSessionId: t.first.nativeSessionId });
    if (mode !== "resume") {
      await freshAfterReset(t, continuation!.id);
      expect(await t.opens()).toEqual(["thread/start:-", "thread/start:-"]);
    }
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);
});
