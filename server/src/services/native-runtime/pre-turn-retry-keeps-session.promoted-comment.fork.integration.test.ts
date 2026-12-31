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

  realProcessIt.each(["resume", "reset", "replaced before promotion"])("a promoted saved comment is bound to the receiver: %s", async mode => {
    const t = await open("chat");
    const { db, issueId, companyId, agentId, heartbeat } = t;
    const id = await neverAttached(t);
    const waiting = await saveCommentBeforeRelease(t, id);
    const decision = await ensureFreshContinuation(db, { companyId, runId: id, trigger: "recovery_refused" });
    expect(decision).toMatchObject({ kind: "continued", delivery: "saved_input" });
    if (mode === "replaced before promotion") {
      const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
      expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
      await db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    }
    if (mode === "reset") t.edits.afterResume = async () => {
      delete t.edits.afterResume;
      expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
    };
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const [, , receiver] = await t.drain();
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting!.id));
    expect(wake).toMatchObject({ reason: "issue_execution_promoted", runId: receiver?.id });
    expect(receiver?.retryOfRunId).toBeNull();
    expect.soft(receiver?.contextSnapshot?.preTurnRetrySession).toMatchObject({ receivingRunId: receiver!.id, lastRunId: t.first.id });
    expect.soft(await readFile(t.turns, "utf8")).toBe(mode === "resume" ? "turn\nturn\n" : "turn\n");
    expect(await t.opens()).toEqual(mode === "replaced before promotion" ? ["thread/start:-"] : ["thread/start:-", t.resume]);
    if (mode === "reset") {
      await freshAfterReset(t, receiver!.id);
      expect((await t.inputs()).map(text => text.split("Please check April too.").length - 1)).toEqual([0, 1]);
    } else if (mode !== "resume") expect(receiver?.errorCode).toBe("native_checkpoint_resume_refused");
    else expect(receiver?.status).toBe("succeeded");
  }, 60_000);

  realProcessIt.each(["resume", "reset", "replaced"])("upgrade with a pending keep from the previous writer: %s", async mode => {
    const t = await open("chat");
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed?.resultJson?.failureCause).toBe("native_predecessor_retirement_unproven");
    const decision = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: failed!.id, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    if (decision.kind !== "continued") return;
    // The previous release recorded session=kept without persisting a pointer ID.
    const [old] = await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,preTurnWriter}'` })
      .where(eq(issueRecoveryActions.id, decision.recoveryActionId)).returning();
    expect(old!.evidence).toMatchObject({ freshContinuation: { session: "kept" }, continuationDelivery: "pending" });
    const [pointer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    if (mode !== "resume") expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    if (mode === "replaced") await t.db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const runs = await t.drain();
    const [action] = await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
    if (mode !== "resume") {
      expect(runs).toHaveLength(2);
      expect(await t.opens()).toEqual(["thread/start:-"]);
      expect(action).toMatchObject({ outcome: "blocked", evidence: { continuationDelivery: "exhausted" } });
      expect(action?.nextAction).toMatch(/conversation/);
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(task?.status).toBe("blocked");
    } else {
      expect(action?.evidence).toMatchObject({ continuationDelivery: "delivered", freshContinuation: { preTurnWriter: { id: pointer!.id } } });
      expect(runs[2]?.status).toBe("succeeded");
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    }
  }, 60_000);


  realProcessIt.each(["missing", "replaced"])("Reset between a recovery decision and delivery: %s writer", async change => {
    const t = await open(undefined, true);
    const id = await neverAttached(t);
    const decision = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: id, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    const [before] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    // Even a new row naming the same thread cannot inherit an earlier decision.
    if (change === "replaced") await t.db.insert(agentTaskSessions).values({ ...before!, id: randomUUID() });
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    expect(await t.drain()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-"]);
    expect(await t.holds()).toMatchObject([{ evidence: { continuationDelivery: "invalidated" } }]);
  }, 60_000);


  realProcessIt("an ingress failure followed by a refused predecessor still resumes the original chat", async () => {
    const t = await open("chat");
    const id = await neverAttached(t);
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, , failed] = await next(t, id, "comment");
    expect(failed).toMatchObject({ status: "failed", errorCode: "adapter_failed", nativeSessionId: t.first.nativeSessionId,
      resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    const runs = await next(t, failed!.id, "system");
    expect(runs[3]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 60_000);


  realProcessIt("an inconclusive provider check is not a before-turn receipt", async () => {
    const t = await open("chat");
    t.edits.beforeResume = async () => {
      delete t.edits.beforeResume;
      await runRemoteProviderVerification(async () => {
        const check = spawnSync(join(t.root, "missing-verifier"), [], { encoding: "utf8" });
        if (check.error) throw check.error;
        return { exitCode: check.status, signal: check.signal, timedOut: false, stdout: check.stdout, stderr: check.stderr };
      }, "provider pack");
    };
    const [, failed] = await t.wake();
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed!.id));
    expect(owner?.failureDetail?.originalFailureCode).toBe("runner_remote_provider_verification_unavailable");
    expect(owner?.failureDetail).not.toHaveProperty("beforeFirstTurn");
    expect(await nativeSessionUntouchedBySourceRun(t.db, { companyId: t.companyId, runId: failed!.id })).toBe(false);
    expect(await t.opens()).toEqual(["thread/start:-"]);
  }, 60_000);

});
