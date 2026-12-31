import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, heartbeatRuns, issues, issueRecoveryActions } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { settleUnrecoverableExecutions, handOffAgedNativeTerminalHolds } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";
import { createSystemRecovery } from "../system-recovery-state.js";
import { assignedWorkSweep } from "../recovery/assigned-work-sweep.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const task = piCrashFixture();

  realProcessIt.each(["exit", "timeout"] as const)("a second %s on the same thread goes to the board once, never to a replacement", async fault => {
    const t = await task(fault);
    const runs = await t.recover(fault);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId, errorCode: "native_provider_process_crashed" });
    if (fault === "timeout") expect(runs[2]!.error).toMatch(/response timed out|exceeded its bounded response deadline/);
    expect(await t.status()).toBe("blocked");
    expect((await t.cards()).filter(item => item.subject.kind === "recovery_action")).toHaveLength(1);
    // Recovery of this run's files can finish after the crash. It does not authorize a third turn.
    const runId = runs[2]!.id;
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", returnOwnerAgentId: t.agentId, nextAction: "Files saved.", evidence: { runId,
        workspaceRestoreFailure: "restore_failed", systemRecovery: { ...createSystemRecovery(runId), state: "complete" },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked" } } });
    expect((await ensureFreshContinuation(t.db, { companyId: t.companyId, runId, trigger: "held_recovery" })).kind).toBe("person_owned");
    expect(await t.recover("ok")).toHaveLength(3);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board", evidence: { runId: runs[2]!.id } }]);
    expect(await t.opens()).toHaveLength(3);
  }, 180_000);

  realProcessIt("release finds the exact crash watchdog even with a resolved sibling already present", async () => {
    const t = await task("exit", "workspace");
    expect(await t.holds()).toHaveLength(2);
    expect(await t.status()).toBe("in_progress");
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "system", evidence: { runId: t.crashed.id } }]);
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("a person's saved input waiting at the crash goes with the kept conversation", async () => {
    const t = await task("exit", "message");
    const runs = await t.recover("ok");
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
    expect((await t.opens()).slice(0, 3)).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt("a provider that refuses the kept resume cannot create a fresh successor", async () => {
    const t = await task();
    const runs = await t.recover("refuse");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId, errorCode: "native_checkpoint_resume_refused" });
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
    expect(await t.recover("ok")).toHaveLength(3);
  }, 120_000);

  realProcessIt.each(["age", "excluded Retry"])("board handoff fences the assigned-work sweep and records the block: %s", async reason => {
    const t = await task();
    const at = new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1_000);
    if (reason === "age") await handOffAgedNativeTerminalHolds(t.db, at);
    else {
      // The durable Retry marker of a run which already kept its session.
      await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...t.crashed.contextSnapshot, taskRetryRequestId: randomUUID() } })
        .where(eq(heartbeatRuns.id, t.crashed.id));
      await settleUnrecoverableExecutions(t.db, new Date());
    }
    expect(await t.holds()).toMatchObject([{ ownerType: "board", status: "active" }]);
    const sweep = assignedWorkSweep(t.db, { enqueueWakeup: t.heartbeat.wakeup, now: () => at });
    const check = await sweep.checkIssue({ companyId: t.companyId, issueId: t.issueId });
    const runs = await t.drain();
    expect(runs, `sweep: ${check?.outcome}`).toHaveLength(2);
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(issue!.status).toBe("blocked");
    expect((await t.holds())[0]!.evidence.nativeFailureBlock).toEqual({ runId: t.crashed.id, statusVersion: issue!.statusVersion });
    const blocks = await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId),
      eq(activityLog.runId, t.crashed.id), eq(activityLog.action, "issue.updated")));
    expect(blocks).toMatchObject([{ details: { status: "blocked", previousStatus: "in_progress", unblockOwner: "board" } }]);
  }, 120_000);

  realProcessIt("ordinary system admission cannot race the watchdog or bypass a board wait", async () => {
    const t = await task();
    const wake = () => t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId: t.issueId, mutation: "assigned_work_invariant" }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source: "issue.assigned_work_invariant", previousRunId: t.crashed.id } });
    const before = await wake();
    await t.drain();
    expect(before?.id).toBeUndefined();
    await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
    const after = await wake();
    expect(await t.drain()).toHaveLength(2);
    expect(after?.id).toBeUndefined();
  }, 120_000);

  realProcessIt("a resolved workspace sibling cannot continue a crash the board holds", async () => {
    const t = await task();
    await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `workspace:${t.crashed.id}`, status: "resolved", outcome: "blocked",
      ownerType: "system", returnOwnerAgentId: t.agentId, nextAction: "Files saved.", evidence: { runId: t.crashed.id,
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: t.crashed.id, replay: "blocked" } } });
    const result = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: t.crashed.id, trigger: "held_recovery" });
    expect(result.kind).toBe("person_owned");
    expect(await t.recover("ok")).toHaveLength(2);
  }, 120_000);
});
