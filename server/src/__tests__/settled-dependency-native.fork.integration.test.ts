// test-budget:allow-standalone-db: Runner startup needs real timers and its own runtime, unlike the deferred receipt suite.
import { readFile } from "node:fs/promises";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { issueService } from "../services/issues.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { piCrashFixture } from "./helpers/pi-crash-continuation-hq.fork.js";

describeEmbeddedPostgres("a settled dependency wake during native setup", () => {
  const task = piCrashFixture();
  realProcessIt.each(["duringSetup", "afterResume", "new prerequisite", "unchanged"] as const)("checks ownership: %s", async phase => {
    const t = await task();
    const { db, issueId, companyId, agentId, crashed } = t;
    await t.settle();
    // Use the real failed run, but only the deferred dependency owns the next turn.
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || '{"continuationDelivery":"invalidated"}'::jsonb` })
      .where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [blocker] = await db.insert(issues).values({ companyId, title: "Report ready", status: "done", completedAt: new Date() }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issueId, type: "blocks" });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system", requestedAt: crashed.startedAt!,
      idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blocker.id }),
      payload: { issueId, resolvedBlockerIssueId: blocker.id, dependencyWait: { runId: crashed.id, statusVersion: issue.statusVersion,
        lastStatusDecisionId: issue.lastStatusDecisionId }, _paperclipWakeContext: { issueId, taskId: issueId,
        wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: blocker.id } } }).returning();
    const unblockDescriptor = { owner: "board" as const, action: "Wait for sign-off." };
    let prerequisite: string | undefined, changed = false;
    if (phase === "new prerequisite") t.edits.afterResume = async () => {
      delete t.edits.afterResume;
      const [next] = await db.insert(issues).values({ companyId, title: "April figures", status: "todo" }).returning();
      prerequisite = next.id;
      const edited = await issueService(db).update(issueId, { actorUserId: t.owner, blockedByIssueIds: [blocker.id, next.id] });
      expect(edited).toMatchObject({ status: "in_progress", statusVersion: issue.statusVersion });
      changed = true;
    };
    else if (phase !== "unchanged") t.edits[phase] = async () => {
      delete t.edits[phase];
      await issueService(db).update(issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
      changed = true;
    };
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id, onError: e => { throw e; } });
    const runs = await t.drain();
    // Without this, a hook that no longer fires leaves a task that nobody changed.
    expect(changed).toBe(phase !== "unchanged");
    expect(runs[2]).toMatchObject({ wakeupRequestId: wake.id, contextSnapshot: { settledDependencyDecision: { wakeId: wake.id } } });
    expect({ opened: await t.opens(), turns: await readFile(t.turns, "utf8"), reserved: runs[2]?.resultJson?.firstTurnDispatchCommitted })
      .toEqual({ opened: ["thread/start:-", t.resume, ...(phase === "duringSetup" ? [] : [t.resume])],
        turns: phase === "unchanged" ? "turn\nturn\n" : "turn\n", reserved: phase === "unchanged" ? true : undefined });
    if (phase !== "unchanged") {
      expect(await issueService(db).getById(issueId)).toMatchObject(phase === "new prerequisite"
        ? { status: "in_progress" } : { status: "blocked", unblockDescriptor });
      expect(runs[2]?.errorCode).not.toBe("native_checkpoint_resume_refused");
      // The conversation was open. The check of the task ended the start, not another fault.
      if (phase !== "duringSetup") expect(runs[2]?.error).toContain("The task changed before the saved turn could start.");
    } else expect(runs[2]?.status).toBe("succeeded");
    if (phase === "new prerequisite") {
      const id = runs[2]!.id;
      const coordinator = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id)))[0]!;
      expect(await coordinator()).toMatchObject({ phase: "retryable_failure", recoveryState: "resuming_session" });
      expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ evidence: { runId: id } }]);
      const initial = await coordinator();
      for (let i = 0; i < 2; i++) {
        const due = (await coordinator()).nextAttemptAt!;
        expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "check", runIds: [id], now: due })).toEqual([]);
        expect(await coordinator()).toMatchObject({ phase: "retryable_failure", attempt: initial.attempt, leaseOwner: null });
      }
      expect((await t.holds()).filter(h => h.status === "active")).toHaveLength(1);
      expect((await t.runs()).map(r => r.id)).toEqual(runs.map(r => r.id));
      expect(prerequisite).toBeDefined();
      await issueService(db).update(prerequisite!, { status: "done" });
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, id));
      t.heartbeat.scheduleNativeSessionResumeDispatch(id, new Date());
      await waitForCondition("same run resumes after its dependency", async () => (await coordinator()).phase === "committed");
      const after = await t.drain();
      expect(after.map(r => r.id)).toEqual(runs.map(r => r.id));
      expect(after[2]).toMatchObject({ status: "succeeded", resultJson: { firstTurnDispatchCommitted: true } });
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    }
    expect((await t.holds()).filter(h => h.status === "active")).toEqual([]);
  }, 120_000);
});
