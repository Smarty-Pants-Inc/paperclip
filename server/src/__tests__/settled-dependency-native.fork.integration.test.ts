// test-budget:allow-standalone-db: Runner startup needs real timers and its own runtime, unlike the deferred receipt suite.
import { readFile } from "node:fs/promises";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, issueRecoveryActions, issueRelations, issues } from "@paperclipai/db";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { issueService } from "../services/issues.js";
import { describeEmbeddedPostgres, realProcessIt } from "./helpers/native-restart.js";
import { piCrashFixture } from "./helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("a settled dependency wake during native setup", () => {
  const task = piCrashFixture();
  realProcessIt.each(["duringSetup", "afterOpen", "unchanged"] as const)("checks ownership: %s", async phase => {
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
    if (phase !== "unchanged") t.edits[phase] = async () => {
      delete t.edits[phase];
      await issueService(db).update(issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id, onError: e => { throw e; } });
    const runs = await t.drain();
    expect(runs[2]).toMatchObject({ wakeupRequestId: wake.id, contextSnapshot: { settledDependencyDecision: { wakeId: wake.id } } });
    expect({ opened: await t.opens(), turns: await readFile(t.turns, "utf8"), reserved: runs[2]?.resultJson?.firstTurnDispatchCommitted })
      .toEqual({ opened: ["thread/start:-", t.resume, ...(phase === "duringSetup" ? [] : ["thread/start:-"])],
        turns: phase === "unchanged" ? "turn\nturn\n" : "turn\n", reserved: phase === "unchanged" ? true : undefined });
    if (phase !== "unchanged") {
      expect(await issueService(db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
      expect(runs[2]?.errorCode).not.toBe("native_checkpoint_resume_refused");
    } else expect(runs[2]?.status).toBe("succeeded");
    expect((await t.holds()).filter(h => h.status === "active")).toEqual([]);
  }, 120_000);
});
