// Fork: run a real Runner against Pi's cancelled terminal frame; no controller requested a Stop.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agentTaskSessions, agentWakeupRequests, agents, issues, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { wakeWaitersOfStalledIssues } from "../recovery/blocker-stall-wakeups.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

describeEmbeddedPostgres("Pi cancelled the turn without a Stop", () => {
  const task = piCrashFixture();
  type Task = Awaited<ReturnType<typeof task>>;
  const pass = async (t: Task) => {
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
  };
  const board = async (t: Task) => (await t.holds()).filter(h => h.ownerType === "board").map(h => h.cause);
  const decision = async (t: Task) => {
    const [row] = await t.db.select({ phase: nativeRunFinalizations.phase, reason: statusDecisions.reasonCode,
      applied: statusDecisions.applicationState, result: nativeRunFinalizations.resultId }).from(nativeRunFinalizations).innerJoin(statusDecisions,
      and(eq(statusDecisions.companyId, t.companyId), eq(statusDecisions.issueId, t.issueId),
        eq(statusDecisions.runId, t.crashed.id), eq(statusDecisions.id, nativeRunFinalizations.decisionId)))
      .where(and(eq(nativeRunFinalizations.companyId, t.companyId), eq(nativeRunFinalizations.runId, t.crashed.id)));
    expect(row).toMatchObject({ phase: "committed", reason: "cancellation_run_only", applied: "applied", result: expect.any(String) });
    return row;
  };
  const exact = async (t: Task) => {
    t.edits.holdClaim = false;
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    await pass(t);
    expect(await t.runs()).toHaveLength(3);
  };
  realProcessIt("a committed run-only decision leaves the system one continuation on the same thread", async () => {
    const t = await task("cut");
    const committed = await decision(t);
    expect(t.crashed.resultJson?.cancellation).toMatchObject({ source: "unknown", expected: false, initiator: { type: "system" } });
    expect.soft((await t.holds()).map(h => h.ownerType)).toEqual(["system"]);
    expect.soft((await t.cards()).map(c => c.sourceKind)).not.toContain("recovery_action");
    t.edits.holdClaim = true;
    await pass(t);
    await pass(t);
    expect.soft((await t.runs()).map(r => r.status)).toEqual(["succeeded", "cancelled", "queued"]);
    await exact(t);
    expect(await decision(t)).toEqual(committed);
  }, 120_000);

  realProcessIt("keeps a pre-existing Block without giving the cancellation to the board", async () => {
    const t = await task("cut", undefined, async ({ db, issueId, owner }) => {
      await issueService(db).update(issueId, { actorUserId: owner, status: "blocked",
        unblockDescriptor: { owner: { userId: owner }, action: "Wait for April." } });
    });
    await decision(t);
    expect.soft(await board(t)).toEqual([]);
    await pass(t);
    expect(await t.status()).toBe("blocked");
    expect(await t.runs()).toHaveLength(2);
  }, 120_000);

  realProcessIt("a scheduled monitor supplies the next turn at its own deadline, not twice", async () => {
    const at = new Date(Date.now() + 600_000);
    const t = await task("cut", undefined, async ({ db, companyId, issueId, agentId, runId }) => {
      const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
      await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
        idempotencyKey: "check-april", monitor: { nextCheckAt: at.toISOString(), notes: "Check April." },
      } });
    });
    await decision(t);
    t.edits.holdClaim = true;
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    expect.soft(await board(t)).toEqual([]);
    expect.soft(await t.status()).toBe("in_progress");
    expect((await t.heartbeat.tickIssueMonitors(new Date(at.getTime() + 1))).triggered).toBe(1);
    expect((await t.runs())[2]).toMatchObject({ status: "queued", contextSnapshot: { wakeReason: "issue_monitor_due" } });
    await exact(t);
  }, 120_000);

  realProcessIt("the cut does not wake the parent as blocker stalled", async () => {
    const parent = randomUUID(), assignee = randomUUID();
    const t = await task("cut", undefined, async ({ db, companyId, issueId, owner }) => {
      await db.insert(agents).values({ companyId, id: assignee, name: "Parent worker", status: "active" });
      await db.insert(issues).values({ companyId, id: parent, title: "Wait for March", status: "blocked",
        assigneeAgentId: assignee, responsibleUserId: owner });
      await issueService(db).update(issueId, { actorUserId: owner, parentId: parent });
    });
    await decision(t);
    t.edits.holdClaim = true;
    await wakeWaitersOfStalledIssues(t.db, t.heartbeat.wakeup, { companyId: t.companyId, issueId: parent });
    const stalls = await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, assignee),
      eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
    expect(stalls).toEqual([]);
    await pass(t);
    expect((await t.runs())[2]?.status).toBe("queued");
  }, 120_000);

  realProcessIt.each(["blocked", "backlog", "reset"] as const)("a later %s wins before delivery", async change => {
    const t = await task("cut");
    t.edits.holdClaim = true;
    await settleUnrecoverableExecutions(t.db, new Date());
    if (change === "reset") expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    else await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: change,
      ...(change === "blocked" ? { unblockDescriptor: { owner: { userId: t.owner }, action: "Wait for April." } } : {}) });
    await pass(t);
    expect(await t.runs()).toHaveLength(2);
    if (change !== "reset") expect(await t.status()).toBe(change);
    else expect(await t.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)))).toEqual([]);
  }, 120_000);
});
