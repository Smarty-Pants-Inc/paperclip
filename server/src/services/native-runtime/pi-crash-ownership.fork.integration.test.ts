import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { deliverReconciledExecutions, handOffAgedNativeTerminalHolds } from "../execution-recovery-resolution.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";
import { assignedWorkSweep } from "../recovery/assigned-work-sweep.js";
import { issueService } from "../issues.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const task = piCrashFixture();

  realProcessIt.each(["duringSetup", "afterResume"] as const)("a board block before the first turn wins: %s", async phase => {
    const t = await task();
    await t.settle();
    const unblockDescriptor = { owner: { userId: t.owner }, action: "Wait for the April report." };
    t.edits[phase] = async () => {
      delete t.edits[phase];
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ opened: await t.opens(), turns: await readFile(t.turns, "utf8"), reserved: runs[2]?.resultJson?.firstTurnDispatchCommitted,
      status: issue?.status, unblockDescriptor: issue?.unblockDescriptor }).toEqual({
      opened: ["thread/start:-", t.resume, ...(phase === "afterResume" ? [t.resume] : [])], turns: "turn\n", reserved: undefined,
      status: "blocked", unblockDescriptor });
    expect((await t.holds()).filter(h => h.status === "active")).toHaveLength(0);
    expect(await t.recover("ok")).toHaveLength(3);
  }, 120_000);

  realProcessIt("age handoff cannot block a newer task decision", async () => {
    const t = await task();
    const taskAfterReview = await issueService(t.db).update(t.issueId, { status: "in_review" });
    await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
    const [after] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(after).toMatchObject({ status: "in_review", statusVersion: taskAfterReview!.statusVersion });
    expect((await t.holds()).filter(h => h.status === "active")).toHaveLength(0);
  }, 120_000);

  realProcessIt("reassignment invalidates the former agent's pending crash decision before the new assignment", async () => {
    const t = await task();
    await t.settle();
    const nextAgent = randomUUID();
    await t.db.insert(agents).values({ id: nextAgent, companyId: t.companyId, name: "New worker", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" },
      runtimeConfig: {}, permissions: {} });
    await issueService(t.db).update(t.issueId, { assigneeAgentId: nextAgent });
    const pending = (await t.holds())[0]!.evidence.continuationDelivery;
    await t.heartbeat.wakeup(nextAgent, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: t.issueId, mutation: "update" }, requestedByActorType: "user", requestedByActorId: t.owner,
      contextSnapshot: { issueId: t.issueId, source: "issue.update" } });
    await t.drain();
    const [next] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, nextAgent));
    expect({ pending, status: next?.status, retryOf: next?.retryOfRunId, exact: next?.contextSnapshot?.requireSameSession,
      delivery: (await t.holds())[0]!.evidence.continuationDelivery }).toEqual({ pending: "invalidated", status: "succeeded",
      retryOf: null, exact: undefined, delivery: "invalidated" });
    expect(await t.recover("ok")).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
  }, 120_000);

  realProcessIt.each(["backlog", "blocked", "in_progress"] as const)("a board move to %s wins before crash admission", async status => {
    const t = await task();
    await t.settle();
    const unblockDescriptor = status === "blocked" ? { owner: { userId: t.owner }, action: "Wait for the April report." } : null;
    await deliverReconciledExecutions(t.db, async (agentId, wake) => {
      // The worker read the old status but has not acquired the admission lock. Returning
      // to in_progress after parking is a different decision even with the same assignee.
      if (status === "in_progress") await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "backlog" });
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status, unblockDescriptor });
      return t.heartbeat.wakeup(agentId, wake);
    });
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ status: issue!.status, unblockDescriptor: issue!.unblockDescriptor, attempts: runs.length,
      delivery: (await t.holds())[0]!.evidence.continuationDelivery, calls: await t.opens() }).toEqual({ status, unblockDescriptor,
      attempts: 2, delivery: "invalidated", calls: ["thread/start:-", t.resume] });
  }, 120_000);

  realProcessIt.each(["beforeCheckout", "beforeDispatch"] as const)("a board block after claim wins: %s", async phase => {
    const t = await task();
    await t.settle();
    const unblockDescriptor = { owner: { userId: t.owner }, action: "Wait for the April report." };
    t.edits[phase] = async () => {
      delete t.edits[phase];
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked", unblockDescriptor });
    };
    const runs = await t.recover("ok");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect({ status: issue!.status, unblockDescriptor: issue!.unblockDescriptor, run: runs[2]?.status, calls: await t.opens() })
      .toEqual({ status: "blocked", unblockDescriptor, run: "cancelled", calls: ["thread/start:-", t.resume] });
    expect(await t.recover("ok")).toHaveLength(3);
  }, 120_000);

  realProcessIt.each(["a direct adapter", "a different Runner provider"])("a switch to %s stops the Pi recovery at the board once", async provider => {
    const t = await task();
    await t.settle();
    await t.db.update(agents).set(provider === "a direct adapter" ? {
      adapterType: "process", adapterConfig: { command: process.execPath, cwd: t.root,
        args: ["-e", `require('node:fs').appendFileSync(${JSON.stringify(t.calls)}, 'direct\\n')`] },
    } : { adapterConfig: { provider: "codex", model: "example/model" } }).where(eq(agents.id, t.agentId));
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.status()).toBe("blocked");
    expect((await t.holds()).map(h => ({ ownerType: h.ownerType, status: h.status, cause: h.cause, note: h.resolutionNote })))
      .toEqual([{ ownerType: "board", status: "active", cause: "native_provider_process_crashed", note: null }]);
    expect((await t.cards()).filter(item => item.subject.kind === "recovery_action")).toHaveLength(1);
    expect(runs[2]).toMatchObject({ status: "cancelled", errorCode: "continuation_provider_changed",
      resultJson: { executionRecovery: { providerWorkStarted: false } } });
    const sweep = assignedWorkSweep(t.db, { enqueueWakeup: t.heartbeat.wakeup, now: () => new Date() });
    await sweep.checkIssue({ companyId: t.companyId, issueId: t.issueId });
    expect(await t.recover("ok")).toHaveLength(3);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
    if (provider === "a direct adapter") {
      // The configured process still runs when asked independently, outside this recovery.
      await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        requestedByActorType: "user", requestedByActorId: t.owner });
      await t.drain();
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, "direct"]);
    }
  }, 120_000);
});
