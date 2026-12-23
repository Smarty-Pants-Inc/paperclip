import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const task = piCrashFixture();

  realProcessIt("replaying an adopted run-detail Retry after release returns the same run", async () => {
    const t = await task();
    await t.settle();
    t.edits.holdClaim = true;
    t.edits.awaitReview = true;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const click = () => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const adopted = await click();
    expect((await click())?.id).toBe(adopted!.id);
    t.edits.holdClaim = false;
    const runs = await t.recover("ok");
    expect(runs[2], runs[2]?.error ?? "adopted").toMatchObject({ status: "succeeded", id: adopted!.id });
    expect(await t.status()).toBe("in_review");
    const replay = await click();
    const after = await t.drain();
    expect({ id: replay?.id, runs: after.length, calls: await t.opens() }).toEqual({ id: adopted!.id, runs: 3,
      calls: ["thread/start:-", t.resume, t.resume] });
    expect(await t.db.select({ status: agentWakeupRequests.status, actor: agentWakeupRequests.requestedByActorId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.runId, adopted!.id),
        eq(agentWakeupRequests.reason, "retry_failed_run")))).toEqual([{ status: "coalesced", actor: t.owner }]);
  }, 120_000);

  realProcessIt("a first Retry after automatic release is not a replay of a click that never happened", async () => {
    const t = await task();
    t.edits.awaitReview = true;
    const runs = await t.recover("ok");
    expect(runs[2]?.status).toBe("succeeded");
    expect(await t.status()).toBe("in_review");
    const retry = await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const after = await t.drain();
    expect(after[3]).toMatchObject({ id: retry!.id, retryOfRunId: t.crashed.id, contextSnapshot: { forceFreshSession: true } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, "thread/start:-"]);
  }, 120_000);

  realProcessIt("run-detail Retry adopts the queued automatic crash successor unchanged", async () => {
    const t = await task();
    await t.settle();
    t.edits.holdClaim = true;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const queued = (await t.runs())[2]!;
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: t.crashed.id,
      contextSnapshot: { requireSameSession: true, wakeReason: "issue_recovery_action_restored" } });
    const retry = await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: t.crashed.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const after = (await t.runs())[2]!;
    t.edits.holdClaim = false;
    const runs = await t.recover("ok");
    expect({ adopted: retry?.id, status: runs[2]?.status, reset: after.contextSnapshot?.forceFreshSession === true,
      calls: await t.opens(), attempts: runs.length }).toEqual({ adopted: queued.id, status: "succeeded", reset: false,
      calls: ["thread/start:-", t.resume, t.resume], attempts: 3 });
    expect(after.contextSnapshot).toEqual(queued.contextSnapshot);
  }, 120_000);

  realProcessIt.each(["pending", "queued", "promoted", "revoked"])("Retry of a different failed run does not change the %s keep", async timing => {
    const t = await task();
    const earlier = randomUUID();
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, id: earlier,
      status: "failed", createdAt: new Date(t.first.createdAt.getTime() - 1), finishedAt: t.first.createdAt,
      errorCode: "adapter_failed", contextSnapshot: { issueId: t.issueId },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    await t.settle();
    if (timing !== "pending") {
      t.edits.awaitReview = timing === "promoted" || timing === "revoked";
      t.edits.holdClaim = true;
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    }
    const queued = (await t.runs()).find(run => run.status === "queued");
    const click = () => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: earlier, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    const retry = await click();
    if (timing !== "pending") {
      expect(queued?.retryOfRunId).toBe(t.crashed.id);
      expect(retry?.id).not.toBe(queued!.id);
      expect((await t.runs()).find(run => run.id === queued!.id)?.contextSnapshot).toEqual(queued!.contextSnapshot);
      if (timing === "promoted") expect(await click()).toBeNull();
      const receipts = () => t.db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
        .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId),
          sql`${agentWakeupRequests.payload}->>'runDetailRetryOfRunId' = ${earlier}`));
      expect(await receipts()).toEqual([{ status: "deferred_issue_execution", runId: null }]);
      if (timing === "revoked") await t.db.update(heartbeatRuns).set({ errorCode: "native_session_cleanup_quarantined" })
        .where(eq(heartbeatRuns.id, earlier));
      t.edits.holdClaim = false;
      const runs = await t.recover("ok");
      expect(runs.find(run => run.id === queued!.id)).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
      if (timing === "promoted") {
        const promoted = runs.find(run => run.contextSnapshot?.previousRunId === earlier);
        expect(promoted, `status: ${await t.status()}, runs: ${runs.length}`).toMatchObject({ retryOfRunId: earlier,
          contextSnapshot: { wakeReason: "retry_failed_run", forceFreshSession: true } });
        expect((await click())?.id).toBe(promoted!.id);
        expect(await t.drain()).toHaveLength(5);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, "thread/start:-"]);
        return;
      }
      expect(await receipts()).toEqual([{ status: "cancelled", runId: null }]);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      return;
    }
    const runs = await t.recover("ok");
    expect(runs.find(run => run.id === retry?.id)).toMatchObject({ retryOfRunId: earlier, status: "succeeded",
      contextSnapshot: { forceFreshSession: true } });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
  }, 120_000);

  realProcessIt("disposition before session publication waits for completion and then resumes once", async () => {
    const t = await task("exit", "publication");
    expect(t.earlyPass).toEqual({ pointer: t.first.id, owner: "system" });
    const runs = await t.recover("ok");
    expect(runs).toHaveLength(3);
    expect(runs[2]).toMatchObject({ nativeSessionId: t.first.nativeSessionId, status: "succeeded" });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);
});
