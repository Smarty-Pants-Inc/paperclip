// Fork: a run waited, a later-made run worked, and the waiting run's own start was refused. The task's page and its Retry
// ask for the same latest attempt: the one claimed last. Real PostgreSQL, signed-in HTTP, heartbeat and Runner; only the
// refused run's creation time is written by hand.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";

describeEmbeddedPostgres("the latest attempt of a task, on its page and for its Retry", () => {
  const box = useRestartRecovery();
  const { drain, opens, runs, openBoard, occupySlot, lostUpload } = box;

  realProcessIt.each(["after", "before"] as const)("shows the refused start and retries it when that run was made %s the one that worked", async made => {
    const { db, companyId, owner } = box.current();
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    if (made === "before") await db.update(heartbeatRuns).set({ createdAt: new Date(prior.createdAt.getTime() - 3_000) })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const browser = await openBoard(owner, true);
    const shown = async () => (await browser.get(`/api/issues/${issueId}`).expect(200)).body.interruption;
    expect(await shown()).toMatchObject({ state: "failed", observedRunId: runId, canRetry: true, failure: { detail: expect.stringContaining("saved") } });
    const release = await occupySlot();
    const answer = await browser.post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    expect(answer.body).toMatchObject({ accepted: true, stale: false, observedRunId: runId });
    await release();
    await drain();
    const next = (await runs(issueId)).filter(run => run.id !== runId && run.id !== prior.id);
    // One turn, and it answered. Which conversation it goes on in is the refused start's own test.
    expect(next.map(run => run.status)).toEqual(["succeeded"]);
    expect(await opens()).toHaveLength(2);
    // The retry's own turn is the latest attempt now, and it answered: nothing is left to press.
    expect(await shown()).toMatchObject({ canRetry: false, observedRunId: next[0]!.id, observedRunStatus: "succeeded" });
  }, 90_000);

  realProcessIt.each(["after", "before"] as const)("says that a waiting run goes on by itself when it was made %s the last one that ended", async made => {
    const { db, companyId, agentId, owner, heartbeat } = box.current();
    const { issueId, runId } = await lostUpload(owner, 1, true);
    const release = await occupySlot();
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, taskId: issueId } });
    const waiting = (await runs(issueId)).at(-1)!;
    expect(waiting.status).toBe("queued");
    const lost = (await runs(issueId)).find(run => run.id === runId)!;
    if (made === "before") await db.update(heartbeatRuns).set({ createdAt: new Date(lost.createdAt.getTime() - 1) })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, waiting.id)));
    const browser = await openBoard(owner, true);
    const shown = (await browser.get(`/api/issues/${issueId}`).expect(200)).body.interruption;
    expect(shown).toMatchObject({ observedRunId: waiting.id, observedRunStatus: "queued", canRetry: false });
    await release();
    await drain();
  }, 90_000);

  realProcessIt("shows a message that was stopped while it waited, although another run started after it was made", async () => {
    const { db, companyId, agentId, owner, heartbeat } = box.current();
    const { issueId, runId } = await lostUpload(owner, 1, true);
    const release = await occupySlot();
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, taskId: issueId } });
    const waiting = (await runs(issueId)).at(-1)!, lost = (await runs(issueId)).find(run => run.id === runId)!;
    // Made after the other run, but before that one started.
    await db.update(heartbeatRuns).set({ createdAt: new Date(lost.createdAt.getTime() + 1) })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, waiting.id)));
    expect(lost.startedAt!.getTime()).toBeGreaterThan(lost.createdAt.getTime() + 1);
    const browser = await openBoard(owner, true);
    await browser.post(`/api/heartbeat-runs/${waiting.id}/cancel`).send({}).expect(200);
    expect((await browser.get(`/api/issues/${issueId}`).expect(200)).body.interruption).toMatchObject({ observedRunId: waiting.id, observedRunStatus: "cancelled" });
    await release();
    await drain();
  }, 90_000);
});
