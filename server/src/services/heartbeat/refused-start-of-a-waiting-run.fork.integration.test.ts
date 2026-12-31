// Fork: a run waited, a later-made run worked, and then the waiting run's own start is refused before any turn. The next
// start goes on in the conversation of the run that worked. Real PostgreSQL, authenticated HTTP, heartbeat and Runner; only
// the refused run's creation time is written by hand: no route makes a later-made run go first on demand.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { issueService } from "../issues.js";

describeEmbeddedPostgres("the refused start of a run that waited", () => {
  const box = useRestartRecovery();
  const { drain, opens, runs, openBoard, occupySlot, lostUpload } = box;

  realProcessIt.each((["after", "before"] as const).flatMap(made =>
    (["server", "run Retry", "run Retry, no receipt"] as const).map(road => ({ made, road }))))(
    "keeps the conversation when the refused run was made $made the one that worked: $road", async ({ made, road }) => {
      const { db, companyId, agentId, owner, heartbeat } = box.current();
      const { issueId, runId, prior } = await lostUpload(owner, 1, road !== "server");
      const refused = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
      if (made === "before") await db.update(heartbeatRuns).set({ createdAt: new Date(prior.createdAt.getTime() - 3_000) }).where(refused);
      if (road === "run Retry, no receipt") {
        // As an older server left it: without the receipt that no turn began, Retry has to prove every start back to the writer.
        await db.update(heartbeatRuns).set({ error: "Boat signed download failed",
          runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'failedBeforeProviderTurn'` }).where(refused);
        await db.update(nativeRunFinalizations).set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} - 'beforeFirstTurn'` })
          .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      }
      const release = await occupySlot();
      if (road === "server") {
        // The server waits before it repeats a refused upload; the wait's end is passed as the time.
        const wait = await ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused" });
        expect(wait).toMatchObject({ kind: "backoff" });
        if (wait.kind !== "backoff") return;
        expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused", now: wait.retryAt })).toMatchObject({ kind: "continued" });
        await deliverReconciledExecutions(db, heartbeat.wakeup);
      } else {
        const browser = await openBoard(owner, true);
        await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
          reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
      }
      await release();
      await drain();
      const next = (await runs(issueId)).filter(run => run.id !== runId && run.id !== prior.id);
      expect(next.map(run => ({ status: run.status, errorCode: run.errorCode, session: run.nativeSessionId })))
        .toEqual([{ status: "succeeded", errorCode: null, session: prior.nativeSessionId }]);
      expect(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`, `thread/resume:thread-${prior.nativeSessionId}`]);
    }, 90_000);

  realProcessIt.each(["after", "before"] as const)("starts no second run when one made %s the refused run has worked since", async made => {
    const { db, companyId, owner } = box.current();
    const { issueId, runId, prior, open } = await lostUpload(owner, 1);
    await open();
    // The turn finished the task; the person opens it again.
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    const since = (await runs(issueId)).find(run => run.id !== runId && run.id !== prior.id)!;
    expect(since).toMatchObject({ status: "succeeded", nativeSessionId: prior.nativeSessionId });
    const lost = (await runs(issueId)).find(run => run.id === runId)!;
    if (made === "before") await db.update(heartbeatRuns).set({ createdAt: new Date(prior.createdAt.getTime() + 1) })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, since.id)));
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused", now: new Date(lost.finishedAt!.getTime() + 60_000) }))
      .toEqual({ kind: "successor_exists" });
  }, 90_000);
});
