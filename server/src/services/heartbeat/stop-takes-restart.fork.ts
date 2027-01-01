// Fork: a provider cut a turn off, and the server takes the work up again by itself. A person's Stop on the cut run is meant for that restart too.
import { agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import { conflict } from "../../errors.js";
import { beforeCapTurn } from "../native-runtime/cap-start.fork.js";
import { keepReceiptOfLateStop } from "../native-runtime/native-person-stop-delivery.js";
import { returnWakeComments, type PersonStop } from "../person-stop-before-turn.js";
import { createQueuedRunCancel, type StalledRunLifecycle } from "./stalled-queued-run.js";

type Run = typeof heartbeatRuns.$inferSelect;
/** Such a run was never an attempt at the task (task-retry-eligibility.ts): Retry goes on from the run that was cut off. */
const TAKEN_BACK_CODE = "recovery_no_longer_needed";
const TAKEN_BACK_MESSAGE = "A person pressed Stop before this restart began.";
const LOOKS = 5;

/**
 * The caller has kept the Stop's receipt. The server looks for that receipt and writes its restart under the task's lock. So once that lock was
 * free, either the server has found the Stop, or its restart is found here. One that still waits is taken back, as if the server had found the
 * Stop in time; it gets the receipt as it ends, so no other pass takes it up. One that a server has begun is returned: it is stopped as any other
 * run. A message written after the press that has joined the restart keeps it, waiting or begun: that turn is the message's own now.
 */
export function createStopTakesRestart(db: Db, lifecycle: StalledRunLifecycle) {
  const cancelQueuedRun = createQueuedRunCancel(lifecycle);
  return async function stopTakesRestart(stopped: Run, stop: PersonStop): Promise<Run | null> {
    const issueId = stopped.nativeIssueId ?? stopped.issueId ?? stopped.contextSnapshot?.issueId;
    if (typeof issueId !== "string") return null;
    const joinedLater = sql<boolean>`exists (select 1 from agent_wakeup_requests later where later.company_id = "heartbeat_runs".company_id
      and later.run_id = "heartbeat_runs".id and later.requested_by_actor_type = 'user' and later.requested_at > ${stop.pressedAt}::timestamptz)`;
    for (let look = 0; look < LOOKS; look++) {
      const found = await db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, stopped.companyId))).for("no key update");
        const [restart] = await tx.select({ run: heartbeatRuns, joinedLater }).from(heartbeatRuns).innerJoin(agentWakeupRequests, and(
          eq(agentWakeupRequests.companyId, heartbeatRuns.companyId), eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
          eq(agentWakeupRequests.requestedByActorType, "system"))).where(and(eq(heartbeatRuns.companyId, stopped.companyId), eq(heartbeatRuns.agentId, stopped.agentId),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, inArray(heartbeatRuns.status, ["queued", "running"]),
          or(eq(heartbeatRuns.retryOfRunId, stopped.id), sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${stopped.id}`)))
          .orderBy(desc(heartbeatRuns.createdAt)).limit(1).for("no key update", { of: heartbeatRuns });
        // The continuation of a turn that a limit ended has a Stop of its own.
        if (!restart || restart.joinedLater || beforeCapTurn(restart.run)) return null;
        const { run } = restart;
        if (run.status === "running") return { run };
        // What the person wrote before the press goes back to them, as at any Stop.
        await returnWakeComments(tx as unknown as Db, run, stop);
        const [{ version }] = await tx.select({ version: sql<string>`${heartbeatRuns}.xmin::text` }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
        return { run, version };
      });
      if (!found?.version) return found?.run ?? null;
      if (await cancelQueuedRun(found.run.id, TAKEN_BACK_CODE, TAKEN_BACK_MESSAGE, sql`"heartbeat_runs".xmin::text = ${found.version} and not ${joinedLater}`,
        async (tx, cancelled) => { await keepReceiptOfLateStop(tx, cancelled); })) return null;
      // It changed since: a server has begun it, or a message has joined it. Look again.
    }
    throw conflict("The task is busy, so Stop could not finish. Try Stop again.", { code: "run_stop_busy", runId: stopped.id });
  };
}
