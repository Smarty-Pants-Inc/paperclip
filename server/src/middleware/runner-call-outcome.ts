import type { RequestHandler } from "express";
import { and, eq, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, type Db } from "@paperclipai/db";
import { RUNNER_API_CALL_HEADER } from "../services/native-runtime/runner-api-client.js";
import { persistActivity } from "../services/activity-log.js";
import { retryTransientLockContention } from "../services/transient-lock-contention.js";
import { RUNNER_API_COMPLETED_ACTION, RUNNER_API_RECEIVED_ACTION, RUNNER_API_RELEASED_ACTION } from "../services/recovery-effect-receipts.js";
import { logger } from "./logger.js";

const CALL_KEY = /^[0-9a-f]{64}$/;
const RUN_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const READ_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

export async function recordRunnerApiOutcome(db: Db, input: {
  companyId: string; agentId: string; runId: string; callKey: string; status: number;
}) {
  await persistActivity(db, { companyId: input.companyId, actorType: "agent", actorId: input.agentId,
    agentId: input.agentId, runId: input.runId, action: RUNNER_API_COMPLETED_ACTION,
    entityType: "heartbeat_run", entityId: input.runId, details: { callKey: input.callKey, status: input.status } });
}

/**
 * Check for a finished run or a released call key, then record arrival only for an admitted call.
 * The run's share lock keeps a concurrent finish from committing between that check and the
 * marker commit. The route runs only after commit, outside the lock and the retry. A crash
 * before the effect leaves the call fenced; no timer lifts it.
 */
export function runnerCallOutcomeMiddleware(db: Db): RequestHandler {
  return async (req, res, next) => {
    const callKey = req.header(RUNNER_API_CALL_HEADER);
    const { type, source, agentId, companyId, runId } = req.actor ?? {};
    if (!callKey || !CALL_KEY.test(callKey) || READ_METHODS.has(req.method) || type !== "agent"
      || source !== "agent_jwt" || !agentId || !companyId || !runId || !RUN_ID.test(runId)) {
      next();
      return;
    }
    let finished: boolean;
    try {
      // persistActivity leaves contention handling to the transaction owner. Recheck admission on each attempt.
      finished = await retryTransientLockContention(() => db.transaction(async (tx) => {
        const [run] = await tx.select({ finishedAt: heartbeatRuns.finishedAt, released: sql<boolean>`exists (select 1 from ${activityLog}
          where ${activityLog.companyId} = ${companyId} and ${activityLog.runId} = ${runId} and ${activityLog.action} = ${RUNNER_API_RELEASED_ACTION}
          and ${activityLog.details}->>'callKey' = ${callKey})` }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).for("share").limit(1);
        if (!run?.finishedAt && !run?.released) await persistActivity(tx as unknown as Db, { companyId, actorType: "agent", actorId: agentId, agentId, runId,
          action: RUNNER_API_RECEIVED_ACTION, entityType: "heartbeat_run", entityId: runId, details: { callKey } });
        return Boolean(run?.finishedAt || run?.released);
      }));
    } catch (err) {
      next(err);
      return;
    }
    const end = res.end;
    let recorded = false;
    res.end = function (this: typeof res, ...args: unknown[]) {
      if (!recorded) {
        recorded = true;
        recordRunnerApiOutcome(db, { companyId, agentId, runId, callKey, status: res.statusCode })
          .catch((err) => logger.warn({ err, runId }, "Failed to record a runner API call outcome"));
      }
      return (end as (...endArgs: unknown[]) => typeof res).apply(this, args);
    } as typeof res.end;
    if (finished) {
      res.status(409).json({ error: "This run has finished, so the call was not run.", code: "runner_call_run_finished" });
      return;
    }
    next();
  };
}
