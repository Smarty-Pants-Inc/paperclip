import type { RequestHandler } from "express";
import { and, eq, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, type Db } from "@paperclipai/db";
import { RUNNER_API_CALL_HEADER } from "../services/native-runtime/runner-api-client.js";
import { persistActivity } from "../services/activity-log.js";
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
 * A runner-keyed request reaches a route only after its arrival marker has committed, while its run is
 * unfinished and its call key is not released. The run's `finishedAt` and release are read after the marker,
 * so recovery that sees a finished run and no marker can be sure the call never reached a route.
 * The marker is its own commit: a crash after it and before the effect leaves the call fenced until a board
 * user comments on or changes the task. That is the conservative side; no timer lifts it.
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
    let finished = false;
    try {
      // The arrival marker and the finished/released decision commit together while the run row is
      // share-locked. A run that ends after this decision cannot make a committed marker belong to a
      // request the middleware then refused: once a marker is visible, the request was admitted to
      // its route (or was already refused at this same commit). Without the row lock a finish that
      // commits between the marker write and the read turns an in-flight call into a 409 refusal.
      await db.transaction(async (tx) => {
        const [run] = await tx.select({ finishedAt: heartbeatRuns.finishedAt, released: sql<boolean>`exists (select 1 from ${activityLog}
          where ${activityLog.companyId} = ${companyId} and ${activityLog.runId} = ${runId} and ${activityLog.action} = ${RUNNER_API_RELEASED_ACTION}
          and ${activityLog.details}->>'callKey' = ${callKey})` }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).for("share").limit(1);
        finished = Boolean(run?.finishedAt || run?.released);
        await persistActivity(tx as unknown as Db, { companyId, actorType: "agent", actorId: agentId, agentId, runId,
          action: RUNNER_API_RECEIVED_ACTION, entityType: "heartbeat_run", entityId: runId, details: { callKey } });
      });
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
