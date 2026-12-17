import type { RequestHandler } from "express";
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { RUNNER_API_CALL_HEADER } from "../services/native-runtime/runner-api-client.js";
import { persistActivity } from "../services/activity-log.js";
import { RUNNER_API_COMPLETED_ACTION, RUNNER_API_RECEIVED_ACTION } from "../services/recovery-effect-receipts.js";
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

export async function recordRunnerApiArrival(db: Db, input: {
  companyId: string; agentId: string; runId: string; callKey: string;
}) {
  await persistActivity(db, { companyId: input.companyId, actorType: "agent", actorId: input.agentId,
    agentId: input.agentId, runId: input.runId, action: RUNNER_API_RECEIVED_ACTION,
    entityType: "heartbeat_run", entityId: input.runId, details: { callKey: input.callKey } });
}

/**
 * A runner-keyed request reaches a route only after its arrival marker has
 * committed, and only while its run is unfinished.
 *
 * The marker is written first and the run's `finishedAt` is read after it. A
 * recovery check that sees a finished run and no marker for a call key can then
 * be sure the call never reached a route: a request that races with it commits
 * its marker, finds the run finished and is refused here.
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
      await recordRunnerApiArrival(db, { companyId, agentId, runId, callKey });
      const [run] = await db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).limit(1);
      finished = Boolean(run?.finishedAt);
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
