import { Router } from "express";
import type { Db } from "@paperclipai/db";
import { HEARTBEAT_RUN_LIST_DEFAULT_LIMIT, HEARTBEAT_RUN_LIST_MAX_LIMIT, latestFailedRunsByAgent } from "@paperclipai/shared";
import { accessService } from "../services/access.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { getHeartbeatRunReadDecisions, redactHeartbeatRunListRow } from "../services/heartbeat-run-privacy.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { assertCompanyAccess, getActorInfo } from "./authz.js";

/** Durable run list only: no runtime-status decorator or execution host. */
export function heartbeatRunListRoutes(db: Db) {
  const router = Router();
  const access = accessService(db);
  const { listRuns } = createHeartbeatRunState(db);
  const runRedactions = createRunSecretRedactionRegistry(db);
  router.get("/companies/:companyId/heartbeat-runs", async (req, res) => {
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    const decision = await access.decide({
      actor: req.actor,
      action: "company_scope:read",
      resource: { type: "company", companyId },
    });
    if (!decision.allowed) {
      res.status(403).json({ error: "Run telemetry is outside this actor's authorization boundary" });
      return;
    }
    const agentId = req.query.agentId as string | undefined;
    const limitParam = req.query.limit as string | undefined;
    const limit = limitParam
      ? Math.max(1, Math.min(HEARTBEAT_RUN_LIST_MAX_LIMIT, parseInt(limitParam, 10) || HEARTBEAT_RUN_LIST_DEFAULT_LIMIT))
      : HEARTBEAT_RUN_LIST_DEFAULT_LIMIT;
    const summary = req.query.summary === "true" || req.query.summary === "1";
    const recentRuns = await listRuns(companyId, agentId, limit, { summary });
    const runs = req.query.latestFailuresOnly === "true" ? latestFailedRunsByAgent(recentRuns) : recentRuns;
    const readDecisions = await getHeartbeatRunReadDecisions(db, access, req.actor, runs);
    res.json(await runRedactions.redactForRuns(companyId, runs.map((run, index) =>
      readDecisions[index] ? run : redactHeartbeatRunListRow(run)),
      req.actor.type === "board" ? getActorInfo(req).actorId : null));
  });
  return router;
}
