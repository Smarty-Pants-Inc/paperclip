import { Router } from "express";
import { and, desc, eq } from "drizzle-orm";
import { z } from "zod";
import { companies, environmentLeases, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";
import { logActivity } from "../services/activity-log.js";
import { closeWarmNativeSessionsForEnvironment, type WarmNativeSessionCloseResult } from "../services/native-runtime/native-session-executor.js";
import { hasConfirmedSandboxStopAndRetain } from "../services/sandbox-stop-and-retain.js";
import { assertInstanceAdmin, getActorInfo } from "./authz.js";

const closeSchema = z.object({ environmentId: z.string().uuid(), providerLeaseId: z.string().trim().min(1).max(512) }).strict();

/** Operator-only checkpoint door; it does not acquire, replace or destroy a box. */
export function instanceWarmSessionRoutes(db: Db) {
  const router = Router();
  router.post("/instance/warm-sessions/close", async (req, res) => {
    const actor = getActorInfo(req);
    const { environmentId, providerLeaseId } = closeSchema.parse(req.body);
    const readLease = async () => (await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.environmentId, environmentId), eq(environmentLeases.providerLeaseId, providerLeaseId),
    )).orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt), desc(environmentLeases.id)).limit(1))[0];
    const before = await readLease();
    // Activity is company-scoped. Unknown instance targets use one deterministic
    // company, not a broadcast; an empty instance cannot record an activity row.
    const companyId = before?.companyId ?? (await db.select({ id: companies.id }).from(companies).orderBy(companies.id).limit(1))[0]?.id;
    let result: WarmNativeSessionCloseResult | undefined;
    let outcome = "forbidden";
    let lease: { id: string; status: string; hasStopAndRetainReceipt: boolean } | null = null;
    try {
      assertInstanceAdmin(req);
      if (!companyId) throw conflict("A company is required to audit an operator put-away");
      outcome = "failed";
      result = await closeWarmNativeSessionsForEnvironment({ environmentId, providerLeaseId,
        forceStopUnsettled: false, reason: "operator put-away before restart", db });
      outcome = result.failed ? "failed" : result.busy ? "busy" : result.closed ? "closed" : "not_warm_here";
      const after = await readLease();
      lease = after ? { id: after.id, status: after.status, hasStopAndRetainReceipt: hasConfirmedSandboxStopAndRetain(after) } : null;
    } finally {
      if (companyId) await logActivity(db, { companyId, actorType: actor.actorType, actorId: actor.actorId,
        action: "instance.warm_session.close", entityType: "environment_lease", entityId: providerLeaseId,
        details: { environmentId, providerLeaseId, outcome,
          ...(result ? { closed: result.closed, busy: result.busy, failed: result.failed } : {}) } });
    }
    res.json({ ...result, outcome, lease });
  });
  return router;
}
