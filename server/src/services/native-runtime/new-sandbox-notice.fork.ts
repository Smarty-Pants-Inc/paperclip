// Fork: a conversation that goes on in another sandbox than its last turn had. Only the work folder and the conversation come along.
// What the agent kept beside them stays behind, and it remembers that as there. So its first turn in the new sandbox is told.
import { and, desc, eq, isNotNull } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { lastTurnEvent } from "./ended-turn-unsaved.fork.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";

export const NEW_SANDBOX_NOTICE = "You are in a new sandbox since your last turn. Your work folder came along as it was last saved. "
  + "What you kept outside it, for example a clone in another folder, tools you installed or programs you left running, can be missing. Look before you rely on it.";

/** Asked for right before the first turn of a run, and only when its conversation goes on: a new one remembers nothing of the old sandbox. */
export async function newSandboxNotice(db: Pick<Db, "select">, { companyId, runId }: { companyId: string; runId: string }): Promise<string | null> {
  const held = { runId: heartbeatRuns.id, sessionId: heartbeatRuns.nativeSessionId, provider: environmentLeases.provider,
    sandbox: environmentLeases.providerLeaseId, policy: environmentLeases.leasePolicy };
  const ran = and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId));
  const [here] = await db.select(held).from(environmentLeases).innerJoin(heartbeatRuns, ran)
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId), isNotNull(environmentLeases.providerLeaseId)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id)).limit(1);
  if (!here?.sessionId) return null;
  // This run first: when its own turn goes on after a restart of the server, it was told already.
  const runs = await db.select(held).from(heartbeatRuns).innerJoin(environmentLeases, ran)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, here.sessionId), isNotNull(environmentLeases.providerLeaseId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id), desc(environmentLeases.acquiredAt), desc(environmentLeases.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  for (const run of runs) {
    // A start that fell before its turn told the agent nothing, whichever sandbox it was in.
    const [turn] = await db.select({ last: lastTurnEvent(companyId, run.runId) }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    if (!turn?.last) continue;
    // A sandbox that ends with each turn by design was never a place to leave anything in.
    return run.policy === "reuse_by_environment" && (run.provider !== here.provider || run.sandbox !== here.sandbox) ? NEW_SANDBOX_NOTICE : null;
  }
  return null;
}
