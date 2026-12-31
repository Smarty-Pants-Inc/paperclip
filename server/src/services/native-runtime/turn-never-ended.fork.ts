// Fork: whether the newest real turn in a sandbox never ended, for example because the line to it broke: the turn's own program can still be at work there. A provider
// can hand out the same machine again for some minutes, with that program in it. Every start is refused then, and the conversation begins anew instead of going on from
// its last saved turn. The provider is told so at each waking (lastRun.turnNeverEnded), and can start the same sandbox on another machine.
import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { conversationsGoBack, heardNothing } from "./last-saved-turn-pin.fork.js";
import { lastTurnEvent } from "./last-saved-turn.fork.js";

/** So many runs are read at once. The first ones nearly always answer; their events are read only then. */
const AT_ONCE = 32;

/** A sandbox is its provider and the provider's own number: two providers can give the same one. Any number of starts that fell before their turn, or that the history
 * store refused, can stand between the broken turn and this waking. */
export async function newestTurnNeverEnded(db: Db, { companyId, provider, providerLeaseId }: { companyId: string; provider: string | null; providerLeaseId: string | null }): Promise<boolean> {
  if (!conversationsGoBack() || !provider || !providerLeaseId) return false;
  const here = db.select({ id: environmentLeases.heartbeatRunId }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.provider, provider), eq(environmentLeases.providerLeaseId, providerLeaseId), isNotNull(environmentLeases.heartbeatRunId)));
  for (let from = 0; ; from += AT_ONCE) {
    const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, here)))
      // By when they ran, not by when they were made.
      .orderBy(desc(sql`coalesce(heartbeat_runs.started_at, heartbeat_runs.created_at)`), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(AT_ONCE).offset(from);
    if (!runs.length) return false;
    const turns = await db.select({ id: heartbeatRuns.id, heardNothing, turn: lastTurnEvent }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, runs.map(run => run.id))));
    const real = new Map(turns.filter(run => run.turn !== null && !run.heardNothing).map(run => [run.id, run.turn]));
    const newest = runs.find(run => real.has(run.id));
    if (newest) return real.get(newest.id) === "turn.started" && newest.runtimeMode === "native" && newest.driver === "pi_rpc" && ["failed", "interrupted", "timed_out"].includes(newest.status);
    if (runs.length < AT_ONCE) return false;
  }
}
