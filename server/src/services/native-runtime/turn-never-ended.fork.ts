// Fork: whether the newest real turn in a sandbox never ended, for example because the line to it broke: the turn's own program can still be at work there. A provider
// can hand out the same machine again for some minutes, with that program in it. Every start is refused then, and the conversation begins anew instead of going on from
// its last saved turn. The provider is told so at each waking (lastRun.turnNeverEnded), and can start the same sandbox on another machine.
import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { conversationsGoBack, heardNothing } from "./last-saved-turn-pin.fork.js";
import { lastTurnEvent } from "./last-saved-turn.fork.js";

/** Starts that fell before their turn, or that the history store refused, can stand between. */
export async function newestTurnNeverEnded(db: Db, { companyId, providerLeaseId }: { companyId: string; providerLeaseId: string | null }): Promise<boolean> {
  if (!conversationsGoBack() || !providerLeaseId) return false;
  const runs = await db.select({ status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind, heardNothing, turn: lastTurnEvent }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, db.select({ id: environmentLeases.heartbeatRunId }).from(environmentLeases)
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.providerLeaseId, providerLeaseId), isNotNull(environmentLeases.heartbeatRunId))))))
    // By when they ran, not by when they were made.
    .orderBy(desc(sql`coalesce(heartbeat_runs.started_at, heartbeat_runs.created_at)`), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const newest = runs.find(run => run.turn !== null && !run.heardNothing);
  return newest?.turn === "turn.started" && newest.runtimeMode === "native" && newest.driver === "pi_rpc" && ["failed", "interrupted", "timed_out"].includes(newest.status);
}
