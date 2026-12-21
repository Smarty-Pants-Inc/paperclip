import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { countOwnedRunningRuns, maxOwnedRunningRuns } from "../heartbeat/owned-run-capacity.js";

/** A warm resume may take its owner one over the owned-run cap only below this process RSS. */
export const WARM_RESUME_OWNER_RSS_LIMIT_BYTES = 8 * 1024 * 1024 * 1024;

const defaultOwnerProcessRss = () => process.memoryUsage().rss;
let ownerProcessRssReader = defaultOwnerProcessRss;

/** Small exported helper for the owner process RSS used by the warm-resume cap exception. */
export function readOwnerProcessRssBytes(): number {
  return ownerProcessRssReader();
}

/** Test seam: inject the owner process RSS reading (null restores the real process.memoryUsage().rss). */
export function setOwnerProcessRssReaderForTests(reader: (() => number) | null): void {
  ownerProcessRssReader = reader ?? defaultOwnerProcessRss;
}

/**
 * True when the run resumes a conversation that is already on this controller
 * boot: a native warm run with the same normalized session id was, or is,
 * owned by this boot (its finalization controller or fallback run controller).
 */
export async function conversationHeldWarmByOwner(
  db: Pick<Db, "select">,
  input: { companyId: string; agentId: string; normalizedSessionId: string; ownerBootId: string },
): Promise<boolean> {
  const [row] = await db.select({ runId: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(
      eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
    ))
    .where(and(
      eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
      eq(heartbeatRuns.runtimeMode, "native"),
      sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}' = 'warm'`,
      sql`coalesce(${nativeRunFinalizations.controllerBootId}, ${heartbeatRuns.controllerProcess}->>'bootId') = ${input.ownerBootId}`,
    )).limit(1);
  return Boolean(row);
}

/**
 * Decide inside the claim transaction whether this controller boot may claim a
 * native run under its owned-run cap.
 *
 * Under the cap: allowed. At the cap: one more run is allowed only for a warm
 * resume of a conversation already on this boot while its RSS is under the
 * limit. Past cap+1 (or at cap without both conditions): refused, so the run
 * stays for another controller to resume cold from the saved session.
 *
 * The advisory transaction lock serializes concurrent claims on the same boot
 * so the count and the claim cannot race past cap+1.
 */
export async function resumeClaimAllowedUnderOwnerCap(
  tx: Pick<Db, "select" | "execute">,
  input: {
    companyId: string;
    agentId: string;
    runId: string;
    normalizedSessionId: string | null | undefined;
    warmLifecycle: boolean;
    ownerBootId: string;
  },
): Promise<boolean> {
  const cap = maxOwnedRunningRuns();
  if (cap === null) return true;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:native-resume-owner-cap:${input.ownerBootId}`}, 0))`);
  const otherOwned = await countOwnedRunningRuns(tx as unknown as Pick<Db, "select">, input.ownerBootId, input.runId);
  const projectedOwned = otherOwned + 1;
  if (projectedOwned <= cap) return true;
  if (projectedOwned !== cap + 1) return false;
  if (!input.warmLifecycle || !input.normalizedSessionId) return false;
  if (readOwnerProcessRssBytes() >= WARM_RESUME_OWNER_RSS_LIMIT_BYTES) return false;
  return conversationHeldWarmByOwner(tx as unknown as Pick<Db, "select">, {
    companyId: input.companyId,
    agentId: input.agentId,
    normalizedSessionId: input.normalizedSessionId,
    ownerBootId: input.ownerBootId,
  });
}
