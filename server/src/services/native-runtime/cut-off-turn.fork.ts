// Fork: the line to a sandbox broke in the middle of a turn. No command to it got a clear answer any more, so the server gave the turn up.
// That turn never ended and is in no save. The next start can get another sandbox, and used to begin a new conversation there, although the
// turn before was saved. It now goes back to that one (last-saved-turn.fork.ts), under the conditions that stand here.
//
// Mostly only the way INTO the sandbox was shut: the agent there can have worked on for half an hour. So the provider's receipt of a stop is
// not enough. A sandbox that sleeps with its memory goes on where it stood when somebody wakes it, and the receipt stays. The provider is
// asked again right before the conversation goes back. Even "stopped" is no proof that the old program has ended: it was seen at work on a machine
// left behind. What keeps it out of the conversation is the history store, which refuses it once the next turn has sealed its first part.
// Nothing here is asked while the operator's switch is off: both callers are behind it (conversationsGoBack).
import { setTimeout as delay } from "node:timers/promises";
import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, environments, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { PluginEnvironmentLeaseObservation } from "@paperclipai/plugin-sdk";
import { logger } from "../../middleware/logger.js";
import type { environmentRuntimeService } from "../environment-runtime.js";
import { hasBoundRemoteStopReceipt, hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { reusableSandboxKeptAfterReplacement } from "../reusable-sandbox-kept-marker.js";
import { readStopOnlyCleanup } from "../sandbox-stop-and-retain.js";

type Lease = typeof environmentLeases.$inferSelect;
type Inspect = ReturnType<typeof environmentRuntimeService>["inspectRunLeaseAllocation"];
export type CutOffTurn = { leases: Lease[]; /** The person the turn acted for. */ actedFor: string | null };

/**
 * The turn of this run, when the line to its sandbox cut it off and nobody can save it any more: the server gave it up for that reason, it has
 * no result and no save, nobody works on the run, and the provider's receipt says of every sandbox of the run that it was stopped after that.
 * `folder`: where the next start works. In another one no saved conversation opens (native-session-resume.ts), so nothing is gained by going back.
 * If one of the two isn't known, it counts as another one.
 */
export async function cutOffTurn(db: Pick<Db, "select">, { companyId, issueId, runId, folder }: { companyId: string; issueId: string; runId: string; folder: string | null }): Promise<CutOffTurn | null> {
  const [cut] = await db.select({ actedFor: heartbeatRuns.responsibleUserId, workedIn: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,workingDirectory}'` }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.phase, "terminal_failure"),
      sql`${nativeRunFinalizations.resultId} is null and ${nativeRunFinalizations.leaseOwner} is null and coalesce(${nativeRunFinalizations.recoveryState}, 'blocked') = 'blocked'
        and ${nativeRunFinalizations.failureDetail} @> '{"originalFailureCode":"notification_transport_failed","providerSessionEstablished":true}'::jsonb`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.status, "failed"),
      // Its last word about the turn is that it began. The "turn.failed" that this server writes for a broken line, in the Runner's name, is no end.
      sql`(select turn.event_type from heartbeat_run_events turn where turn.company_id = ${companyId} and turn.run_id = ${runId}
        and turn.event_type in ('turn.started', 'turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled')
        and coalesce(turn.payload#>>'{error,code}', turn.payload#>>'{prpEvent,payload,error,code}', '') <> 'notification_transport_failed' order by turn.seq desc limit 1) = 'turn.started'`,
      sql`not exists (select 1 from ${nativeHarnessBackups} saved where saved.company_id = ${companyId} and saved.run_id = ${runId} and saved.status in ('current', 'superseded'))`)).limit(1);
  if (!cut || !folder?.startsWith("/") || cut.workedIn !== folder) return null;
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
  // A start that didn't get this sandbox again has given it up for good: it is owed another stop then, and keeps the receipt of the one before.
  // Only when the server refuses to destroy it, because the cut turn is in no save, the order for that stop takes the receipt's place until it is
  // confirmed. A start in that moment would not see the cut turn any more. The provider is asked before the conversation goes back, so the order is enough here.
  const stopOwed = (lease: Lease) => (readStopOnlyCleanup(lease) as { warmSessionBackupOwed?: unknown } | null)?.warmSessionBackupOwed === true;
  const stopped = (lease: Lease) => hasRemoteTerminationReceipt(lease) || reusableSandboxKeptAfterReplacement(lease) && (hasBoundRemoteStopReceipt(lease) || stopOwed(lease));
  return leases.length > 0 && leases.every(stopped) ? { leases, actedFor: cut.actedFor } : null;
}

/** How long a start waits for the stop that a woken sandbox is owed, and how often it asks. */
const STILL_WAIT_MS = 60_000, STILL_LOOK_EVERY_MS = 5_000;

/**
 * What the provider says of the sandboxes of that turn right now: all "destroyed", or at least stopped ("unreachable"). One that is awake can have the old program at work in it:
 * its stop is ordered already, so the start waits a little for it. No answer is no proof. Then this says null, and the start does what it did before.
 * Who stops the start in that time ends the wait at once.
 */
export async function itsSandboxesStandStill(db: Pick<Db, "select">, { leases }: CutOffTurn, inspect: Inspect | undefined, runId: string, signal: AbortSignal | undefined): Promise<"destroyed" | "unreachable" | null> {
  const environmentIds = [...new Set(leases.map(lease => lease.environmentId))].filter((id): id is string => id !== null);
  const found = inspect && environmentIds.length ? await db.select().from(environments).where(inArray(environments.id, environmentIds)) : [];
  const look = async (lease: Lease): Promise<PluginEnvironmentLeaseObservation["state"] | "no answer"> => {
    const environment = found.find(({ id }) => id === lease.environmentId);
    if (!inspect || !environment || !lease.providerLeaseId) return "no answer";
    const seen = await Promise.resolve().then(() => inspect({ environment: environment as Parameters<Inspect>[0]["environment"], lease: lease as Parameters<Inspect>[0]["lease"] })).catch(() => undefined);
    return seen?.providerLeaseId === lease.providerLeaseId ? seen.state : "no answer";
  };
  for (const end = Date.now() + STILL_WAIT_MS; ;) {
    const seen = await Promise.all(leases.map(look));
    signal?.throwIfAborted();
    if (seen.every(state => state === "destroyed")) return "destroyed";
    if (seen.every(state => state === "stopped" || state === "destroyed")) return "unreachable";
    if (Date.now() + STILL_LOOK_EVERY_MS > end) {
      logger.warn({ runId, seen }, "a conversation can't go back behind a turn that was cut off: the sandbox of that turn is not seen stopped");
      return null;
    }
    await delay(STILL_LOOK_EVERY_MS, undefined, { signal }).catch(() => signal?.throwIfAborted());
  }
}
