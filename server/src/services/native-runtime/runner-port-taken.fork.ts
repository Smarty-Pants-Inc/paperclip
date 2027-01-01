// Fork: a Runner that finds its port taken ends at once, and each further start in that sandbox meets the same port. So such a start
// counts as a try (native-restart-recovery.ts), and after the second fall the task leaves the sandbox: its hold is not lifted when the
// files are saved (workspace-restore-hold-settlement.ts), as for one whose Runner was silent twice. A new conversation makes both falls
// in one run. A saved one gets the same sandbox for one more run first.
import { and, countDistinct, eq, inArray, isNotNull, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { homeLeftOutHeld } from "../home-left-out.fork.js";
import { abandonedWorkspaceFilesHeldOnLease } from "../remote-workspace-abandoned-files-hold.js";
import { earlierConversationUnsaved, turnsInSandbox } from "../replaced-sandbox-cleanup.js";
import { lastTurnsOpen } from "../reusable-sandbox-resume-replacement.js";
import { LEFT_FOR_TAKEN_PORT_KEY } from "../workspace-restore-recovery-state.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./failed-before-provider-turn.js";
import { nativeWorkspaceExportPendingForResource } from "./native-workspace-finalization-state.js";
import { portTakenBefore, portTakenIn } from "./pre-turn-session.js";

type Lease = typeof environmentLeases.$inferSelect;

/** A sandbox that a task leaves keeps its disk, and nothing takes it down by itself. So a task leaves only so many. */
const MOST_LEFT = 2;

/**
 * Called once the files of this ended run are saved, before its sandbox is stopped and before anything is locked: a save is read here.
 * Without the whole proof nothing is written, and the hold is lifted as before.
 */
export async function leaveSandboxWithTakenPort(db: Db, input: { companyId: string; issueId: string; runId: string }, lease: Lease): Promise<void> {
  try {
    if (!lease.providerLeaseId || lease.companyId !== input.companyId || lease.heartbeatRunId !== input.runId
      || !await fellTwice(db, input, lease.providerLeaseId) || await leftEnough(db, input, lease.providerLeaseId) || !await nothingOnlyHere(db, input.runId, lease)) return;
    await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({
      [LEFT_FOR_TAKEN_PORT_KEY]: { runId: input.runId, recordedAt: new Date().toISOString() } })}::jsonb` }).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.id, lease.id), eq(environmentLeases.heartbeatRunId, input.runId), eq(environmentLeases.leasePolicy, "retain_on_failure")));
  } catch (error) {
    logger.warn({ ...boundedErrorFields(error), runId: input.runId }, "whether a sandbox with a taken port holds the only copy of something could not be read; the task keeps it");
  }
}

async function fellTwice(db: Db, input: { companyId: string; issueId: string; runId: string }, box: string): Promise<boolean> {
  const [run] = await db.select({ agentId: heartbeatRuns.agentId, driver: heartbeatRuns.driverKind, history: nativeRunFinalizations.recoveryHistory,
    detail: nativeRunFinalizations.failureDetail }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(nativeRunFinalizations.phase, "terminal_failure")));
  // The run has to end on it: after a start that got further, something else is wrong.
  if (run?.driver !== "pi_rpc" || portTakenIn(run.history.at(-1)) !== box) return false;
  if (run.detail?.recoveryMode === "bootstrap_retry" && run.detail.checkpointExists === false) {
    return run.history.filter(entry => portTakenIn(entry) === box).length > 1;
  }
  return portTakenBefore(db, { ...input, agentId: run.agentId }, box);
}

/** Whether the task already has as many other sandboxes that it left for a taken port. Then it stays, as it did before there was this way out. */
async function leftEnough(db: Db, input: { companyId: string; issueId: string }, box: string): Promise<boolean> {
  const [left] = await db.select({ count: countDistinct(environmentLeases.providerLeaseId) }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.issueId, input.issueId), eq(environmentLeases.leasePolicy, "retain_on_failure"),
    inArray(environmentLeases.status, ["released", "retained", "failed", "pending_cleanup"]), ne(environmentLeases.providerLeaseId, box),
    sql`${environmentLeases.metadata} ? ${LEFT_FOR_TAKEN_PORT_KEY}`));
  return Number(left?.count ?? 0) >= MOST_LEFT;
}

/** Every last turn that was made in this sandbox is in a save, also that of a conversation which another one replaced there, and the
 * newest of each session opens from it. No turn can be missing from the record. And the sandbox has no files that were given up, still
 * wait for a save, or were left out of one. */
async function nothingOnlyHere(db: Db, runId: string, lease: Lease): Promise<boolean> {
  if (await abandonedWorkspaceFilesHeldOnLease(db, lease) || await nativeWorkspaceExportPendingForResource(db, lease, runId, lease.companyId)
    || await homeLeftOutHeld(db, lease) || await turnCanBeUnrecorded(db, lease) || await earlierConversationUnsaved(db, lease)) return false;
  const turns = await turnsInSandbox(db, lease);
  return turns === "none" || turns !== "only here" && await lastTurnsOpen(db, lease, turns);
}

/** A run that takes over a living Runner writes nothing down of the model before its first turn. When the server dies as it sends that
 * turn, turnsInSandbox takes the run for one without a turn. But such a run says that its conversation was open, and it says so before
 * it sends anything. A later save proves nothing about it: that can be the save of another conversation. */
async function turnCanBeUnrecorded(db: Db, lease: Lease): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(environmentLeases).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, environmentLeases.companyId), eq(heartbeatRuns.id, environmentLeases.heartbeatRunId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider!),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!), isNotNull(heartbeatRuns.sessionIdAfter),
      sql`not exists (select 1 from ${heartbeatRunEvents} turn where turn.company_id = ${heartbeatRuns.companyId} and turn.run_id = ${heartbeatRuns.id}
        and (turn.event_type like 'turn.%' or turn.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[])))`)).limit(1);
  return run !== undefined;
}
