import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { personStoppedTurn } from "../person-stop-result.js";

type Scope = { companyId: string; issueId: string; runId: string };

/**
 * Fork: somebody ended this run in the middle of its turn, for example by closing the task: the server gave the turn up, it has no
 * result, and nobody works on the run any more. This server then stopped its sandbox itself, and has the provider's receipt for that
 * very sandbox. Whether the turn is in a save is asked elsewhere (last-saved-turn.fork.ts, stopped-turn-end.fork.ts).
 */
export async function turnWasEndedAndItsSandboxStopped(db: Pick<Db, "select">, { companyId, issueId, runId, providerLeaseId }: Scope & { providerLeaseId: string | null }): Promise<boolean> {
  if (!providerLeaseId) return false;
  const [ended] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.phase, "terminal_failure"),
      sql`${nativeRunFinalizations.resultId} is null and ${nativeRunFinalizations.leaseOwner} is null`,
      // The second way is a server's that began after the one that ended the turn had stopped: it takes the files over and settles the run.
      sql`(${nativeRunFinalizations.failureCode}, coalesce(${nativeRunFinalizations.recoveryState}, '')) in (('native_retry_cancelled', ''), ('native_continuation_requires_reconciliation', 'blocked'))`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.status, "cancelled"))).limit(1);
  return ended !== undefined && await itsSandboxStopped(db, { companyId, runId, providerLeaseId });
}

/**
 * Fork: this run's turn failed, and it is in no save: the close of its session failed as well, or the server that held it is gone.
 * Nobody works on the run any more, and this server has the provider's receipt that the sandbox was stopped then.
 */
export async function turnFailedUnsavedAndItsSandboxStopped(db: Pick<Db, "select">, { companyId, issueId, runId, providerLeaseId }: Scope & { providerLeaseId: string | null }): Promise<boolean> {
  if (!providerLeaseId) return false;
  const [failed] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      sql`${nativeRunFinalizations.phase} in ('committed', 'terminal_failure') and ${nativeRunFinalizations.leaseOwner} is null
        and coalesce(${nativeRunFinalizations.recoveryState}, 'blocked') = 'blocked'`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.status, "failed"),
      sql`not exists (select 1 from ${nativeHarnessBackups} saved where saved.company_id = ${companyId} and saved.run_id = ${runId})`)).limit(1);
  return failed !== undefined && await itsSandboxStopped(db, { companyId, runId, providerLeaseId });
}

/** The receipt of the stop, for this very sandbox and every lease of the run. */
async function itsSandboxStopped(db: Pick<Db, "select">, { companyId, runId, providerLeaseId }: { companyId: string; runId: string; providerLeaseId: string }): Promise<boolean> {
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
  return leases.length > 0 && leases.every(lease => lease.providerLeaseId === providerLeaseId && hasRemoteTerminationReceipt(lease));
}

/** Whether a person's own Stop ended the turn of this run. A run that can't be read counts as not stopped. */
export async function personStoppedRun(db: Pick<Db, "select">, { companyId, runId }: Pick<Scope, "companyId" | "runId">): Promise<boolean> {
  try {
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
    return personStoppedTurn(run?.result);
  } catch { return false; }
}

/** Whether this run was cancelled because its turn never ended after a person's Stop (native-session-executor.ts, confirmedStop). The Runner still
 * has that turn open, and a copy of its state can't be opened again. */
export async function stoppedTurnNeverEnded(db: Pick<Db, "select">, { companyId, runId }: Pick<Scope, "companyId" | "runId">): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.status, "cancelled"), sql`${heartbeatRuns.resultJson}->>'turnStoppedAt' is not null`,
    sql`(select turn.event_type from heartbeat_run_events turn where turn.company_id = ${companyId} and turn.run_id = ${runId} and turn.event_type in
      ('turn.started', 'turn.accepted', 'turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled') order by turn.seq desc limit 1) in ('turn.started', 'turn.accepted')`)).limit(1);
  return run !== undefined;
}

/**
 * Whether nothing of a conversation's Runner lives in its sandbox: neither the Runner nor the agent nor a tool, each of which names the
 * conversation's folder in its command or its environment. A sandbox that was stopped can go on where it stood when it is woken, so the
 * receipt of the stop is not enough. Only a full look says yes: a process that can't be read, or no answer, is a no.
 */
export async function nothingLeftInSandbox(target: AdapterExecutionTarget | null | undefined, sessionId: string): Promise<boolean> {
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return false;
  const folder = createHash("sha256").update(sessionId).digest("hex");
  // A large sandbox that was just woken can read very slowly, and no answer costs the conversation. So this look has a whole minute.
  // The folder's name comes in two halves. So the command itself, and whatever the provider starts it with, doesn't name it.
  const looked = await target.runner.execute({ command: "sh", args: ["-c",
    'set -u; name=$1$2; me=$(id -u); test "$(stat -c %u /proc/self/)" = "$me" && test -r /proc/self/environ || exit 3; for process in /proc/[0-9]*; do for part in cmdline environ; do '
    + 'if text=$(tr "\\000" "\\n" 2>/dev/null < "$process/$part"); then case "$text" in *"$name"*) echo "alive"; exit 0 ;; esac; '
    // The Runner is started as this command is. What another user of the sandbox runs keeps its environment to itself, and isn't the Runner's.
    + 'elif test "$(stat -c %u "$process" 2>/dev/null)" = "$me"; then echo "unread"; exit 0; fi; done; done; echo "nothing"',
    "paperclip-runner-left-in-sandbox", folder.slice(0, 32), folder.slice(32)], bypassSession: true, timeoutMs: 60_000 }).catch(() => null);
  return looked?.exitCode === 0 && !looked.timedOut && looked.stdout.trim() === "nothing";
}

/** What the agent has to know of such a turn: whether a person ended it, and whether a tool had run to its end in it. */
export async function howTurnWasEnded(db: Pick<Db, "select">, companyId: string, runId: string): Promise<{ person: boolean; tools: boolean }> {
  const [run] = await db.select({ by: sql<string | null>`${heartbeatRuns.resultJson}->>'cancelledByActorType'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  const [tool] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, "tool.execution.completed"))).limit(1);
  return { person: run?.by === "user", tools: tool !== undefined };
}
