import { createHash } from "node:crypto";
import { posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, desc, eq, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { logger } from "../../middleware/logger.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { personStoppedTurn } from "../person-stop-result.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";

/** Never a whole second in between: the server that still holds the conversation asks its sandbox once a second, and looks in step with that would meet its command each time. */
const LOOK_AGAIN_MS = [300, 700, 1_100, 1_700, 2_300, 4_100, 5_300, 7_700];

/**
 * A run's last event about its turn. When only the connection to its Runner broke, a server writes a "turn.failed" itself: that one isn't
 * counted. Read from the end of the run by its own index: asked as an "exists" in a list of runs, the database reads every event there is.
 */
export const lastTurnEvent = (companyId: string, runId: string | SQL) => sql<string | null>`(select turn.event_type from heartbeat_run_events turn
  where turn.company_id = ${companyId} and turn.run_id = ${runId} and turn.event_type in ('turn.started', 'turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled')
  and coalesce(turn.payload#>>'{error,code}', turn.payload#>>'{prpEvent,payload,error,code}', '') <> 'notification_transport_failed' order by turn.seq desc limit 1)`;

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

/** The same, and this server has the provider's receipt that the sandbox was stopped then. */
export async function turnFailedUnsavedAndItsSandboxStopped(db: Pick<Db, "select">, { companyId, issueId, runId, providerLeaseId }: Scope & { providerLeaseId: string | null }): Promise<boolean> {
  return providerLeaseId !== null && await turnFailedUnsaved(db, { companyId, issueId, runId }) && await itsSandboxStopped(db, { companyId, runId, providerLeaseId });
}

/** Fork: nothing is gained by keeping the sandbox of this run awake for the close of its session: its turn failed, and no close can save it. */
export async function failedTurnStaysUnsaved(db: Pick<Db, "select">, lease: { companyId: string; issueId: string | null; heartbeatRunId: string | null }): Promise<boolean> {
  const { companyId, issueId, heartbeatRunId: runId } = lease;
  return issueId !== null && runId !== null && await closeFoundNoRunner(db, { companyId, runId }) && await turnFailedUnsaved(db, { companyId, issueId, runId });
}

/** Whether a close of this run's session failed because its Runner didn't answer. That failure stays: no later close saves the turn. One that says
 * that the next close still may isn't counted. */
export async function closeFoundNoRunner(db: Pick<Db, "select">, { companyId, runId }: Pick<Scope, "companyId" | "runId">): Promise<boolean> {
  const [closed] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed"), sql`${heartbeatRunEvents.payload}->>'failureKind' = 'runner_did_not_stop'`, sql`not ${heartbeatRunEvents.payload} ? 'laterCloseMaySave'`)).limit(1);
  return closed !== undefined;
}

/** That turn, and this start has another sandbox than the one where it is. */
export async function turnFailedInOtherSandbox(db: Pick<Db, "select">, { companyId, issueId, runId, providerLeaseId }: Scope & { providerLeaseId: string | null }): Promise<boolean> {
  if (!providerLeaseId || !await turnFailedUnsaved(db, { companyId, issueId, runId })) return false;
  const leases = await db.select({ status: environmentLeases.status, box: environmentLeases.providerLeaseId }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
  return leases.length > 0 && leases.every(lease => lease.box !== providerLeaseId && ["pending_cleanup", "released", "expired"].includes(lease.status));
}

/**
 * Fork: this run's turn failed, and it is in no save: the close of its session failed as well, or the server that held it is gone.
 * Nobody works on the run any more.
 */
export async function turnFailedUnsaved(db: Pick<Db, "select">, { companyId, issueId, runId }: Scope): Promise<boolean> {
  const [failed] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      sql`${nativeRunFinalizations.phase} in ('committed', 'terminal_failure') and ${nativeRunFinalizations.leaseOwner} is null
        and coalesce(${nativeRunFinalizations.recoveryState}, 'blocked') = 'blocked'`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.status, "failed"),
      // The turn itself failed. A start that fell before it had one is something else.
      sql`${lastTurnEvent(companyId, runId)} = 'turn.failed'`,
      sql`not exists (select 1 from ${nativeHarnessBackups} saved where saved.company_id = ${companyId} and saved.run_id = ${runId})`)).limit(1);
  return failed !== undefined;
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
 * receipt of the stop is not enough. Only a full look says yes: a process that can't be read, or no answer, is a no. Another server can be
 * asking the same sandbox about that conversation just then, and its command names the folder as well. It is gone a moment later, a Runner isn't.
 *
 * A sandbox is a whole system, and some of its own services run as the Runner's user and hide their environment. The conversation's last Runner
 * wrote down in which boot of the sandbox it started (runner-process.identity). In another boot than that no process is that Runner's or a tool's,
 * so one that can't be read is the sandbox's own. Without that proof it stays a no: a tool can hide its environment too, and outlive its Runner.
 * Every process is asked for the name before one that can't be read decides. A process that has ended and that nobody collected is nothing. The
 * Runner's own helper shell lives on for up to 20 seconds.
 */
export async function nothingLeftInSandbox(target: AdapterExecutionTarget | null | undefined, sessionId: string): Promise<boolean> {
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return false;
  const folder = createHash("sha256").update(sessionId).digest("hex");
  // A large sandbox that was just woken can read very slowly, and no answer costs the conversation. So this look has a whole minute.
  // The folder's name comes in two halves. So the command itself, and whatever the provider starts it with, doesn't name it.
  const runner = target.runner, look = () => runner.execute({ command: "sh", args: ["-c",
    'set -u; name=$1$2; me=$(id -u); test "$(stat -c %u /proc/self/)" = "$me" && test -r /proc/self/environ || exit 3; '
    + 'now=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null); own=unread; unread=; case "$(sed -n 5p "$3/$name/runner/runner-process.identity" 2>/dev/null)" in "linux:$now:"*) ;; '
    + 'linux:????????-????-????-????-????????????:[0-9]*) test "${#now}" -ne 36 || own="nothing, in a new boot" ;; esac; for process in /proc/[0-9]*; do for part in cmdline environ; do '
    + 'if text=$(tr "\\000" "\\n" 2>/dev/null < "$process/$part"); then case "$text" in *"$name"*) echo "alive"; exit 0 ;; esac; '
    // The Runner is started as this command is. What another user of the sandbox runs keeps its environment to itself, and isn't the Runner's.
    + 'elif test "$(stat -c %u "$process" 2>/dev/null)" = "$me"; then case "$(sed "s/.*) //" "$process/stat" 2>/dev/null)" in ""|Z*) ;; *) unread=$own ;; esac; fi; done; done; echo "${unread:-nothing}"',
    "paperclip-runner-left-in-sandbox", folder.slice(0, 32), folder.slice(32), posix.join(target.remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions")], bypassSession: true, timeoutMs: 60_000 }).catch(() => null);
  for (let looks = 1; ; looks += 1) {
    const looked = await look(), said = looked?.exitCode === 0 && !looked.timedOut ? looked.stdout.trim() : null;
    const nothing = said?.startsWith("nothing") === true;
    if (nothing || said === null || looks > LOOK_AGAIN_MS.length) {
      if (said !== "nothing" || looks > 1) logger.info({ sessionId, looks, said }, "looked for a conversation's Runner in its sandbox");
      return nothing;
    }
    await delay(LOOK_AGAIN_MS[looks - 1]!);
  }
}

/** What the agent has to know of such a turn: whether a person ended it, and whether a tool had run to its end in it. */
export async function howTurnWasEnded(db: Pick<Db, "select">, companyId: string, runId: string): Promise<{ person: boolean; tools: boolean }> {
  const [run] = await db.select({ by: sql<string | null>`${heartbeatRuns.resultJson}->>'cancelledByActorType'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  const [tool] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, "tool.execution.completed"))).limit(1);
  return { person: run?.by === "user", tools: tool !== undefined };
}

const SAVE_UPLOADS_KEY = "saveUploads";
/** So many starts of a conversation may fall while they put the same save into the sandbox. */
export const SAVE_UPLOAD_TRIES = 2;
type SaveUpload = { folder: string; /** Its provider's name. */ sandbox: string | null; /** The save, by its manifest. Null once it is in place. */ save: string | null;
  /** What came of it can still lie in the sandbox. */ lies: boolean; /** A start has already ended because the sandbox didn't answer about it. */ silent?: true };
type Start = { companyId: string; agentId: string; issueId?: string | null; runId: string };

/** Fork: a start that goes on from the save writes its upload down in its own run, where every server finds it. */
export async function noteSaveUpload(db: Pick<Db, "update">, { companyId, runId }: Pick<Start, "companyId" | "runId">, { folder, ...upload }: SaveUpload): Promise<void> {
  await db.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || jsonb_build_object(${SAVE_UPLOADS_KEY}::text,
    coalesce(${heartbeatRuns.runnerProfileJson}->${SAVE_UPLOADS_KEY}, '{}'::jsonb) || ${JSON.stringify({ [folder]: upload })}::jsonb)` })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
}

/** Those of the task's newest starts. */
async function saveUploads(db: Pick<Db, "select">, { companyId, agentId, issueId }: Start) {
  if (!issueId) return [];
  const runs = await db.select({ runId: heartbeatRuns.id, status: heartbeatRuns.status, uploads: sql<Record<string, Omit<SaveUpload, "folder">> | null>`${heartbeatRuns.runnerProfileJson}->${SAVE_UPLOADS_KEY}` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(boundRunIssueIdSql(), issueId)))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(32);
  return runs.flatMap(({ uploads, ...run }) => Object.entries(uploads ?? {}).map(([folder, upload]) => ({ ...run, folder, ...upload })));
}

/** How many starts began with it and didn't end it. One that a person stopped counts too: the start after a Stop and a fall is refused elsewhere, and nobody would answer. */
export async function saveUploadsThatFell(db: Pick<Db, "select">, start: Start, save: string): Promise<number> {
  return (await saveUploads(db, start)).filter(upload => upload.save === save).length;
}

/** Fork: the last step of a start that goes on from the save, as two renames. A rename is done whole or not at all, and never puts a folder into another one. */
export const SAVE_INTO_PLACE = 'const fs=require("node:fs"),[live,save,aside]=process.argv.slice(1);fs.renameSync(live,aside);try{fs.renameSync(save,live)}catch(error){fs.renameSync(aside,live);throw error}';

/**
 * Fork: one sum over everything in these folders: the name and the content of each file and the target of each link. The very same program reads the save
 * on this server and its copy in the sandbox, so equal sums say that the copy is whole. The sandbox provider's upload leaves out names that begin with "._".
 */
export const COPY_SUM = 'const fs=require("node:fs"),path=require("node:path"),{createHash}=require("node:crypto"),[root,...folders]=process.argv.slice(1),lines=[];'
  + 'const read=file=>{const sum=createHash("sha256"),from=fs.openSync(file,"r"),part=Buffer.alloc(1<<20);try{for(let n;(n=fs.readSync(from,part))>0;)sum.update(part.subarray(0,n))}finally{fs.closeSync(from)}return sum.digest("hex")};'
  + 'const walk=(at,name)=>{for(const entry of fs.readdirSync(at)){if(entry.startsWith("._"))continue;const file=path.join(at,entry),as=name+"/"+entry,seen=fs.lstatSync(file);'
  + 'if(seen.isDirectory())walk(file,as);else if(seen.isSymbolicLink())lines.push("l "+as+" "+fs.readlinkSync(file));'
  + 'else if(seen.isFile())lines.push("f "+as+" "+read(file));else throw Error("odd entry")}};'
  + 'for(const folder of folders){if(!fs.lstatSync(path.join(root,folder)).isDirectory())throw Error("no folder");walk(path.join(root,folder),folder)}'
  + 'const sum=createHash("sha256");for(const line of lines.sort())sum.update(JSON.stringify(line)+"\\n");process.stdout.write(sum.digest("hex"))';

/**
 * Fork: does something while this run is this server's, and nobody can take it over meanwhile: the row that names its owner is locked. A start that hasn't
 * claimed its run yet has no name there, and nobody else may have one either. Throws when the run is another server's, or over.
 */
export async function whileRunIsOwn<T>(db: Db, { companyId, runId }: Pick<Start, "companyId" | "runId">, leaseOwner: string | null, work: () => Promise<T>): Promise<T> {
  return db.transaction(async tx => {
    const [row] = await tx.select({ owner: nativeRunFinalizations.leaseOwner, until: nativeRunFinalizations.leaseExpiresAt, resultId: nativeRunFinalizations.resultId, phase: nativeRunFinalizations.phase })
      .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId))).for("update");
    // Asked after the lock was given.
    const [run] = await tx.select({ status: heartbeatRuns.status, now: sql<string>`clock_timestamp()::text` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    if (!row || run?.status !== "running" || row.owner !== leaseOwner || row.resultId || ["committed", "terminal_failure"].includes(row.phase)
      || (leaseOwner !== null && (!row.until || row.until <= new Date(run.now)))) throw new Error("native_runner_checkpoint_owner_lost");
    return work();
  });
}

/**
 * That step can have been cut between its two renames: what the Runner had left is aside, in `<session>.crashed-before-<run>`, and nothing is in its place.
 * The cut command can still go on. So the upload, `<session>.save-for-<run>-<try>`, gets another name first: either the second rename was quicker, and the
 * save is in its place, or it finds nothing from now on. Only then does the folder go back, and this start finds what the cut one had found.
 */
const UNDO_CUT_SAVE = 'const fs=require("node:fs"),there=path=>{try{return Boolean(fs.lstatSync(path))}catch(error){if(error.code==="ENOENT")return false;throw error}};'
  + 'for(const upload of process.argv.slice(1)){const at=upload.lastIndexOf(".save-for-"),session=upload.slice(0,at),aside=session+".crashed-before-"+upload.slice(at+10,upload.lastIndexOf("-"));'
  + 'try{fs.renameSync(upload,upload+".cleared-"+Date.now())}catch(error){if(error.code!=="ENOENT")throw error}'
  + 'if(!there(session)&&there(aside))try{fs.renameSync(aside,session)}catch(error){if(!there(session))throw error}}';

/** A home can hold folders that nobody may write into. */
export async function removeSaveUploads(runner: CommandManagedRuntimeRunner, folders: string[]): Promise<boolean> {
  const removed = await runner.execute({ command: "sh", args: ["-c", 'left=0; for upload in "$@"; do chmod -R u+rwX -- "$upload" "$upload".cleared-* 2>/dev/null; '
    + 'rm -rf -- "$upload" "$upload".cleared-* || left=1; done; exit $left', "paperclip-runner-clear-save", ...folders], bypassSession: true, timeoutMs: 60_000 }).catch(() => null);
  return removed?.exitCode === 0 && !removed.timedOut;
}

/** This start ends before its first attempt, and has only asked the sandbox. Without that word nobody knows, and the next start would give the conversation up.
 * Written once for an upload: when the sandbox stays silent, the start after the next one answers in a new conversation, and no task stands still. */
async function noteNothingTakenOver(db: Pick<Db, "update">, { companyId, runId }: Pick<Start, "companyId" | "runId">): Promise<void> {
  await db.update(nativeRunFinalizations).set({ failureDetail: { beforeFirstTurn: true, providerEventsExist: false }, updatedAt: new Date() }).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.phase, "observed"),
    eq(nativeRunFinalizations.attempt, 0), sql`${nativeRunFinalizations.resultId} is null`));
}

/** Undoes what was cut of these uploads, and clears them away. False when the sandbox didn't answer: then nobody knows whether their session's folder is in its place. */
async function settleSaveUploads(db: Db, start: Start & { leaseOwner: string | null }, runner: CommandManagedRuntimeRunner, uploads: Awaited<ReturnType<typeof saveUploads>>, mostTries: number): Promise<boolean> {
  if (!uploads.length) return true;
  const folders = uploads.map(({ folder }) => folder);
  for (let tries = 1; ; tries += 1) {
    // Another server that has taken this run over uploads into folders of the same run.
    const undone = await whileRunIsOwn(db, start, start.leaseOwner, () => runner.execute({ command: "sh", args: ["-c", `exec node -e '${UNDO_CUT_SAVE}' "$@"`,
      "paperclip-runner-undo-cut-save", ...folders], bypassSession: true, timeoutMs: 10_000 }).catch(() => null));
    if (undone?.exitCode === 0 && !undone.timedOut) break;
    if (tries === mostTries) return false;
    await delay(tries * 1_000);
  }
  if (await removeSaveUploads(runner, folders)) {
    for (const { runId, status: _status, ...upload } of uploads) await noteSaveUpload(db, { companyId: start.companyId, runId }, { ...upload, lies: false });
  } else logger.warn({ runId: start.runId, folders: folders.length }, "could not clear what an upload of a save had left in the sandbox; the next start tries again");
  return true;
}

/** What earlier starts uploaded into this sandbox and left there. One that can still be at work keeps its own. Throws while nobody knows whether the folder of
 * this start's own session is in its place: a start that went on would take the Runner's files for lost. An older conversation's holds nobody up. */
export async function clearSaveUploads(db: Db, start: Start & { leaseOwner: string | null },
  { sandbox, session, runner }: { sandbox: string | null; session: string; runner: CommandManagedRuntimeRunner }): Promise<void> {
  const left = (await saveUploads(db, start)).filter(upload => upload.lies && upload.sandbox === sandbox && (upload.runId === start.runId || !["queued", "running"].includes(upload.status)));
  const folder = `/${createHash("sha256").update(session).digest("hex")}.save-for-`, own = left.filter(upload => upload.folder.includes(folder));
  if (!await settleSaveUploads(db, start, runner, own, 3)) {
    if (own.some(upload => !upload.silent)) {
      await noteNothingTakenOver(db, start);
      for (const { runId, status: _status, ...upload } of own) await noteSaveUpload(db, { companyId: start.companyId, runId }, { ...upload, silent: true });
    }
    throw new Error("runner_remote_state_unavailable: the sandbox didn't say whether a cut move of the saved turn was undone");
  }
  if (!await settleSaveUploads(db, start, runner, left.filter(upload => !own.includes(upload)), 1)) {
    logger.warn({ runId: start.runId }, "could not ask the sandbox about the uploads of an earlier conversation; the next start tries again");
  }
}
