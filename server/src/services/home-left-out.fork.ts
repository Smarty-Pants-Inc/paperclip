// Fork: a save can leave folders of the agent's home out (native-home-limit.fork.ts). Then the sandbox it was made from has them, and
// its lease says so, for that session: until its time is over a cleanup stops this sandbox and never destroys it. The session's agent
// reads the list, once for each change of it. A person reads one line when folders that no tool can fetch again are gone from the
// agent's sandbox.
import { and, desc, eq, gt, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../lib/bounded-log.js";
import { logger } from "../middleware/logger.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { KEPT_SANDBOX_MS, ORPHANED_SANDBOX_RECOVERY_KEY, prepareOwedWarmSandboxStop } from "./sandbox-stop-and-retain.js";
import type { HomeLeftOut } from "./native-runtime/native-home-limit.fork.js";

export const HOME_LEFT_OUT_KEY = "nativeHomeLeftOut";
/** `since`: when this very list came about. `until`: the sandbox is kept for it. */
type Mark = { session: string; paths: HomeLeftOut; savedAt: string; since: string; until?: string };
/** A warm session was let go without the close that collects what its agent changed in its own files. Nobody can say whether there is such a
 * change, so the lease of its sandbox says the same as for folders that a save left out: stopped, for a time, and not destroyed. */
export const WARM_SESSION_LET_GO_KEY = "warmSessionLetGo";
type Box = { companyId: string; providerLeaseId: string | null };
type Save = { sourceProviderLeaseId: string; normalizedSessionId: string; completedAt: string; homeLeftOut?: HomeLeftOut };

const field = (name: keyof Mark) => sql`${environmentLeases.metadata}->${HOME_LEFT_OUT_KEY}->>${name}`;
const onBox = (box: Box, session?: string) => and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId ?? ""),
  sql`${environmentLeases.metadata} ? ${HOME_LEFT_OUT_KEY}`, session === undefined ? undefined : sql`${field("session")} = ${session}`);

/** Whether the lease's sandbox still has folders that a save left out, or was let go, of any session, on whichever of its rows that is written. */
export const homeLeftOutHeldSql = (now?: Date) => sql`(exists (select 1 from environment_leases home_row where home_row.company_id = ${environmentLeases.companyId}
    and home_row.provider_lease_id = ${environmentLeases.providerLeaseId} and greatest((home_row.metadata->${HOME_LEFT_OUT_KEY}->>'until')::timestamptz,
      (home_row.metadata->${WARM_SESSION_LET_GO_KEY}->>'until')::timestamptz) > ${now ? sql`${now.toISOString()}::timestamptz` : sql`now()`})
  and not exists (select 1 from environment_leases gone_row where gone_row.company_id = ${environmentLeases.companyId}
    and gone_row.provider_lease_id = ${environmentLeases.providerLeaseId} and gone_row.metadata#>>'{remoteExecutionTermination,state}' = 'destroyed'))`;

export async function homeLeftOutHeld(db: Pick<Db, "select">, lease: { id: string }, now?: Date): Promise<boolean> {
  return (await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.id, lease.id), homeLeftOutHeldSql(now)))).length > 0;
}

/** A save that will leave folders out has begun: from here on they are only in the sandbox, and a removal that is under way sees that when it
 * asks for the last time. It names no folders yet: the stamp of the finished save does. When the save fails, the sandbox is kept all the same. */
export async function holdSandboxForHome(db: Pick<Db, "update">, lease: { id: string; companyId: string }, session: string): Promise<void> {
  const until = new Date(Date.now() + KEPT_SANDBOX_MS).toISOString();
  await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || jsonb_build_object(${HOME_LEFT_OUT_KEY}::text,
    ${JSON.stringify({ saving: session })}::jsonb || coalesce(${environmentLeases.metadata}->${HOME_LEFT_OUT_KEY}, '{}'::jsonb) || ${JSON.stringify({ until })}::jsonb)` })
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId)));
}

/** Before a session is let go: any server that is to destroy the sandbox later reads this. It stands on the run's own row, or on the sandbox's
 * newest one. A later save takes it back only for folders of the home: it says nothing about the files that were not collected here. */
export async function holdSandboxLetGo(db: Pick<Db, "update">, box: Box, runId: string): Promise<void> {
  const at = new Date(), mark = { runId, at: at.toISOString(), until: new Date(at.getTime() + KEPT_SANDBOX_MS).toISOString() };
  await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [WARM_SESSION_LET_GO_KEY]: mark })}::jsonb` })
    .where(sql`${environmentLeases.id} = (select own.id from environment_leases own where own.company_id = ${box.companyId} and own.provider_lease_id = ${box.providerLeaseId}
      order by (own.heartbeat_run_id::text is not distinct from ${runId}) desc, own.acquired_at desc, own.id desc limit 1)`);
}

/** What the stamp of a save adds to its lease. A save that was brought from another sandbox says nothing about this one. */
export async function homeLeftOutMark(db: Pick<Db, "select">, box: Box, save: Save): Promise<{ [HOME_LEFT_OUT_KEY]?: Mark }> {
  const { normalizedSessionId: session, completedAt: savedAt, homeLeftOut: paths } = save;
  if (!paths || save.sourceProviderLeaseId !== box.providerLeaseId) return {};
  const [before] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(onBox(box, session)).orderBy(desc(field("savedAt"))).limit(1);
  const last = before?.metadata?.[HOME_LEFT_OUT_KEY] as Mark | undefined, names = (list: HomeLeftOut) => JSON.stringify(list.map(({ path }) => path));
  return { [HOME_LEFT_OUT_KEY]: { session, paths, savedAt, since: last && names(last.paths) === names(paths) ? last.since : savedAt,
    until: new Date(Date.parse(savedAt) + KEPT_SANDBOX_MS).toISOString() } };
}

/** After the stamp of a whole save from this sandbox: nothing of this session is only in it any more. Another session's folders are.
 * The save is complete without it: when it fails, the sandbox is only kept longer, until the next whole save or the end of the time. */
export async function homeSavedWhole(db: Pick<Db, "update">, box: Box, save: Save): Promise<void> {
  if (save.homeLeftOut || save.sourceProviderLeaseId !== box.providerLeaseId) return;
  try {
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - ${HOME_LEFT_OUT_KEY}::text` }).where(and(onBox(box),
      sql`coalesce(${field("session")}, ${environmentLeases.metadata}->${HOME_LEFT_OUT_KEY}->>'saving') = ${save.normalizedSessionId}`));
  } catch (error) { logger.warn({ ...boundedErrorFields(error), companyId: box.companyId }, "a sandbox stays kept for folders that a later save holds; the next whole save tries again"); }
}

/** An operator discards the sandbox, or its provider sees it destroyed: it is not kept for its files. What was left out stays named. */
export async function letHomeLeftOutGo(db: Pick<Db, "update">, box: Box): Promise<void> {
  await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} #- ${`{${HOME_LEFT_OUT_KEY},until}`}::text[] #- ${`{${WARM_SESSION_LET_GO_KEY},until}`}::text[]` })
    .where(and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId ?? ""),
      sql`${environmentLeases.metadata} ?| array[${HOME_LEFT_OUT_KEY}, ${WARM_SESSION_LET_GO_KEY}]::text[]`));
}

/** Asked before every destroy. True: this sandbox is stopped instead, and destroyed as a retained orphan when its time is over. The stop
 * and the word that brings the settlement back to it are one write: a stopped sandbox without that word would stay for good. */
export async function keepSandboxForHomeLeftOut(db: Db, lease: { id: string }, claimAttemptId?: unknown): Promise<boolean> {
  if (!await homeLeftOutHeld(db, lease)) return false;
  await db.transaction(async tx => {
    const [row] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
    // A sandbox can start again by itself after its stop was recorded, and the destroy would have ended that too. So the first time it is
    // stopped in any case, and after that nobody has a reason to wake it.
    const stopAgain = (row?.metadata?.[ORPHANED_SANDBOX_RECOVERY_KEY] as { homeLeftOut?: unknown } | undefined)?.homeLeftOut !== true;
    if (row) await prepareOwedWarmSandboxStop(tx as unknown as Db, row, { claimAttemptId, stopAgain, forItsFiles: true });
    await tx.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [ORPHANED_SANDBOX_RECOVERY_KEY]: {
      homeLeftOut: true, runId: row?.heartbeatRunId, recoveredAt: new Date().toISOString() } })}::jsonb` }).where(eq(environmentLeases.id, lease.id));
  });
  return true;
}

const HOME_NOTICE_KEY = "homeLeftOutNotice";
/** The notice names files. It waits here for the session whose home it is: a turn can still be given another conversation. */
export function keepHomeNoticeFor(context: Record<string, unknown>, session: string, notice: string | null): void {
  if (notice) context[HOME_NOTICE_KEY] = { session, notice };
}
/** The wake of a turn, with the notice only when the turn goes on in that very session. */
export function wakeWithHomeNotice(context: Record<string, unknown>, session: string): unknown {
  const kept = context[HOME_NOTICE_KEY] as { session: string; notice: string } | undefined, wake = context.paperclipWake as Record<string, unknown> | undefined;
  if (kept?.session !== session) return wake;
  return { ...wake, agentFilesNotice: [wake?.agentFilesNotice, kept.notice].filter(Boolean).join("\n\n") };
}

export function homeLeftOutAgentNotice(paths: HomeLeftOut, here: boolean, until: string | null): string {
  const list = paths.map(({ path, again }) => `- \`~/${path}\` (${again ? "can be fetched again" : "only copy"})`).join("\n");
  return `## Your home directory\n\nIt is larger than what can be saved with this conversation. ${here
    ? "These are only in this sandbox. Put what you need later into the files of your task or a repository:"
    : `You are in a new sandbox, and these did not come along. ${until ? `The old sandbox should still be there, stopped, until ${until}:` : "The old sandbox is gone:"}`}\n\n${list}`;
}

/** "Should": this is said while the old sandbox is still being stopped, and its provider can have a shorter time of its own. */
export function homeLeftOutPersonNotice(count: number, until: string | null): string {
  return `The agent continues in a new sandbox. Its home directory was too large to be saved as a whole, so ${count === 1 ? "one part of it" : `${count} parts of it`} did not come along. ${
    until ? `The old sandbox should still be there until ${until}.` : "The old sandbox is gone."} Ask the agent what is missing. Your conversation and the task's files are complete.`;
}

/**
 * The notice for this turn, or null when nothing of this session's home was left out or its agent already read the list. The person is
 * told by one comment in the session's own task, without the names. Whether it is there is asked every time, so one that could not be
 * written comes with a later turn.
 */
export async function homeLeftOutTurnNotice(db: Db, turn: { companyId: string; issueId: string; session: string; providerLeaseId: string }): Promise<string | null> {
  const { companyId, issueId, session } = turn;
  const [row] = await db.select({ providerLeaseId: environmentLeases.providerLeaseId, metadata: environmentLeases.metadata, held: sql<boolean>`${homeLeftOutHeldSql()}` })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId),
      sql`${environmentLeases.metadata} ? ${HOME_LEFT_OUT_KEY}`, sql`${field("session")} = ${session}`)).orderBy(desc(field("savedAt"))).limit(1);
  if (!row) return null;
  const mark = row.metadata![HOME_LEFT_OUT_KEY] as Mark, here = row.providerLeaseId === turn.providerLeaseId, only = mark.paths.filter(({ again }) => !again).length;
  const until = row.held && mark.until ? new Intl.DateTimeFormat("en-US", { month: "long", day: "numeric", timeZone: "UTC" }).format(new Date(mark.until)) : null;
  if (!here && only) await tellPerson(db, { companyId, issueId, clientRequestId: `home-left-out:${row.providerLeaseId}:${session}` }, homeLeftOutPersonNotice(only, until))
    .catch(error => { logger.warn({ ...boundedErrorFields(error), issueId }, "could not say in the task what of the agent's home did not come along; the next turn tries again"); });
  // A turn that didn't succeed may never have reached the agent.
  const [read] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(environmentLeases, eq(environmentLeases.heartbeatRunId, heartbeatRuns.id))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, session), eq(heartbeatRuns.status, "succeeded"),
      gt(heartbeatRuns.startedAt, new Date(mark.since)), sql`(${environmentLeases.providerLeaseId} = ${row.providerLeaseId}) = ${here}`)).limit(1);
  return read ? null : homeLeftOutAgentNotice(mark.paths, here, until);
}

/** A deleted comment stays deleted. */
async function tellPerson(db: Db, key: { companyId: string; issueId: string; clientRequestId: string }, body: string): Promise<void> {
  const [told] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, key.companyId),
    eq(issueComments.issueId, key.issueId), eq(issueComments.clientRequestId, key.clientRequestId))).limit(1);
  if (!told) await insertIssueComment(db, { ...key, body, authorType: "system", noSync: true,
    presentation: systemNoticePresentation({ tone: "info", title: "Part of the agent's home was not moved" }) });
}
