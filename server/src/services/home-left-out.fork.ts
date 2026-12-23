// Fork: a save can leave folders of the agent's home out (native-home-limit). Then the sandbox it was made from has their only
// copy. Its lease says so for as long as other unsaved files are kept: until then a cleanup stops this sandbox and never destroys
// it, afterwards it goes as any other. A sandbox made for one turn is not kept. The agent reads which folders they are, once for each change of the list. A person reads
// it only when they are gone from the agent's sandbox and they might miss one.
import { and, desc, eq, ne, notInArray, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { ABANDONED_WORKSPACE_FILES_RETENTION_MS } from "./remote-workspace-epoch-abandonment.js";
import type { HomeBrokeOff, HomeLeftOut, HomeNotSaved } from "./native-runtime/native-home-limit.fork.js";

export const HOME_LEFT_OUT_KEY = "nativeHomeLeftOut";
export const HOME_LEFT_OUT_RELEASED_REASON = "home_left_out_released";
const NAMED = 8;

type Told = { runId: string; key: string };
/** `destroyAsked`: a cleanup wanted to destroy the sandbox and stopped it instead. */
type Mark = HomeLeftOut & { agentId: string; savedAt: string; /** Until then its sandbox is kept. None: a tool fills all of it again. */ retainUntil?: string; told?: Told; destroyAsked?: boolean };
type Box = { companyId: string; providerLeaseId: string };

const field = (name: string) => sql`${environmentLeases.metadata}->${HOME_LEFT_OUT_KEY}->>${name}`;
const marked = () => sql`${environmentLeases.metadata} ? ${HOME_LEFT_OUT_KEY}`;
const until = (row: SQL) => sql`case when ${row} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then (${row})::timestamptz end`;

function readMark(metadata: Record<string, unknown> | null | undefined): Mark | null {
  const mark = metadata?.[HOME_LEFT_OUT_KEY] as Mark | undefined;
  return mark && Array.isArray(mark.paths) && Array.isArray(mark.missed) && typeof mark.savedAt === "string" ? mark : null;
}

/** Whether the lease's sandbox still has folders that no save holds, on whichever of its rows the last save wrote that. */
export function homeLeftOutHeldSql(now?: Date): SQL {
  const at = now ? sql`${now.toISOString()}::timestamptz` : sql`now()`;
  const retainUntil = sql`home_row.metadata->${HOME_LEFT_OUT_KEY}->>'retainUntil'`;
  return sql`exists (select 1 from environment_leases home_row where home_row.company_id = ${environmentLeases.companyId}
    and home_row.provider_lease_id = ${environmentLeases.providerLeaseId} and home_row.metadata ? ${HOME_LEFT_OUT_KEY}
    and coalesce(${until(retainUntil)} > ${at}, false))`;
}

export async function homeLeftOutHeld(db: Pick<Db, "select">, lease: { id: string }, now?: Date): Promise<boolean> {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.leasePolicy, "reuse_by_environment"), homeLeftOutHeldSql(now),
      sql`coalesce(${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}', '') <> 'destroyed'`));
  return Boolean(row);
}

/** What the last save of this sandbox says about the next package from it (homeStep). */
export async function homeBrokeOffIn(db: Pick<Db, "select">, box: Box): Promise<HomeBrokeOff | null> {
  const [row] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId), marked()))
    .orderBy(desc(field("savedAt"))).limit(1);
  return readMark(row?.metadata)?.brokeOff ?? null;
}

/** What the stamp of a save adds to its lease. Only the sandbox that the save was made from still has the folders. */
export async function homeLeftOutStamp(db: Pick<Db, "select">, box: Box & { agentId: string },
  manifest: { sourceProviderLeaseId: string; completedAt: string; homeNotSaved?: HomeNotSaved }): Promise<Record<string, Mark>> {
  const leftOut = manifest.homeNotSaved?.leftOut;
  if (!leftOut || manifest.sourceProviderLeaseId !== box.providerLeaseId) return {};
  const [before] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId), marked()))
    .orderBy(desc(field("savedAt"))).limit(1);
  const told = readMark(before?.metadata)?.told;
  return { [HOME_LEFT_OUT_KEY]: { ...leftOut, agentId: box.agentId, savedAt: manifest.completedAt,
    ...(leftOut.keep ? { retainUntil: new Date(Date.parse(manifest.completedAt) + ABANDONED_WORKSPACE_FILES_RETENTION_MS).toISOString() } : {}), ...(told ? { told } : {}) } };
}

/** The last save of a sandbox speaks for all of it: what an earlier one wrote on the sandbox's other rows is over. */
export async function clearEarlierHomeLeftOut(db: Pick<Db, "update">, box: Box, manifest: { sourceProviderLeaseId: string }, stamped: string[]) {
  if (manifest.sourceProviderLeaseId !== box.providerLeaseId) return;
  await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - ${HOME_LEFT_OUT_KEY}::text` })
    .where(and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId), marked(),
      notInArray(environmentLeases.id, stamped)));
}

/** A cleanup stops this sandbox instead of destroying it. The lease that is stopped takes the mark over: it ends with it. */
export async function recordHomeLeftOutDestroyAsked(db: Pick<Db, "select" | "update">, lease: Box & { id: string }) {
  const [row] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.providerLeaseId, lease.providerLeaseId), marked()))
    .orderBy(desc(field("savedAt"))).limit(1);
  const mark = readMark(row?.metadata);
  if (!mark) return;
  await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [HOME_LEFT_OUT_KEY]: { ...mark, destroyAsked: true } })}::jsonb` })
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id)));
  await clearEarlierHomeLeftOut(db, lease, { sourceProviderLeaseId: lease.providerLeaseId }, [lease.id]);
}

/** Stopped for its home alone, and nobody used it since. The first conditions are those of environment_leases_retained_orphan_candidate_idx. */
const stoppedForItsHome = () => and(sql`${environmentLeases.cleanupStatus} = 'success'`, sql`${environmentLeases.heartbeatRunId} is not null`,
  sql`${environmentLeases.provider} is not null`, sql`${environmentLeases.providerLeaseId} is not null`,
  sql`${environmentLeases.leasePolicy} = 'reuse_by_environment'`, sql`${environmentLeases.status} in ('released', 'failed')`,
  sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' = 'stopped'`,
  marked(), sql`${field("destroyAsked")} = 'true'`,
  sql`not exists (select 1 from environment_leases newer where newer.provider_lease_id = ${environmentLeases.providerLeaseId} and newer.id <> ${environmentLeases.id}
    and (newer.created_at > ${environmentLeases.createdAt} or newer.status in ('active', 'retained', 'pending_cleanup')))`);

export async function nextHomeLeftOutExpiryAt(db: Pick<Db, "select">): Promise<number | null> {
  const [row] = await db.select({ next: sql<string | Date | null>`min(${until(field("retainUntil"))})` }).from(environmentLeases).where(stoppedForItsHome());
  return row?.next ? new Date(row.next).getTime() : null;
}

/** Hands each sandbox whose time is over to the pending cleanup, whose usual checks still decide. */
export async function expireHomeLeftOutHolds(db: Db, now = new Date()): Promise<number> {
  const due = and(stoppedForItsHome(), sql`${until(field("retainUntil"))} <= ${now.toISOString()}::timestamptz`);
  const leases = await db.select({ id: environmentLeases.id, companyId: environmentLeases.companyId, runId: environmentLeases.heartbeatRunId })
    .from(environmentLeases).where(due).limit(100);
  let handed = 0;
  for (const lease of leases) handed += (await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({ status: "pending_cleanup",
    cleanupStatus: "failed", failureReason: HOME_LEFT_OUT_RELEASED_REASON, releasedAt: now, updatedAt: now,
    metadata: sql`(${environmentLeases.metadata} - ${HOME_LEFT_OUT_KEY}::text) || ${JSON.stringify({ pendingCleanupInFlight: false,
      pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb` })
    .where(and(eq(environmentLeases.id, lease.id), due)).returning({ id: environmentLeases.id }),
  { companyId: lease.companyId, runId: lease.runId ?? undefined, leaseId: lease.id })).length;
  return handed;
}

const list = (paths: string[], sign: string) => `${paths.slice(0, NAMED).map(path => `${sign}~/${path.replace(/[^\p{L}\p{N}._/@+ -]/gu, "?")}${sign}`).join(", ")}`
  + (paths.length > NAMED ? ` and ${paths.length - NAMED} more` : "");

export function homeLeftOutAgentNotice(leftOut: HomeLeftOut, here: boolean): string {
  const why = { too_large: "Your home directory is larger than what can be saved.", too_slow: "Saving your home directory took too long, so it was left out.",
    refused: "Something in your home directory can't be saved, so it was left out." }[leftOut.reason];
  const all = leftOut.paths.includes("."), these = all ? "" : list(leftOut.paths, "`");
  return `## Your home directory\n\n${why} ${here
    ? `${all ? "All of it is only in this sandbox and is lost when it ends." : `These are only in this sandbox and are lost when it ends: ${these}.`} Put what you need later into the files of your task or a repository.`
    : `You are in a new sandbox, and ${all ? "nothing of it is here" : `these are not in it: ${these}`}. Your conversation and the files of your task are.`}`;
}

/** `kept`: the old sandbox is kept for them. */
export function homeLeftOutPersonNotice(leftOut: HomeLeftOut & { retainUntil?: string }, kept: boolean): string {
  const until = kept && leftOut.retainUntil ? new Intl.DateTimeFormat("en-US", { month: "long", day: "numeric", timeZone: "UTC" }).format(new Date(leftOut.retainUntil)) : null;
  const what = leftOut.missed.includes(".") ? "its own working folders did not come along" : `some of its own working folders did not come along: ${list(leftOut.missed, "")}`;
  return `The agent continues in a new sandbox, and ${what}. ${until ? `They are kept until ${until}. ` : ""}Your conversation and the task's files are complete.`;
}

/** The notice for this turn, or null when its agent already read this list. `goesOn`: the turn continues the saved conversation. */
export async function homeLeftOutTurnNotice(db: Db, turn: { companyId: string; issueId: string; agentId: string; runId: string;
  providerLeaseId: string; goesOn: boolean }): Promise<string | null> {
  const [row] = await db.select({ id: environmentLeases.id, providerLeaseId: environmentLeases.providerLeaseId, leasePolicy: environmentLeases.leasePolicy,
    metadata: environmentLeases.metadata }).from(environmentLeases).where(and(eq(environmentLeases.companyId, turn.companyId), eq(environmentLeases.issueId, turn.issueId), marked(),
      sql`${field("agentId")} = ${turn.agentId}`)).orderBy(desc(field("savedAt"))).limit(1);
  const mark = readMark(row?.metadata);
  if (!row || !mark || !mark.paths.length) return null;
  const here = row.providerLeaseId === turn.providerLeaseId, key = JSON.stringify([here, ...mark.paths]);
  if (!here && !turn.goesOn) return null;
  let toldBefore = false;
  if (mark.told?.key === key && mark.told.runId !== turn.runId) {
    const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, mark.told.runId), ne(heartbeatRuns.status, "succeeded")));
    // A turn that didn't succeed may never have reached the agent.
    if (!run) return null;
    toldBefore = true;
  } else toldBefore = mark.told?.key === key;
  await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${`{${HOME_LEFT_OUT_KEY},told}`}::text[], ${JSON.stringify({ runId: turn.runId, key })}::jsonb)` })
    .where(and(eq(environmentLeases.id, row.id), marked()));
  if (!here && !toldBefore && mark.missed.length) {
    const { issueService } = await import("./issues.js");
    await issueService(db).addComment(turn.issueId, homeLeftOutPersonNotice(mark, row.leasePolicy === "reuse_by_environment"), {}, { authorType: "system",
      presentation: systemNoticePresentation({ tone: "info", title: "Some working folders were not moved" }) });
  }
  return homeLeftOutAgentNotice(mark, here);
}
