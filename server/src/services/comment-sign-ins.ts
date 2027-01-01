import { and, desc, eq, inArray, isNull, sql } from "drizzle-orm";
import { issueComments, issueCommentSignIns, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import type { IssueCommentSignIn } from "@paperclipai/shared";
import type { RequestSignIn } from "../lib/request-attribution.js";
import { logger } from "../middleware/logger.js";

const OWN_MESSAGES = 2_000;
const LABEL_WAIT_MS = 500;

const APPS: ReadonlyArray<readonly [string, RegExp]> = [
  ["Headless Chrome", /HeadlessChrome\//], ["Edge", /\bEdg(?:e|A|iOS)?\//], ["Opera", /\bOPR\//], ["Samsung Internet", /\bSamsungBrowser\//],
  ["Firefox", /\b(?:Firefox|FxiOS)\//], ["Chrome", /\b(?:Chrome|CriOS)\//], ["Safari", /\bVersion\/.*\bSafari\//],
];
const SYSTEMS: ReadonlyArray<readonly [string, RegExp]> = [
  ["iPhone", /\biPhone\b/], ["iPad", /\biPad\b/], ["Android", /\bAndroid\b/], ["ChromeOS", /\bCrOS\b/], ["Windows", /\bWindows\b/],
  ["macOS", /\bMac OS X\b|\bMacintosh\b/], ["Linux", /\bLinux\b/],
];
const words = (app?: string, system?: string) => app ? system ? `${app} on ${system}` : app : system ? `An app on ${system}` : null;

/** Fixed words only: a user agent is the client's own text and is never stored or shown. */
export function deviceKind(userAgent: string | null | undefined): string | null {
  const named = (list: typeof APPS) => list.find(([, pattern]) => pattern.test(userAgent ?? ""))?.[0];
  return words(named(APPS), named(SYSTEMS));
}

export function signInLabel(row: { kind: string; device: string | null }): string {
  return row.kind === "api_key" ? "API key" : row.kind === "connected_app" ? "Connected app" : row.device ?? "Unknown app";
}

/** Every label there is. */
export const SIGN_IN_LABELS: readonly string[] = ["API key", "Connected app", "Unknown app",
  ...[undefined, ...APPS.map(([app]) => app)].flatMap(app => [undefined, ...SYSTEMS.map(([system]) => system)].flatMap(system => words(app, system) ?? []))];

/**
 * A label is an extra: it may be lost, but it may not hold up or refuse the message it belongs to. The work runs in a
 * savepoint of its own (a transaction, when `db` is the pool), so its failure leaves the caller's transaction whole, and
 * PostgreSQL ends each statement after `LABEL_WAIT_MS`, or the caller's own shorter limit, even when it only waits for a
 * lock. The caller's limit is put back.
 */
export async function withoutHoldingUp<T>(db: Pick<Db, "select">, work: (tx: Db) => Promise<T>): Promise<T> {
  return (db as Db).transaction(async (transaction) => {
    const tx = transaction as unknown as Db;
    await tx.execute(sql`select set_config('paperclip.outer_statement_timeout', current_setting('statement_timeout'), true),
      set_config('statement_timeout', least(nullif(setting::int, 0), ${LABEL_WAIT_MS}::int)::text, true) from pg_settings where name = 'statement_timeout'`);
    const result = await work(tx);
    await tx.execute(sql`select set_config('statement_timeout', current_setting('paperclip.outer_statement_timeout'), true)`);
    return result;
  });
}

async function onLabel(tx: Pick<Db, "select">, commentId: string, work: (own: Db) => Promise<unknown>) {
  await withoutHoldingUp(tx, work).catch((error: { code?: string; cause?: { code?: string } }) => {
    // Never the error itself: it repeats the values of the failed statement.
    logger.warn({ sqlState: error?.cause?.code ?? error?.code, commentId }, "a message's sign-in was not saved or removed; the message was");
  });
}

/** Runs in the transaction that writes the person's text, right after it. An edit replaces the first writer's sign-in. */
export async function recordCommentSignIn(tx: Pick<Db, "select">, comment: { id: string; issueId: string; companyId: string }, userId: string,
  signIn: RequestSignIn) {
  const saved = { userId, kind: signIn.kind, device: signIn.device, signedInAt: signIn.signedInAt,
    textAt: sql`(select updated_at from issue_comments where id = ${comment.id}::uuid and company_id = ${comment.companyId}::uuid)` };
  await onLabel(tx, comment.id, own => own.insert(issueCommentSignIns)
    .values({ commentId: comment.id, issueId: comment.issueId, companyId: comment.companyId, ...saved })
    .onConflictDoUpdate({ target: issueCommentSignIns.commentId, set: saved, setWhere: eq(issueCommentSignIns.companyId, comment.companyId) }));
}

/** The text is gone, or now has an unknown sign-in. If this fails, the row stays and shows nowhere. */
export async function removeCommentSignIn(tx: Pick<Db, "select">, comment: { id: string; companyId: string }) {
  await onLabel(tx, comment.id, own => own.delete(issueCommentSignIns).where(and(
    eq(issueCommentSignIns.commentId, comment.id), eq(issueCommentSignIns.companyId, comment.companyId))));
}

/** The next `updated_at` of a message whose row is locked: later than its last one, whatever the servers' clocks say. */
export const laterRevision = (last: Date, now: Date) => new Date(Math.max(now.getTime(), last.getTime() + 1));

/** Before the message gets a new `updated_at` with its text unchanged: a label that still holds goes with it. */
export async function keepCommentSignIn(tx: Pick<Db, "select">, comment: { id: string; companyId: string }, updatedAt: Date) {
  await onLabel(tx, comment.id, own => own.update(issueCommentSignIns).set({ textAt: updatedAt }).where(and(
    eq(issueCommentSignIns.commentId, comment.id), eq(issueCommentSignIns.companyId, comment.companyId),
    sql`${issueCommentSignIns.textAt} = (select updated_at from issue_comments where id = ${comment.id}::uuid and company_id = ${comment.companyId}::uuid)`)));
}

/** One person's own messages on one task, newest first. The join keeps a row from outliving its author or its text. */
export function signInsOf(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; userId: string; commentIds?: string[]; afterCommentId?: string | null; fromCommentId?: string | null;
}, limit: number) {
  return db.select({
    commentId: issueCommentSignIns.commentId, kind: issueCommentSignIns.kind, device: issueCommentSignIns.device,
    signedInAt: issueCommentSignIns.signedInAt, updatedAt: issueComments.updatedAt,
  }).from(issueCommentSignIns)
    .innerJoin(issueComments, and(eq(issueComments.id, issueCommentSignIns.commentId), eq(issueComments.updatedAt, issueCommentSignIns.textAt)))
    .where(and(
      eq(issueComments.companyId, input.companyId), eq(issueCommentSignIns.companyId, input.companyId), eq(issueComments.issueId, input.issueId), eq(issueCommentSignIns.issueId, input.issueId),
      eq(issueComments.authorUserId, input.userId), eq(issueCommentSignIns.userId, input.userId),
      isNull(issueComments.authorAgentId), isNull(issueComments.deletedAt),
      input.commentIds ? inArray(issueComments.id, input.commentIds) : undefined,
      input.afterCommentId ? sql`(${issueComments.createdAt}, ${issueComments.id}) > (select cursor.created_at, cursor.id from issue_comments cursor
        where cursor.id = ${input.afterCommentId}::uuid and cursor.issue_id = ${input.issueId}::uuid and cursor.company_id = ${input.companyId}::uuid)` : undefined,
      // An unknown lower bound is none: the page's oldest entry can be an answered card.
      input.fromCommentId ? sql`coalesce((${issueComments.createdAt}, ${issueComments.id}) >= (select cursor.created_at, cursor.id from issue_comments cursor
        where cursor.id = ${input.fromCommentId}::uuid and cursor.issue_id = ${input.issueId}::uuid and cursor.company_id = ${input.companyId}::uuid), true)` : undefined,
    )).orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(limit);
}

/**
 * The chats in which a note on the person's sign-ins ever went to their primary agent, one row each under the chat's own id. Nobody
 * is shown them: the activity log never says whose primary agent an agent is, and each read above needs a message with the row's id.
 * The search over earlier runs leaves out what was said to these chats' agents, also when one is nobody's primary agent any more.
 * So the row has to be committed before the first note leaves, and a failure here means no note.
 */
export async function rememberTold(tx: Pick<Db, "insert">, chat: { companyId: string; issueId: string; userId: string }) {
  await tx.insert(issueCommentSignIns).values({ ...chat, commentId: chat.issueId, kind: "told", textAt: sql`now()`, signedInAt: sql`now()` })
    .onConflictDoNothing();
}

export async function wasTold(db: Pick<Db, "select">, chat: { companyId: string; issueId: string }) {
  const rows = await db.select({ id: issueCommentSignIns.commentId }).from(issueCommentSignIns).where(and(
    eq(issueCommentSignIns.commentId, chat.issueId), eq(issueCommentSignIns.companyId, chat.companyId), eq(issueCommentSignIns.kind, "told")));
  return rows.length > 0;
}

/** The agent of every chat that was told, and every agent that is somebody's primary agent now, whatever that person's membership is. */
export async function agentsToldSignIns(db: Pick<Db, "select">, companyId: string): Promise<string[]> {
  const rows = await withoutHoldingUp(db, tx => tx.select({ id: issues.conversationAgentId }).from(issueCommentSignIns)
    .innerJoin(issues, and(eq(issues.id, issueCommentSignIns.issueId), eq(issues.companyId, issueCommentSignIns.companyId)))
    .where(and(eq(issueCommentSignIns.companyId, companyId), eq(issueCommentSignIns.kind, "told")))
    .union(tx.select({ id: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
      .where(eq(userCompanyPreferences.companyId, companyId))));
  return rows.flatMap(row => row.id ?? []);
}

/** What the signed-in person sees on their own messages, from the oldest one their page shows. The route admits nobody else. */
export async function ownCommentSignIns(db: Db, input: {
  companyId: string; issueId: string; userId: string; fromCommentId?: string | null;
}): Promise<IssueCommentSignIn[]> {
  return (await withoutHoldingUp(db, tx => signInsOf(tx, input, OWN_MESSAGES))).map(row => ({
    commentId: row.commentId, updatedAt: row.updatedAt.toISOString(), label: signInLabel(row), signedInAt: row.signedInAt.toISOString(),
  }));
}
