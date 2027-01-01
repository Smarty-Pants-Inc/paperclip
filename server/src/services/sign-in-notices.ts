import { and, desc, eq, gt, lte, or, sql } from "drizzle-orm";
import { authUsers, companyMemberships, signInNotices, type Db } from "@paperclipai/db";
import type { AttentionItem } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { createItem, toIso } from "./attention-item-model.js";

const SHOWN_FOR_DAYS = 90;
const SHOWN_AT_MOST_PER_ACCOUNT = 100;

/**
 * Sign-ins from a new place that this viewer may see: their own, and those of every active member if they are an active owner or admin
 * here. Nobody else gets them, whichever view they ask for. Each viewer archives only their own copy.
 */
async function loadSignInNotices(db: Pick<Db, "select">, companyId: string, viewerId: string) {
  const member = (userId: typeof signInNotices.userId | string, more = sql`true`) => sql`exists (select 1 from ${companyMemberships} m
    where m.company_id = ${companyId} and m.principal_type = 'user' and m.principal_id = ${userId} and m.status = 'active' and ${more})`;
  // The limit counts for each account by itself, so that many sign-ins to one never hide a notice about another.
  const newest = db.select({ id: signInNotices.id, rank: sql<number>`row_number() over (partition by ${signInNotices.userId} order by ${signInNotices.createdAt} desc, ${signInNotices.id} desc)`.as("rank") })
    .from(signInNotices).where(and(
      gt(signInNotices.createdAt, sql`now() - make_interval(days => ${SHOWN_FOR_DAYS})`),
      member(signInNotices.userId),
      or(eq(signInNotices.userId, viewerId), member(viewerId, sql`m.membership_role in ('owner', 'admin')`)),
    )).as("newest");
  return db.select({
    id: signInNotices.id, userId: signInNotices.userId, address: signInNotices.address, browser: signInNotices.browser,
    createdAt: signInNotices.createdAt, name: authUsers.name, email: authUsers.email,
  }).from(signInNotices).innerJoin(newest, eq(newest.id, signInNotices.id)).innerJoin(authUsers, eq(authUsers.id, signInNotices.userId))
    .where(lte(newest.rank, SHOWN_AT_MOST_PER_ACCOUNT)).orderBy(desc(signInNotices.createdAt), desc(signInNotices.id));
}

export async function signInNoticeItems(db: Db, companyId: string, prefix: string, viewerId: string | null | undefined): Promise<AttentionItem[]> {
  if (!viewerId) return [];
  // The rest of the Inbox must not wait for this, nor fail with it.
  const notices = await db.transaction(async tx => {
    await tx.execute(sql`set local statement_timeout = 1000`);
    return loadSignInNotices(tx, companyId, viewerId);
  }).catch((err: unknown) => {
    logger.error({ err, companyId }, "could not read the notices of new sign-ins for an Inbox");
    return [];
  });
  return notices.map(notice => {
    const own = notice.userId === viewerId;
    const who = notice.name.trim() || notice.email;
    const place = notice.address
      ? `From ${notice.address}, with ${notice.browser}. The account hasn't been used from this address or in this browser before.`
      : `With ${notice.browser}, which hasn't been used with the account before. This server can't see the address it came from.`;
    const next = own
      ? "If it wasn't you, change your password and tick “Sign out of my other devices”."
      : `If it wasn't ${who}, they should change their password and tick “Sign out of my other devices”. Until then you can suspend their access.`;
    const at = toIso(notice.createdAt);
    return createItem({
      companyId,
      sourceKind: "sign_in_notice",
      subject: {
        kind: "sign_in_notice",
        id: notice.id,
        companyId,
        title: own ? "Was this you? New sign-in to your account" : `New sign-in to ${who}'s account`,
        identifier: null,
        status: null,
        href: own ? `/${prefix}/company/settings/instance/profile` : `/${prefix}/company/settings/members`,
        metadata: { userId: notice.userId, address: notice.address, browser: notice.browser },
      },
      whyNow: `${place} ${next}`,
      decisionVerbs: [{ id: "inspect", label: own ? "Change password" : "Open members", description: null }],
      inlineResolvable: false,
      entryRule: "a sign-in whose address and browser are both new to the account",
      exitRule: `The viewer archives it, or ${SHOWN_FOR_DAYS} days pass.`,
      dedupKey: `sign_in_notice:${notice.id}`,
      severity: "high",
      activityAt: at,
      createdAt: at,
      updatedAt: at,
      relatedIssue: null,
      detail: null,
    });
  });
}
