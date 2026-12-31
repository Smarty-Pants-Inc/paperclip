import { and, desc, eq, gt, or, sql } from "drizzle-orm";
import { authUsers, companyMemberships, signInNotices, type Db } from "@paperclipai/db";
import type { AttentionItem } from "@paperclipai/shared";
import { createItem, toIso } from "./attention-item-model.js";

const SHOWN_FOR_DAYS = 90;
const SHOWN_AT_MOST = 50;

/**
 * Sign-ins from a new place that this viewer may see: their own, and those of every active member if they are an active owner or admin
 * here. Nobody else gets them, whichever view they ask for. Each viewer archives only their own copy.
 */
async function loadSignInNotices(db: Db, companyId: string, viewerId: string) {
  const member = (userId: typeof signInNotices.userId | string, more = sql`true`) => sql`exists (select 1 from ${companyMemberships} m
    where m.company_id = ${companyId} and m.principal_type = 'user' and m.principal_id = ${userId} and m.status = 'active' and ${more})`;
  return db.select({
    id: signInNotices.id, userId: signInNotices.userId, address: signInNotices.address, browser: signInNotices.browser,
    createdAt: signInNotices.createdAt, name: authUsers.name, email: authUsers.email,
  }).from(signInNotices).innerJoin(authUsers, eq(authUsers.id, signInNotices.userId)).where(and(
    gt(signInNotices.createdAt, sql`now() - make_interval(days => ${SHOWN_FOR_DAYS})`),
    member(signInNotices.userId),
    or(eq(signInNotices.userId, viewerId), member(viewerId, sql`m.membership_role in ('owner', 'admin')`)),
  )).orderBy(desc(signInNotices.createdAt), desc(signInNotices.id)).limit(SHOWN_AT_MOST);
}

export async function signInNoticeItems(db: Db, companyId: string, prefix: string, viewerId: string | null | undefined): Promise<AttentionItem[]> {
  if (!viewerId) return [];
  const notices = await loadSignInNotices(db, companyId, viewerId);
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
