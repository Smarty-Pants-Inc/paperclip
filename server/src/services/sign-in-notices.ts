import { and, desc, eq, gt, inArray, or, sql } from "drizzle-orm";
import { companyMemberships, signInNotices, type Db } from "@paperclipai/db";
import { NOTICE_CUTOFF } from "../auth/sign-in-places.js";
import { postgresErrorCode } from "./transient-lock-contention.js";
import type { AttentionItem } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { createItem, toIso } from "./attention-item-model.js";

// Only the viewer's role is current. The subject may since have left the company.
async function loadSignInNotices(db: Pick<Db, "select">, companyId: string, viewerId: string) {
  return db.select({
    id: signInNotices.id, userId: signInNotices.userId, address: signInNotices.address, browser: signInNotices.browser,
    lastSignInAt: signInNotices.lastSignInAt, name: signInNotices.accountName, count: signInNotices.count,
  }).from(signInNotices).innerJoin(companyMemberships, and(
    eq(companyMemberships.companyId, signInNotices.companyId),
    eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, viewerId),
    eq(companyMemberships.status, "active"),
  )).where(and(
    eq(signInNotices.companyId, companyId), gt(signInNotices.lastSignInAt, NOTICE_CUTOFF),
    or(eq(signInNotices.userId, viewerId), inArray(companyMemberships.membershipRole, ["owner", "admin"])),
  )).orderBy(desc(signInNotices.lastSignInAt), desc(signInNotices.id));
}

export async function signInNoticeItems(db: Db, companyId: string, prefix: string, viewerId: string | null | undefined): Promise<AttentionItem[]> {
  if (!viewerId) return [];
  // The rest of the Inbox must not wait for this, nor fail with it.
  const notices = await db.transaction(async tx => {
    await tx.execute(sql`set local statement_timeout = 1000`);
    return loadSignInNotices(tx, companyId, viewerId);
  }).catch((err: unknown) => {
    logger.error({ code: postgresErrorCode(err) }, "could not read the notices of new sign-ins for an Inbox");
    return [];
  });
  return notices.map(notice => {
    const own = notice.userId === viewerId;
    const who = notice.name.trim() || "a member";
    const repeats = notice.count > 1 ? `${notice.count} sign-ins. ` : "";
    const place = notice.address
      ? `From ${notice.address}, with ${notice.browser}. We didn't recognize the address or the browser.`
      : `New browser: ${notice.browser}. This server can't see the address it came from.`;
    const next = own
      ? "If it wasn't you, change your password and tick “Sign out of my other devices”."
      : `If it wasn't ${who}, they should change their password and tick “Sign out of my other devices”. If they still have access, you can suspend it in Members.`;
    const at = toIso(notice.lastSignInAt);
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
        metadata: { userId: notice.userId, address: notice.address, browser: notice.browser, count: notice.count },
      },
      whyNow: `${repeats}${place} ${next}`,
      decisionVerbs: [{ id: "inspect", label: own ? "Change password" : "Open members", description: null }],
      inlineResolvable: false,
      entryRule: "a sign-in whose address and browser are both new to the account",
      exitRule: "The viewer archives it, or 90 days pass since the latest sign-in.",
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
