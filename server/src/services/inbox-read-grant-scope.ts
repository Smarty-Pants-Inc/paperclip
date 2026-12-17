// Fork: the one place that says what an inbox:read grant's scope may be.
//
// inbox:read lets an agent read other people's inboxes, and the generic scope matcher treats an
// unknown or unusable scope key as "no limit". So this key's scope is checked on its own, when a
// grant is written and again when it is decided:
//   - an explicit null is the "every active member" grant; an ABSENT scope (undefined) is malformed,
//     so a writer that forgot the field, or a parser that dropped it, can never widen a grant;
//   - the only other form is exactly { userId: <non-blank string> }, one active member;
//   - anything else (misspelt key, blank or non-string id, extra keys, {}) is malformed.
import { and, eq } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companyMemberships, principalPermissionGrants } from "@paperclipai/db";
import { conflict, unprocessable } from "../errors.js";

export const INBOX_READ_PERMISSION = "inbox:read";

export type InboxReadScope =
  | { kind: "everyone" }
  | { kind: "user"; userId: string }
  | { kind: "malformed" };

export function parseInboxReadScope(scope: unknown): InboxReadScope {
  if (scope === null) return { kind: "everyone" };
  if (scope === undefined) return { kind: "malformed" };
  if (typeof scope !== "object" || Array.isArray(scope)) return { kind: "malformed" };
  const keys = Object.keys(scope);
  if (keys.length !== 1 || keys[0] !== "userId") return { kind: "malformed" };
  const userId = (scope as { userId: unknown }).userId;
  if (typeof userId !== "string" || userId.length === 0 || userId.trim() !== userId) return { kind: "malformed" };
  return { kind: "user", userId };
}

/** For invite defaults, which are read leniently: a malformed inbox:read grant is dropped, never widened. */
export function withoutMalformedInboxReadGrants<T extends { permissionKey: string; scope?: unknown }>(grants: T[]): T[] {
  return grants.filter((grant) =>
    grant.permissionKey !== INBOX_READ_PERMISSION || parseInboxReadScope(grant.scope).kind !== "malformed");
}

/** Refuses an inbox:read grant whose scope is malformed or names someone who is not an active member. */
export async function assertInboxReadGrantScopes(
  db: Db,
  companyId: string,
  grants: Array<{ permissionKey: string; scope?: unknown }>,
) {
  for (const grant of grants) {
    if (grant.permissionKey !== INBOX_READ_PERMISSION) continue;
    const parsed = parseInboxReadScope(grant.scope);
    if (parsed.kind === "malformed") {
      throw unprocessable("An inbox:read grant is either unscoped (every member) or scoped to exactly { userId } of one member");
    }
    if (parsed.kind === "user") {
      const member = await db.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
        eq(companyMemberships.companyId, companyId),
        eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, parsed.userId),
        eq(companyMemberships.status, "active"),
      )).limit(1).then((rows) => rows[0] ?? null);
      if (!member) throw unprocessable("An inbox:read grant can be scoped only to an active member of this company");
    }
  }
}

/**
 * No writer silently widens a narrower grant: replacing an existing {userId} (or unreadable) inbox:read
 * grant by an unscoped one is a 409 until a person revokes it. Narrowing, changing the person and
 * dropping the grant are not widening.
 */
export async function assertNoInboxReadWidening(
  db: Db,
  companyId: string,
  principalType: string,
  principalId: string,
  incoming: Array<{ permissionKey: string; scope?: unknown }>,
) {
  if (!incoming.some((grant) => grant.permissionKey === INBOX_READ_PERMISSION && grant.scope === null)) return;
  const existing = await db.select({ scope: principalPermissionGrants.scope }).from(principalPermissionGrants).where(and(
    eq(principalPermissionGrants.companyId, companyId),
    eq(principalPermissionGrants.principalType, principalType),
    eq(principalPermissionGrants.principalId, principalId),
    eq(principalPermissionGrants.permissionKey, INBOX_READ_PERMISSION),
  )).limit(1).then((rows) => rows[0] ?? null);
  if (existing && existing.scope !== null) {
    throw conflict("inbox:read is already granted with a narrower scope; revoke it first to grant it to every member");
  }
}

/** Does this raw invite or package payload carry an inbox:read grant anywhere? */
export function mentionsInboxReadGrant(value: unknown, depth = 0): boolean {
  if (depth > 8 || value === null || typeof value !== "object") return false;
  if (Array.isArray(value)) return value.some((entry) => mentionsInboxReadGrant(entry, depth + 1));
  const record = value as Record<string, unknown>;
  if (record.permissionKey === INBOX_READ_PERMISSION) return true;
  return Object.values(record).some((entry) => mentionsInboxReadGrant(entry, depth + 1));
}
