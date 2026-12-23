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
import { logActivity } from "./activity-log.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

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

export const INBOX_READ_DROPPED_WARNING =
  "inbox:read was removed: it is granted only by a person with permission management, one agent at a time (PATCH /agents/:id/permission-grants), never through invitation defaults or a package import.";

/**
 * Invitation defaults never carry inbox:read, whoever creates them (a person, an agent or a plugin).
 * Returns the defaults without any inbox:read entry, and whether one was removed.
 */
export function stripInboxReadFromDefaults<T>(defaults: T): { defaults: T; dropped: boolean } {
  let dropped = false;
  const walk = (value: unknown, depth: number): unknown => {
    if (depth > 8 || value === null || typeof value !== "object") return value;
    if (Array.isArray(value)) {
      const kept: unknown[] = [];
      for (const entry of value) {
        if (entry !== null && typeof entry === "object" && !Array.isArray(entry)
          && (entry as Record<string, unknown>).permissionKey === INBOX_READ_PERMISSION) {
          dropped = true;
          continue;
        }
        kept.push(walk(entry, depth + 1));
      }
      return kept;
    }
    const out: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) out[key] = walk(entry, depth + 1);
    return out;
  };
  const result = walk(defaults, 0) as T;
  return { defaults: dropped ? result : defaults, dropped };
}

/**
 * A membership that returns to active must not bring a stored inbox:read grant back to life: the grant
 * was a person's decision about an agent that was then suspended, archived or paused out, and only a
 * person re-grants it (PATCH /agents/:id/permission-grants). Call inside the transaction that makes the
 * membership active, for every path that does so. Returns whether a grant was dropped.
 */
export async function dropInboxReadOnReactivation(
  tx: Db,
  input: { companyId: string; principalType: string; principalId: string; previousStatus: string; nextStatus: string },
): Promise<boolean> {
  if (input.principalType !== "agent" || input.nextStatus !== "active" || input.previousStatus === "active") return false;
  const removed = await tx.delete(principalPermissionGrants).where(and(
    eq(principalPermissionGrants.companyId, input.companyId),
    eq(principalPermissionGrants.principalType, "agent"),
    eq(principalPermissionGrants.principalId, input.principalId),
    eq(principalPermissionGrants.permissionKey, INBOX_READ_PERMISSION),
  )).returning({ scope: principalPermissionGrants.scope });
  if (removed.length === 0) return false;
  await logActivity(tx, {
    companyId: input.companyId,
    actorType: "system",
    actorId: "membership_reactivation",
    action: "agent.inbox_read_grant_dropped_on_reactivation",
    entityType: "agent",
    entityId: input.principalId,
    details: { reason: "retained_inbox_read_not_restored_on_reactivation", previousStatus: input.previousStatus, hadScope: removed[0]!.scope !== null },
  });
  return true;
}

/**
 * The agent's own restriction: a low-trust policy (or one that cannot be read, which fails closed) on its
 * permissions. Low-trust runs are refused inbox:read, so while this holds a stored grant is dormant.
 */
export function agentIsRestricted(companyId: string, permissions: unknown): boolean {
  return resolveCoreTrustPreset({ companyId, agent: { companyId, permissions } }).kind !== "standard";
}

/**
 * A write that lifts an agent's restriction must not bring a dormant inbox:read grant back to life: nobody
 * re-granted it. Call inside the transaction of every writer of an agent's permissions, with the permissions
 * before and after. When the agent was restricted and no longer is, its inbox:read grant is deleted and the
 * reason logged. A write that leaves the restriction in place, or that restricts the agent, retires nothing.
 * Returns whether a grant was retired.
 */
export async function retireInboxReadWhenRestrictionLifted(
  tx: Db,
  input: { companyId: string; agentId: string; before: unknown; after: unknown; source: string },
): Promise<boolean> {
  if (!agentIsRestricted(input.companyId, input.before) || agentIsRestricted(input.companyId, input.after)) return false;
  const removed = await tx.delete(principalPermissionGrants).where(and(
    eq(principalPermissionGrants.companyId, input.companyId),
    eq(principalPermissionGrants.principalType, "agent"),
    eq(principalPermissionGrants.principalId, input.agentId),
    eq(principalPermissionGrants.permissionKey, INBOX_READ_PERMISSION),
  )).returning({ scope: principalPermissionGrants.scope });
  if (removed.length === 0) return false;
  await logActivity(tx, {
    companyId: input.companyId,
    actorType: "system",
    actorId: "restriction_lift",
    action: "agent.inbox_read_grant_retired_on_restriction_lift",
    entityType: "agent",
    entityId: input.agentId,
    details: { reason: "restriction_lifted_inbox_read_retired", source: input.source, hadScope: removed[0]!.scope !== null },
  });
  return true;
}
