import { and, eq, gte, inArray, isNull, lt, sql } from "drizzle-orm";
import {
  activityLog,
  companies,
  primaryAgentLinkActs as acts,
  primaryAgentAccountLinks as claims,
  primaryAgentLinkAuditEvents as audit,
  primaryAgentLinkSigningKeys as keys,
  primaryAgentLinks as links,
  type Db,
} from "@paperclipai/db";
import { conflict, tooManyRequests, unprocessable } from "../errors.js";

const ACT_ROWS_PER_HALF = 50_000;
const ACT_ROWS_PER_COMPANY = 200_000;

/**
 * Both directions take this lock after the half lock and keep it through the audit insert.
 * Count in a separate statement so a waiter sees the last writer's commit. Count the audit
 * itself, not live receipts or current links: expiry, moves and ends never replenish a budget.
 */
export async function hasActAuditRoom(tx: Db, link: { companyId: string; id: string }) {
  const key = `primary-agent-link-act-audit:${link.companyId}`;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
  const [used] = await tx.select({
    company: sql<number>`count(*)::int`,
    half: sql<number>`count(*) filter (where ${audit.linkId} = ${link.id})::int`,
  }).from(audit).where(and(eq(audit.companyId, link.companyId), inArray(audit.event, ["act_sent", "act_received"])));
  return !!used && used.company < ACT_ROWS_PER_COMPANY && used.half < ACT_ROWS_PER_HALF;
}

/**
 * Whether the receiving half already holds this act, asked under the half lock and before the budget. Its receipt and
 * its audit row commit together, and the audit row outlives the receipt; either one answers a repeat with no new row.
 */
export async function holdsReceivedAct(tx: Db, link: { companyId: string; id: string }, actId: string) {
  const [receipt] = await tx.select({ id: acts.id }).from(acts).where(and(eq(acts.companyId, link.companyId),
    eq(acts.linkId, link.id), eq(acts.direction, "inbound"), eq(acts.actId, actId))).limit(1);
  if (receipt) return true;
  const [event] = await tx.select({ id: audit.id }).from(audit).where(and(eq(audit.companyId, link.companyId),
    eq(audit.linkId, link.id), eq(audit.event, "act_received"), eq(audit.actId, actId))).limit(1);
  return !!event;
}

const HALVES_PER_PEER_COMPANY = 256;
const HALVES_PER_COMPANY = 1024;
const CHANGES_PER_HOUR = 60;
const CHANGES_IN_ALL = 4096;
const LINK_FIELD_BYTES = 1024;
const KEYS_PER_COMPANY = 32;
const RETIRED_KEY_HOLD_MS = 24 * 60 * 60 * 1000;
const CLAIMS_PER_PERSON = 64;
const EXPIRED_CLAIM_HOLD_MS = 24 * 60 * 60 * 1000;
/** Changes by people and admins, and recorded ends. What messages record is bounded by the messages' own rules and never counts here. */
const CHANGES = [
  "link_made", "link_remade", "link_reissued", "link_restarted", "link_stopped",
  "company_setting_changed", "kill_switch_changed", "links_enabled_changed",
];

/**
 * What concerns the whole server (a switch, a start) still goes company by company: no read or write of links runs without
 * naming its company. Always in this order, so two such passes never wait for each other.
 */
export async function linkCompanyIds(db: Pick<Db, "select">, from?: string): Promise<string[]> {
  const rows = await db.select({ id: companies.id }).from(companies)
    .where(from ? gte(companies.id, from) : undefined).orderBy(companies.id);
  return rows.map((row) => row.id);
}

/** Called under the company lock, only for a new half. A move, stop or end never frees a slot. */
export async function requireLinkSlot(tx: Db, companyId: string, peerCompanyId: string) {
  const [used] = await tx.select({
    total: sql<number>`count(*)::int`,
    peer: sql<number>`count(*) filter (where ${links.peerCompanyId} = ${peerCompanyId})::int`,
  }).from(links).where(eq(links.companyId, companyId));
  if (used && (used.total >= HALVES_PER_COMPANY || used.peer >= HALVES_PER_PEER_COMPANY)) {
    throw conflict("The company has reached its link limit.", { code: "link_limit" });
  }
}

/**
 * Called under the company lock, only for a new claim: a person names the other company themselves, so each name would be one
 * more row. Claims that nobody used go a day after they expire.
 */
export async function requireClaimSlot(tx: Db, companyId: string, userId: string, at: Date) {
  const own = and(eq(claims.companyId, companyId), eq(claims.userId, userId));
  await tx.delete(claims).where(and(own, isNull(claims.acceptedAt), lt(claims.claimExpiresAt, new Date(at.getTime() - EXPIRED_CLAIM_HOLD_MS)),
    sql`not exists (select 1 from ${links} where ${links.companyId} = ${claims.companyId} and ${links.accountLinkId} = ${claims.id})`));
  const [full] = await tx.select({ id: claims.id }).from(claims).where(own).offset(CLAIMS_PER_PERSON - 1).limit(1);
  if (full) throw conflict("You have reached the limit of link codes; use one, or try again tomorrow.", { code: "link_limit" });
}

/** The request schema already bounds both login ids and the label. Check normalized origins and local actors too. */
export function boundedLinkField(value: string) {
  if (Buffer.byteLength(value) > LINK_FIELD_BYTES) {
    throw unprocessable("The link address or user id is too long.", { code: "link_field_too_long" });
  }
  return value;
}

// A cutoff must fit even for an unusually long session id. The activity already records the full id
// in this transaction. Use a receipt for reference-shaped ids too, so users cannot name another receipt.
const ACTIVITY_REF = /^activity:[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/;

export function linkCutoffActorId(userId: string, activityId: string) {
  return Buffer.byteLength(userId) > LINK_FIELD_BYTES || ACTIVITY_REF.test(userId) ? `activity:${activityId}` : userId;
}

/** Resolve only cutoff receipts for this company and the matching half or company setting. */
export async function linkCutoffActors(db: Db, companyId: string, actorIds: string[]) {
  const ids = actorIds.filter((id) => ACTIVITY_REF.test(id)).map((id) => id.slice("activity:".length));
  const receipts = ids.length ? await db.select({
    id: activityLog.id, actorId: activityLog.actorId, action: activityLog.action, entityId: activityLog.entityId,
  }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.actorType, "user"), inArray(activityLog.id, ids),
  )) : [];
  const byRef = new Map(receipts.map((row) => [`activity:${row.id}`, row]));
  return (actorId: string, linkId: string | null) => {
    const receipt = byRef.get(actorId);
    const action = linkId ? "primary_agent_link.stopped" : "company.primary_agents_cross_company_updated";
    return receipt?.action === action && receipt.entityId?.toLowerCase() === (linkId ?? companyId).toLowerCase() ? receipt.actorId : actorId;
  };
}

/**
 * Count under the half lock (all affected halves for a switch), in the mutation's own transaction.
 * Count 60 changes per hour separately for the person's stop and restart and for admin changes
 * (including recorded ends) on each half. Stops and ends count but always go through. At capacity
 * each stop, an end and an untrusted key can occur once more: clearing one needs an admitted change.
 * Each of the three switches has 60 changes of its own in a company, and can cut contact once more: a company's own switch
 * cannot use up the changes of the kill switch or the guard, which are the whole server's.
 * Each of these allowances also ends for good at 4096 changes. Nothing is deleted to make room: what is stored for a half, and
 * for a company's switches, has a fixed upper bound. Past it a change that allows contact is refused, and cutting it still works.
 */
export async function admitLinkAudit(tx: Db, row: {
  companyId: string; linkId: string | null; event: string; reason?: string | null; stopKind?: string | null;
}) {
  // Check the entire insert payload in UTF-8. Never truncate an identity, request hash or outcome.
  if (Buffer.byteLength(JSON.stringify(row)) > 8192) {
    throw unprocessable("The link audit entry is too large.", { code: "link_audit_too_large" });
  }
  if (!CHANGES.includes(row.event) || row.event === "link_stopped") return;
  if (row.linkId === null && row.reason === (row.event === "kill_switch_changed" ? "on" : "off")) return;

  const personal = and(inArray(audit.event, ["link_stopped", "link_restarted"]), eq(audit.stopKind, "person"));
  const [used] = await tx.select({
    hour: sql<number>`count(*) filter (where ${audit.createdAt} > statement_timestamp() - interval '1 hour')::int`,
    all: sql<number>`count(*)::int`,
  }).from(audit).where(and(
    eq(audit.companyId, row.companyId),
    row.linkId === null ? and(isNull(audit.linkId), eq(audit.event, row.event)) : eq(audit.linkId, row.linkId),
    // IS NOT TRUE keeps maintenance rows with a null stop kind in the admin count.
    row.linkId === null ? undefined
      : row.event === "link_restarted" && row.stopKind === "person" ? personal : sql`(${personal}) is not true`,
    inArray(audit.event, CHANGES),
  ));
  if (used && used.all >= CHANGES_IN_ALL) {
    throw conflict("This link or switch has reached its limit of recorded changes.", { code: "link_limit" });
  }
  if (used && used.hour >= CHANGES_PER_HOUR) throw tooManyRequests("Too many link changes; try again later.", { code: "link_change_limit" });
}

/**
 * The signing ring is shared by all halves in a company. Its first use and every rotation hold the
 * company lock. Only keys already retired for a full day may go: well beyond the statement window
 * and key-set cache, in addition to any time spent retiring. Keep one slot for an emergency.
 */
export async function requireLinkKeySlot(tx: Db, companyId: string, at: Date, status: "next" | "active") {
  await tx.delete(keys).where(and(eq(keys.companyId, companyId), eq(keys.status, "retired"),
    lt(keys.statusChangedAt, new Date(at.getTime() - RETIRED_KEY_HOLD_MS))));
  const limit = status === "next" ? KEYS_PER_COMPANY - 1 : KEYS_PER_COMPANY;
  const [full] = await tx.select({ id: keys.id }).from(keys).where(eq(keys.companyId, companyId)).offset(limit - 1).limit(1);
  if (full) throw tooManyRequests("Too many recent link key rotations; try again later.", { code: "link_key_limit" });
}
