import { and, eq, gt, inArray, isNull, lt, notInArray, sql } from "drizzle-orm";
import {
  companies,
  primaryAgentLinkActs as acts,
  primaryAgentLinkAuditEvents as audit,
  primaryAgentLinkSigningKeys as keys,
  primaryAgentLinks as links,
  type Db,
} from "@paperclipai/db";
import { conflict, tooManyRequests, unprocessable } from "../errors.js";

/** Walk the company directory, never a cross-company page of receipts or replay keys. */
export async function* linkCompanyIds(db: Db) {
  const batch = 100;
  let cursor: string | undefined;
  for (;;) {
    const rows: { id: string }[] = await db.select({ id: companies.id }).from(companies)
      .where(cursor ? gt(companies.id, cursor) : undefined).orderBy(companies.id).limit(batch);
    for (const row of rows) yield row.id;
    if (rows.length < batch) return;
    cursor = rows[rows.length - 1]!.id;
  }
}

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
const KEYS_PER_COMPANY = 32;
const RETIRED_KEY_HOLD_MS = 24 * 60 * 60 * 1000;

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

/** The request schema already bounds both login ids and the label. Check normalized origins and local actors too. */
export function boundedLinkField(value: string) {
  if (Buffer.byteLength(value) > 1024) {
    throw unprocessable("The link address or user id is too long.", { code: "link_field_too_long" });
  }
  return value;
}

/**
 * Count under the half lock (all affected halves for a switch), in the mutation's own transaction.
 * Limit opening, never closing. After 60 changes, each of the person's stop, the admin stop, an end and
 * an untrusted key can be recorded at most once: clearing any one requires another admitted change.
 * Each of the three switches has 60 changes of its own in a company, and can cut contact once more: a company's own switch
 * cannot use up the changes of the kill switch or the guard, which are the whole server's. Acts have their own admission per
 * direction; neither an exhausted control budget nor a burst of acts can deny the other its durable record.
 */
export async function admitLinkAudit(tx: Db, row: {
  companyId: string; linkId: string | null; event: string; reason?: string | null;
}) {
  // Check the entire insert payload in UTF-8. Never truncate an identity, request hash or outcome.
  if (Buffer.byteLength(JSON.stringify(row)) > 8192) {
    throw unprocessable("The link audit entry is too large.", { code: "link_audit_too_large" });
  }
  if (row.event === "act_sent" || row.event === "act_received") return;
  if (row.event === "link_stopped" || row.event === "acts_reissue_needed") return;
  if (row.linkId === null && row.reason === (row.event === "kill_switch_changed" ? "on" : "off")) return;

  const [full] = await tx.select({ id: audit.id }).from(audit).where(and(
    eq(audit.companyId, row.companyId),
    row.linkId === null ? and(isNull(audit.linkId), eq(audit.event, row.event)) : eq(audit.linkId, row.linkId),
    gt(audit.createdAt, sql`statement_timestamp() - interval '1 hour'`),
    notInArray(audit.event, ["act_sent", "act_received"]),
  )).offset(CHANGES_PER_HOUR - 1).limit(1);
  if (full) throw tooManyRequests("Too many link changes; try again later.", { code: "link_change_limit" });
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
