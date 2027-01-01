import { randomBytes, randomUUID } from "node:crypto";
import { and, desc, eq, gt, inArray, isNull, ne, or, sql } from "drizzle-orm";
import {
  companies,
  companyMemberships,
  primaryAgentAccountLinks,
  type personLinks,
  primaryAgentLinkAuditEvents,
  primaryAgentLinks,
  userCompanyPreferences,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  type CreateAccountLinkClaim,
  type MakeOwnAccountLink,
  type MakeOwnAccountLinkResult,
  type MakePrimaryAgentLink,
  type MakePrimaryAgentLinkResult,
  type PrimaryAgentLink,
  type PrimaryAgentLinkAuditEvent,
  type PrimaryAgentLinkAuditEventType,
  type PrimaryAgentLinkBlock,
  type PrimaryAgentLinkEndedReason,
  type PrimaryAgentLinkForPerson,
  type PrimaryAgentLinkPeerRefusal,
  type PrimaryAgentLinkRunningWork,
  type PrimaryAgentLinkState,
  type PrimaryAgentLinkStopKind,
} from "@paperclipai/shared";
import { conflict, forbidden, HttpError, notFound, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { companyPress, type CompanyPress } from "./person-link-companies.js";
import { instanceSettingsService } from "./instance-settings.js";
import { admitLinkAudit, boundedLinkField, linkCompanyIds, linkCutoffActorId, linkCutoffActors, requireClaimSlot, requireLinkSlot } from "./primary-agent-link-storage.js";
import { setPrimaryAgentLinkSettingsAfterCommitHook, setPrimaryAgentLinkSettingsSwitchHook } from "./primary-agent-link-settings-hook.js";
import {
  PrimaryAgentLinkTrustError,
  attachedHalf,
  evictPrimaryAgentLinkKeySetCache,
  primaryAgentLinkIssuer,
  primaryAgentLinkOrigin,
  primaryAgentLinkOwnOrigin,
  primaryAgentLinkServerApproved,
  registerPrimaryAgentAccountLinkExchangeHandler,
  registerPrimaryAgentLinkExchangeKind,
  sendPrimaryAgentLinkEnvelope,
  sha256Hex,
  setPrimaryAgentLinkContactGate,
  type PrimaryAgentLinkExchangeAnswer,
  type PrimaryAgentLinkRow,
} from "./primary-agent-link-trust.js";

export type { PrimaryAgentLinkRow } from "./primary-agent-link-trust.js";

/**
 * Links between a person's primary agents in two companies: the halves, their stops and their stop history.
 *
 * Every stop, end, restart, re-bind and switch change advances the half's stop generation in the same
 * transaction. A half's two generations (its own, the other half's last stated one) are confirmed only by a
 * signed `hello` exchange at the current generation. Work queued for a link binds to the generations it was accepted
 * on and may be sent only while they are still the confirmed ones; the receiver checks them again.
 */

/** Who did it, for the audit and the activity row. */
export type PrimaryAgentLinkActor = { actorType: "user" | "agent" | "system"; actorId: string };
const SYSTEM_ACTOR: PrimaryAgentLinkActor = { actorType: "system", actorId: "primary-agent-link" };
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** A make or re-bind whose person and other company, or remote login, is taken: answered 409 with the link that exists. */
export class PrimaryAgentLinkConflict extends Error {
  readonly code = CODES.peerConflict;
  /** Null when the half belongs to someone else than the person who asks: they learn that it is taken, not whose it is. */
  constructor(readonly link: PrimaryAgentLink | null) {
    super("A link for this person and this other company, or for this remote login, already exists.");
  }
}

export interface PrimaryAgentLinkEvaluation {
  /** True only when no block applies: the half may send and receive now. */
  usable: boolean;
  blocks: PrimaryAgentLinkBlock[];
  /** The person's current primary agent when it is still the one the half is bound to, else null. */
  primaryAgentId: string | null;
  /** True when both generations (this half's and the other's) were confirmed at the current generation. */
  pairConfirmed: boolean;
  link: PrimaryAgentLinkRow;
}

export type PrimaryAgentLinkAuditInput = {
  companyId: string;
  linkId: string | null;
  event: PrimaryAgentLinkAuditEventType;
  direction?: "outbound" | "inbound" | null;
  userId?: string | null;
  primaryAgentId?: string | null;
  messageId?: string | null;
  inReplyToMessageId?: string | null;
  claimedMessageId?: string | null;
  result?: string | null;
  reason?: string | null;
  wakeRequestId?: string | null;
  stopKind?: PrimaryAgentLinkStopKind | null;
  localGeneration?: number | null;
  peerGeneration?: number | null;
} & PrimaryAgentLinkActor;

/**
 * Appends one audit row. Never text, a key or a signed statement. A settlement (`message_sent`,
 * `message_received`) is written once per link, direction and message; a second one is refused by the
 * database, so a delivered message never gains a second outcome.
 */
export async function recordPrimaryAgentLinkAudit(tx: Db, row: PrimaryAgentLinkAuditInput) {
  await admitLinkAudit(tx, row);
  await tx.insert(primaryAgentLinkAuditEvents).values({
    // The transaction may have waited for the half. Count from the write, not the transaction start.
    createdAt: sql`clock_timestamp()`,
    companyId: row.companyId,
    linkId: row.linkId,
    event: row.event,
    direction: row.direction ?? null,
    userId: row.userId ?? null,
    primaryAgentId: row.primaryAgentId ?? null,
    messageId: row.messageId ?? null,
    inReplyToMessageId: row.inReplyToMessageId ?? null,
    claimedMessageId: row.claimedMessageId ?? null,
    result: row.result ?? null,
    reason: row.reason ?? null,
    wakeRequestId: row.wakeRequestId ?? null,
    stopKind: row.stopKind ?? null,
    localGeneration: row.localGeneration ?? null,
    peerGeneration: row.peerGeneration ?? null,
    actorType: row.actorType,
    actorId: row.actorId,
  });
}

/**
 * Called in the transaction of every generation change (a stop, an end, a restart, a re-bind, a switch change),
 * with the halves it touches, so a layer that holds waiting work (the message outbox) cancels what was bound to
 * the old generations in the same transaction.
 */
export type PrimaryAgentLinkStopHandler = (tx: Db, input: { companyId: string; linkIds: string[]; reason: string }) => Promise<void>;
const stopHandlers: PrimaryAgentLinkStopHandler[] = [];
export function registerPrimaryAgentLinkStopHandler(handler: PrimaryAgentLinkStopHandler) {
  if (!stopHandlers.includes(handler)) stopHandlers.push(handler);
}

/**
 * Advances the stop generation of these halves of one company and stops their waiting work, in the caller's
 * transaction. The write and the stop handlers are scoped by the company: an id of another company changes nothing.
 */
async function advanceGenerations(
  tx: Db,
  companyId: string,
  linkIds: string[],
  reason: string,
  options: { clearConfirmation?: boolean } = {},
) {
  if (linkIds.length === 0) return;
  await tx.update(primaryAgentLinks).set({
    stopGeneration: sql`${primaryAgentLinks.stopGeneration} + 1`,
    ...(options.clearConfirmation ? { confirmedGeneration: null, peerGeneration: null, peerConfirmedAt: null } : {}),
    updatedAt: new Date(),
  }).where(and(eq(primaryAgentLinks.companyId, companyId), inArray(primaryAgentLinks.id, linkIds)));
  for (const handler of stopHandlers) await handler(tx, { companyId, linkIds, reason });
}

/** One half by its id, and only within the company it is served for: no read or write reaches it by id alone. */
function halfIn(companyId: string, linkId: string) {
  return and(eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.id, linkId));
}

type LinkSettings = { enabled: boolean; killSwitchOn: boolean };

/** The instance guard (off by default) and the kill switch: two columns of the settings row, read as they are now. */
async function readLinkSettings(db: Db): Promise<LinkSettings> {
  const { enabled, stopped } = await instanceSettingsService(db).getLinkSwitches();
  return { enabled, killSwitchOn: stopped };
}

/** The company's own setting (on by default): read live, never written onto a link. */
export async function companyAllowsPrimaryAgentLinks(db: Db, companyId: string): Promise<boolean> {
  const [row] = await db.select({ enabled: companies.primaryAgentsCrossCompanyEnabled })
    .from(companies).where(eq(companies.id, companyId));
  return row?.enabled === true;
}

/** The server's kill switch. The guard being off pauses every link the same way (`primaryAgentLinksEnabled`). */
export async function primaryAgentLinksKillSwitchOn(db: Db): Promise<boolean> {
  return (await readLinkSettings(db)).killSwitchOn;
}

/** The instance guard `enablePrimaryAgentLinks`: off until an instance admin turns it on; off serves nothing about links. */
export async function primaryAgentLinksEnabled(db: Db): Promise<boolean> {
  return (await readLinkSettings(db)).enabled;
}

/** Contact is on for a company when the guard is on, the kill switch off and the company's setting on. */
async function contactOn(db: Db, companyId: string, settings?: LinkSettings) {
  const current = settings ?? await readLinkSettings(db);
  return current.enabled && !current.killSwitchOn && await companyAllowsPrimaryAgentLinks(db, companyId);
}

async function membershipStatus(db: Db, companyId: string, userId: string): Promise<string | null> {
  const [row] = await db.select({ status: companyMemberships.status }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, companyId),
    eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.principalId, userId),
  )).limit(1);
  return row?.status ?? null;
}

async function currentPrimaryAgentId(db: Db, companyId: string, userId: string): Promise<string | null> {
  const [row] = await db.select({ primaryAgentId: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId)));
  return row?.primaryAgentId ?? null;
}

/**
 * Whether the agent is this person's primary agent in a company whose primary agents may have links now. It says nothing
 * about a link: the answer is the same with one, several or none.
 */
export async function mayHavePrimaryAgentLinks(db: Db, companyId: string, userId: string, agentId: string): Promise<boolean> {
  return await contactOn(db, companyId) && await currentPrimaryAgentId(db, companyId, userId) === agentId;
}

/** The current checks every effective bind (a make, a remake, a move, or a person's own link) must pass. */
async function assertBindable(tx: Db, companyId: string, userId: string, settings: LinkSettings) {
  if (!settings.enabled) throw unprocessable("Primary agent links are not enabled on this server.", { code: CODES.linksDisabled });
  // The membership first: someone outside the company does not learn how it is set.
  if (await membershipStatus(tx, companyId, userId) !== "active") {
    throw unprocessable("That person is not an active member of this company.", { code: CODES.memberInactive });
  }
  if (!await companyAllowsPrimaryAgentLinks(tx, companyId)) {
    throw unprocessable("This company's setting for primary agents across companies is off.", { code: CODES.companySettingOff });
  }
  if (settings.killSwitchOn) throw unprocessable("Primary agent links are stopped on this server.", { code: CODES.killSwitchOn });
  const current = await currentPrimaryAgentId(tx, companyId, userId);
  if (!current) throw unprocessable("That person has no primary agent in this company.", { code: CODES.noPrimaryAgent });
  return current;
}

/** Records a stored end on a half (once), advances its generation and writes its audit row, in the caller's transaction. */
async function recordEnd(tx: Db, row: PrimaryAgentLinkRow, reason: PrimaryAgentLinkEndedReason, at: Date) {
  const [updated] = await tx.update(primaryAgentLinks)
    .set({ endedAt: at, endedReason: reason, updatedAt: at })
    .where(and(halfIn(row.companyId, row.id), reason === "account_unlinked" ? attachedHalf : isNull(primaryAgentLinks.endedReason)))
    .returning();
  if (!updated) return row;
  await advanceGenerations(tx, row.companyId, [row.id], reason);
  await recordPrimaryAgentLinkAudit(tx, {
    companyId: row.companyId, linkId: row.id, event: "link_stopped", stopKind: reason, reason,
    userId: row.userId, primaryAgentId: row.primaryAgentId, localGeneration: updated.stopGeneration + 1, ...SYSTEM_ACTOR,
  });
  await persistActivity(tx, {
    companyId: row.companyId, ...SYSTEM_ACTOR, action: "primary_agent_link.ended",
    entityType: "primary_agent_link", entityId: row.id, details: { stopKind: reason },
  });
  const [after] = await tx.select().from(primaryAgentLinks).where(halfIn(row.companyId, row.id));
  return after ?? updated;
}

async function evaluateRow(
  db: Db,
  row: PrimaryAgentLinkRow,
  options: { record: boolean; settings?: LinkSettings },
): Promise<PrimaryAgentLinkEvaluation> {
  let link = row;
  const blocks: PrimaryAgentLinkBlock[] = [];
  const settings = options.settings ?? await readLinkSettings(db);
  const membership = await membershipStatus(db, link.companyId, link.userId);
  const current = await currentPrimaryAgentId(db, link.companyId, link.userId);
  let endedReason = link.endedReason;
  if (!endedReason && membership === "archived") {
    endedReason = "membership_ended";
    if (options.record) link = await recordEnd(db, link, endedReason, new Date());
  }
  if (!endedReason && membership === "active" && current !== link.primaryAgentId) {
    endedReason = "primary_agent_replaced";
    if (options.record) link = await recordEnd(db, link, endedReason, new Date());
  }
  if (link.personStoppedAt) blocks.push("person_stopped");
  if (link.adminStoppedAt) blocks.push("admin_stopped");
  if (endedReason) blocks.push(endedReason);
  if (!settings.enabled) blocks.push("links_disabled");
  if (settings.killSwitchOn) blocks.push("kill_switch_on");
  if (!await companyAllowsPrimaryAgentLinks(db, link.companyId)) blocks.push("company_setting_off");
  if (!endedReason && membership !== "active") blocks.push("member_inactive");
  if (!endedReason && membership === "active" && !current) blocks.push("no_primary_agent");
  if (link.reissueNeededAt) blocks.push("needs_reissue");
  if (!link.localIssuer.startsWith(link.peerServer + "/") && !primaryAgentLinkServerApproved(db, link.peerServer)) {
    blocks.push("server_not_listed");
  }
  return {
    usable: blocks.length === 0,
    blocks,
    primaryAgentId: !endedReason && current && current === link.primaryAgentId ? current : null,
    pairConfirmed: link.peerGeneration !== null && link.confirmedGeneration === link.stopGeneration,
    link,
  };
}

/**
 * The state of one half, computed now: its stored stops, the live switches (guard, kill switch, company
 * setting), the person's membership and current primary agent, and its stop history. With `lock` it holds the
 * half's row lock and records an end it finds (an archived membership, a replaced primary agent); pass
 * `record: false` to only read. Returns null when no such half exists.
 */
export async function evaluatePrimaryAgentLink(
  tx: Db,
  companyId: string,
  linkId: string,
  options: { lock?: boolean; record?: boolean } = {},
): Promise<PrimaryAgentLinkEvaluation | null> {
  if (!UUID.test(linkId) || !UUID.test(companyId)) return null;
  const query = tx.select().from(primaryAgentLinks).where(halfIn(companyId, linkId));
  const [row] = options.lock ? await query.for("update") : await query;
  if (!row) return null;
  return evaluateRow(tx, row, { record: options.record ?? options.lock === true });
}

function coarseRefusal(blocks: PrimaryAgentLinkBlock[]): PrimaryAgentLinkPeerRefusal {
  return blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block)) ? "stopped" : "paused";
}

function stateOf(link: PrimaryAgentLinkRow, blocks: PrimaryAgentLinkBlock[]): PrimaryAgentLinkState {
  if (blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block))) return "stopped";
  if (blocks.some((block) => block !== "needs_reissue")) return "paused";
  if (blocks.includes("needs_reissue")) return "needs_reissue";
  if (link.peerRefusal) return link.peerRefusal;
  if (link.peerGeneration === null || link.confirmedGeneration !== link.stopGeneration) return "waiting_for_peer";
  return "open";
}

function stoppedByOf(link: PrimaryAgentLinkRow, blocks: PrimaryAgentLinkBlock[]): { kind: PrimaryAgentLinkStopKind; at: Date } | null {
  if (link.personStoppedAt) return { kind: "person", at: link.personStoppedAt };
  if (link.adminStoppedAt) return { kind: "admin", at: link.adminStoppedAt };
  if (link.endedReason && link.endedAt) return { kind: link.endedReason, at: link.endedAt };
  const computedEnd = blocks.find((block): block is PrimaryAgentLinkEndedReason =>
    block === "membership_ended" || block === "primary_agent_replaced" || block === "account_unlinked");
  return computedEnd ? { kind: computedEnd, at: new Date() } : null;
}

const iso = (value: Date | null | undefined) => value ? value.toISOString() : null;

async function adminView(db: Db, evaluation: PrimaryAgentLinkEvaluation): Promise<PrimaryAgentLink> {
  const { link, blocks } = evaluation;
  const admin = link.adminStoppedByUserId;
  let byUserId = admin;
  if (admin?.startsWith("activity:")) {
    // An inherited stop may refer to the original half's activity receipt.
    // Only resolve against a member of this exact group with the same receipt.
    const resolve = await linkCutoffActors(db, link.companyId, [admin]);
    const sources = await db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
      groupOf(link), eq(primaryAgentLinks.adminStoppedByUserId, admin),
    ));
    for (const source of sources) {
      byUserId = resolve(admin, source.id);
      if (byUserId !== admin) break;
    }
  }
  const stoppedBy = stoppedByOf(link, blocks);
  return {
    id: link.id,
    companyId: link.companyId,
    userId: link.userId,
    primaryAgentId: link.primaryAgentId,
    peer: { server: link.peerServer, companyId: link.peerCompanyId, userId: link.peerUserId },
    checkedAt: link.checkedAt.toISOString(),
    state: stateOf(link, blocks),
    blocks,
    stops: {
      person: link.personStoppedAt ? { at: link.personStoppedAt.toISOString() } : null,
      admin: link.adminStoppedAt ? { at: link.adminStoppedAt.toISOString(), byUserId } : null,
      ended: link.endedReason && link.endedAt ? { reason: link.endedReason, at: link.endedAt.toISOString() } : null,
    },
    stoppedBy: stoppedBy?.kind ?? null,
    stoppedAt: stoppedBy ? stoppedBy.at.toISOString() : null,
    peerConfirmedAt: iso(link.peerConfirmedAt),
    peerRefusal: link.peerRefusal ?? null,
    peerRefusalAt: iso(link.peerRefusalAt),
    exchange: {
      confirmations: link.confirmCount,
      lastConfirmedAt: iso(link.lastConfirmedAt),
      peerRefusals: link.peerRefusalCount,
      lastPeerRefusalAt: iso(link.peerRefusalAt),
      lastPeerRefusalGeneration: link.peerRefusalGeneration,
      refusalsHere: link.inboundRefusalCount,
      lastRefusalHereAt: iso(link.lastInboundRefusalAt),
      lastRefusalHereReason: link.lastInboundRefusalReason,
      lastRefusalHereGenerations: link.lastInboundRefusalAt
        ? { local: link.lastInboundRefusalGeneration, peer: link.lastInboundRefusalPeerGeneration } : null,
      reissuesNeeded: link.reissueNeededCount,
    },
    stopGeneration: link.stopGeneration,
    peerGeneration: link.peerGeneration,
    pairConfirmed: evaluation.pairConfirmed,
    reissueNeeded: link.reissueNeededAt !== null,
    reissueReason: link.reissueReason,
    threadIssueId: link.threadIssueId,
    madeBy: link.madeByUserId,
    madeByKind: link.madeByKind,
    accountLinkId: link.accountLinkId,
    madeAt: link.madeAt.toISOString(),
    updatedAt: link.updatedAt.toISOString(),
  };
}

/**
 * What a link's messages started here, for the person's own view (the messaging layer registers it): local runs
 * woken by a link message, by half. Never anything about the other company's work.
 */
export type PrimaryAgentLinkRunningWorkReader = (db: Db, companyId: string, linkIds: string[]) => Promise<Map<string, PrimaryAgentLinkRunningWork[]>>;
let runningWorkReader: PrimaryAgentLinkRunningWorkReader | null = null;
/** Whether the agent here has reached its limit of answers without a word from its person (the message layer knows). */
export type PrimaryAgentLinkWaitsForPersonReader = (db: Db, link: PrimaryAgentLinkRow) => Promise<boolean>;
let waitsForPersonReader: PrimaryAgentLinkWaitsForPersonReader | null = null;
export function registerPrimaryAgentLinkWaitsForPersonReader(reader: PrimaryAgentLinkWaitsForPersonReader) {
  waitsForPersonReader = reader;
}
export function registerPrimaryAgentLinkRunningWorkReader(reader: PrimaryAgentLinkRunningWorkReader) {
  runningWorkReader = reader;
}

function personView(evaluation: PrimaryAgentLinkEvaluation): PrimaryAgentLinkForPerson {
  const { link, blocks } = evaluation;
  return {
    id: link.id,
    companyId: link.companyId,
    peerCompanyLabel: link.peerCompanyLabel,
    state: stateOf(link, blocks),
    blocks,
    stoppedBy: stoppedByOf(link, blocks)?.kind ?? null,
    peerRefusal: link.peerRefusal ?? null,
    canRestart: link.endedReason !== "account_unlinked" && link.personStoppedAt !== null,
    canStop: link.personStoppedAt === null,
    threadIssueId: link.threadIssueId,
    peerConfirmedAt: iso(link.peerConfirmedAt),
    lastConfirmedAt: iso(link.lastConfirmedAt),
    runningWork: null,
  };
}

function auditView(row: typeof primaryAgentLinkAuditEvents.$inferSelect): PrimaryAgentLinkAuditEvent {
  return {
    id: row.id,
    companyId: row.companyId,
    linkId: row.linkId,
    event: row.event as PrimaryAgentLinkAuditEventType,
    direction: row.direction ?? null,
    userId: row.userId,
    primaryAgentId: row.primaryAgentId,
    messageId: row.messageId,
    inReplyToMessageId: row.inReplyToMessageId,
    result: row.result,
    reason: row.reason,
    claimedMessageId: row.claimedMessageId,
    wakeRequestId: row.wakeRequestId,
    stopKind: row.stopKind as PrimaryAgentLinkStopKind | null,
    localGeneration: row.localGeneration,
    peerGeneration: row.peerGeneration,
    actorType: row.actorType,
    actorId: row.actorId,
    createdAt: row.createdAt.toISOString(),
  };
}

async function linkActivity(tx: Db, link: PrimaryAgentLinkRow, actor: PrimaryAgentLinkActor, action: string, details?: Record<string, unknown>) {
  // The entity is the half; the activity names nothing about the other company. Company feeds hide it.
  return persistActivity(tx, {
    companyId: link.companyId, actorType: actor.actorType, actorId: actor.actorId, action,
    entityType: "primary_agent_link", entityId: link.id, details: details ?? null,
  });
}

function publishAll(publications: Array<ActivityPublication | null | undefined>) {
  for (const publication of publications) if (publication) publishActivity(publication);
}

/**
 * Called inside the transaction that ends a person's role in a company (`membership_ended`) or changes their
 * primary agent (`primary_agent_replaced`: ends only the halves bound to another agent than the current one).
 * Never clears a stored end. Every call checks again as well, so a path that was missed still stops the link at
 * its next use. Returns the ids of the halves it ended.
 */
export async function endPrimaryAgentLinksFor(tx: Db, companyId: string, userId: string, reason: PrimaryAgentLinkEndedReason): Promise<string[]> {
  const rows = await tx.select().from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, userId), isNull(primaryAgentLinks.endedReason),
  )).for("update");
  if (rows.length === 0) return [];
  const current = reason === "primary_agent_replaced" ? await currentPrimaryAgentId(tx, companyId, userId) : null;
  const ended: string[] = [];
  const at = new Date();
  for (const row of rows) {
    if (reason === "primary_agent_replaced" && row.primaryAgentId === current) continue;
    await recordEnd(tx, row, reason, at);
    ended.push(row.id);
  }
  return ended;
}

/**
 * Called inside the transaction of a real change to a person's membership status in a company. Archived ends
 * their halves (`membership_ended`); any other change (suspended, pending, active again) is a live pause or its
 * end and advances their halves' generations. Reactivation never clears a stored end.
 */
export async function onPrimaryAgentLinkMembershipChanged(tx: Db, companyId: string, userId: string, status: string) {
  if (status === "archived") return endPrimaryAgentLinksFor(tx, companyId, userId, "membership_ended");
  const rows = await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, userId),
  )).for("update");
  await advanceGenerations(tx, companyId, rows.map((row) => row.id), `membership_${status}`);
  return rows.map((row) => row.id);
}

export type PrimaryAgentLinkSwitchChange = {
  kind: "kill_switch" | "links_enabled" | "company_setting";
  /** The switch's new value: for the kill switch, true means links are stopped. */
  on: boolean;
  actor?: PrimaryAgentLinkActor;
};

/**
 * Called in the transaction of a change to a live switch: the company setting (`companyId`), or the kill switch
 * or the instance guard (`null`, every company). Advances the generation of every half it touches, stops their
 * waiting work and writes one audit row per company that has halves. Nothing else is written onto a half.
 * Returns the ids of the halves it touched; after the commit, `announcePrimaryAgentLinksAfterSwitch` says `hello`,
 * in bounded batches, to the other half of each one that is usable again (no notice goes out while contact is off).
 */
export async function onPrimaryAgentLinkSwitchChanged(
  tx: Db,
  companyId: string | null,
  change: PrimaryAgentLinkSwitchChange = { kind: companyId ? "company_setting" : "kill_switch", on: true },
): Promise<string[]> {
  const rows: Array<{ id: string; companyId: string }> = [];
  for (const id of companyId ? [companyId] : await linkCompanyIds(tx)) {
    rows.push(...await tx.select({ id: primaryAgentLinks.id, companyId: primaryAgentLinks.companyId }).from(primaryAgentLinks)
      .where(eq(primaryAgentLinks.companyId, id)).orderBy(primaryAgentLinks.id).for("update"));
  }
  if (change.kind === "kill_switch" && change.on) evictPrimaryAgentLinkKeySetCache();
  if (rows.length === 0) return [];
  const event: PrimaryAgentLinkAuditEventType = change.kind === "company_setting" ? "company_setting_changed"
    : change.kind === "links_enabled" ? "links_enabled_changed" : "kill_switch_changed";
  const actor = change.actor ?? SYSTEM_ACTOR;
  // Grouped by company: each company's halves advance, and are audited, under that company's own predicate.
  for (const company of new Set(rows.map((row) => row.companyId))) {
    await advanceGenerations(tx, company, rows.filter((row) => row.companyId === company).map((row) => row.id), event);
    await recordPrimaryAgentLinkAudit(tx, { companyId: company, linkId: null, event, reason: change.on ? "on" : "off", ...actor });
  }
  return rows.map((row) => row.id);
}

setPrimaryAgentLinkSettingsSwitchHook(async (tx, change) => {
  await onPrimaryAgentLinkSwitchChanged(tx, null, { kind: change.kind, on: change.on });
});

// After a real change commits: contact is allowed again when the kill switch turned off or the guard turned on.
setPrimaryAgentLinkSettingsAfterCommitHook(async (db, change) => {
  if (change.kind === "kill_switch" ? change.on : !change.on) return;
  // The change is saved: a failed notice never fails it (the other halves learn at their next call).
  await announcePrimaryAgentLinksAfterSwitch(db, null).catch((error) => {
    logger.warn({ err: error instanceof Error ? error.name : "Error" }, "primary agent link hello after a switch failed");
  });
});

// Before the exchange reads a key set or verifies anything: is contact on here for this half's company?
setPrimaryAgentLinkContactGate(async (db, companyId) => (await contactOn(db, companyId)) ? null : "paused");


async function markReissueNeeded(db: Db, link: PrimaryAgentLinkRow, reason: string) {
  await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    // Kept on the half (the flag, its reason and a count), not as an audit row: the audit holds acts by people.
    const [updated] = await tx.update(primaryAgentLinks)
      .set({
        reissueNeededAt: new Date(), reissueReason: reason,
        reissueNeededCount: sql`${primaryAgentLinks.reissueNeededCount} + 1`, updatedAt: new Date(),
      })
      .where(and(halfIn(link.companyId, link.id), isNull(primaryAgentLinks.reissueNeededAt)))
      .returning();
    if (!updated) return;
    await advanceGenerations(tx, link.companyId, [link.id], "needs_reissue", { clearConfirmation: true });
  });
}

/**
 * Records what the other half answered to a `hello` this half sent at generation `sentGeneration`. A success
 * confirms both generations (this one, the other's stated one) only if this half's generation has not moved
 * since; a refusal (`stopped`, `paused`, `stale_generation`) unconfirms it and is kept for display; a refused
 * statement twice in a row marks the half "needs re-issue". A transient failure changes nothing.
 */
export async function recordPrimaryAgentLinkPeerAnswer(db: Db, link: PrimaryAgentLinkRow, sentGeneration: number, answer: PrimaryAgentLinkExchangeAnswer) {
  const code = typeof answer.json.code === "string" ? answer.json.code : null;
  const peerGeneration = typeof answer.json.generation === "number" && Number.isInteger(answer.json.generation)
    ? answer.json.generation as number : null;
  if (answer.status === 200 && peerGeneration !== null) {
    await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      const [row] = await tx.select().from(primaryAgentLinks).where(halfIn(link.companyId, link.id)).for("update");
      if (!row) return;
      const now = new Date();
      // An answer that verified ends a run of refused statements.
      const reset = row.assertionRefusalCount !== 0 ? { assertionRefusalCount: 0 } : null;
      const confirms = row.stopGeneration === sentGeneration
        && !(row.peerGeneration !== null && peerGeneration < row.peerGeneration)
        // Already confirmed at these generations: nothing to store (the other server cannot grow anything).
        && !(row.peerGeneration === peerGeneration && row.confirmedGeneration === sentGeneration && row.peerRefusal === null);
      if (!confirms) {
        if (reset) await tx.update(primaryAgentLinks).set({ ...reset, updatedAt: now }).where(halfIn(row.companyId, row.id));
        return;
      }
      // A confirmation is state on the half (a count and the last time), not an audit row.
      await tx.update(primaryAgentLinks).set({
        peerGeneration, confirmedGeneration: sentGeneration, peerConfirmedAt: row.peerConfirmedAt ?? now,
        peerRefusal: null, peerRefusalAt: null, updatedAt: now, assertionRefusalCount: 0,
        confirmCount: sql`${primaryAgentLinks.confirmCount} + 1`, lastConfirmedAt: now,
      }).where(halfIn(row.companyId, row.id));
      // The other half confirmed a new generation: work bound to its old one ends now, not at its next attempt.
      if (row.peerGeneration !== null && peerGeneration !== row.peerGeneration) {
        for (const handler of stopHandlers) await handler(tx, { companyId: row.companyId, linkIds: [row.id], reason: "peer_generation_changed" });
      }
    });
    return;
  }
  if (answer.status === 409 && (code === CODES.stopped || code === CODES.paused || code === CODES.staleGeneration)) {
    await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      const now = new Date();
      const refusal: PrimaryAgentLinkPeerRefusal = code === CODES.stopped ? "stopped" : "paused";
      const [row] = await tx.select().from(primaryAgentLinks).where(halfIn(link.companyId, link.id)).for("update");
      if (!row) return;
      // The other server verified the statement: that ends a run of refused statements, even for an older
      // generation. An old answer stores nothing else: it cannot undo a newer confirmation or replace a newer refusal.
      if (row.stopGeneration !== sentGeneration
        || (row.peerRefusal === refusal && row.peerRefusalGeneration === sentGeneration && row.confirmedGeneration === null)) {
        if (row.assertionRefusalCount !== 0) {
          await tx.update(primaryAgentLinks).set({ assertionRefusalCount: 0, updatedAt: now }).where(halfIn(row.companyId, row.id));
        }
        return;
      }
      // The other half's refusal is state on the half (which, when, at which generation, how often), not an audit row.
      await tx.update(primaryAgentLinks).set({
        peerRefusal: refusal, peerRefusalAt: now, confirmedGeneration: null, updatedAt: now, assertionRefusalCount: 0,
        peerRefusalCount: sql`${primaryAgentLinks.peerRefusalCount} + 1`, peerRefusalGeneration: sentGeneration,
      }).where(halfIn(row.companyId, row.id));
    });
    return;
  }
  if (answer.status === 401 && code === CODES.assertionInvalid) {
    // Counted on the half itself, under its row lock: every server process and every restart sees the same run.
    const second = await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      const [row] = await tx.select().from(primaryAgentLinks).where(halfIn(link.companyId, link.id)).for("update");
      if (!row) return false;
      const count = row.assertionRefusalCount + 1;
      await tx.update(primaryAgentLinks).set({ assertionRefusalCount: count >= 2 ? 0 : count, updatedAt: new Date() })
        .where(halfIn(row.companyId, row.id));
      return count >= 2;
    });
    if (second) await markReissueNeeded(db, link, "peer_refused_statement");
  }
}

async function sendControl(db: Db, link: PrimaryAgentLinkRow, kind: "hello" | "stop", refusal?: PrimaryAgentLinkPeerRefusal) {
  try {
    const generation = link.stopGeneration;
    const answer = await sendPrimaryAgentLinkEnvelope(db, link,
      kind === "stop" ? { kind, generation, refusal: refusal ?? "stopped" } : { kind, generation });
    if (kind === "hello") await recordPrimaryAgentLinkPeerAnswer(db, link, generation, answer);
    return answer;
  } catch (error) {
    if (error instanceof PrimaryAgentLinkTrustError) {
      if (error.code === "needs_reissue") await markReissueNeeded(db, link, "local_issuer_changed");
      return null;
    }
    logger.warn({ linkId: link.id, kind, err: error instanceof Error ? error.name : "Error" }, "primary agent link notice failed");
    return null;
  }
}

/**
 * Says `hello` to the other half once, with no retry, when this half is usable now (which confirms both generations at
 * the current generation and clears the other half's last refusal). Nothing is sent, and no key set is read,
 * while this half is blocked: contact off here, a stored stop, an end, or "needs re-issue".
 */
export async function announcePrimaryAgentLinkState(db: Db, companyId: string, linkId: string) {
  const evaluation = await db.transaction((tx) => evaluatePrimaryAgentLink(tx as unknown as Db, companyId, linkId, { lock: true }));
  if (!evaluation?.usable) return;
  return sendControl(db, evaluation.link, "hello");
}

/** At most this many halves are said `hello` at once after a switch change; later passes carry on with the rest. */
export const PRIMARY_AGENT_LINK_HELLO_BATCH = 10;
/** The pause before each later pass's batch. */
const HELLO_BATCH_PAUSE_MS = 1_000;

/** The half a pass continues after: passes go company by company, and by id within one. */
type HelloCursor = { companyId: string; id: string };

/**
 * One batch: the next halves (after `after`) of the company, or of every company in turn, that hold no stored stop,
 * end or "needs re-issue" and whose generations are not confirmed now. Each one that is usable is said `hello`.
 * A half already confirmed at its generation is never contacted. Returns the half to continue after, or null.
 */
async function announceBatch(db: Db, companyId: string | null, after: HelloCursor | null): Promise<HelloCursor | null> {
  const rows: HelloCursor[] = [];
  for (const id of companyId ? [companyId] : await linkCompanyIds(db, after?.companyId)) {
    rows.push(...await db.select({ id: primaryAgentLinks.id, companyId: primaryAgentLinks.companyId }).from(primaryAgentLinks)
      .where(and(
        eq(primaryAgentLinks.companyId, id),
        after?.companyId === id ? gt(primaryAgentLinks.id, after.id) : undefined,
        isNull(primaryAgentLinks.endedReason), isNull(primaryAgentLinks.personStoppedAt),
        isNull(primaryAgentLinks.adminStoppedAt), isNull(primaryAgentLinks.reissueNeededAt),
        or(isNull(primaryAgentLinks.confirmedGeneration), ne(primaryAgentLinks.confirmedGeneration, primaryAgentLinks.stopGeneration)),
      ))
      .orderBy(primaryAgentLinks.id)
      .limit(PRIMARY_AGENT_LINK_HELLO_BATCH - rows.length));
    if (rows.length === PRIMARY_AGENT_LINK_HELLO_BATCH) break;
  }
  await Promise.allSettled(rows.map((row) => announcePrimaryAgentLinkState(db, row.companyId, row.id)));
  return rows.length === PRIMARY_AGENT_LINK_HELLO_BATCH ? rows[rows.length - 1]! : null;
}

const laterPasses = new WeakMap<Db, Map<string, { again: boolean }>>();

function pause(ms: number) {
  return new Promise<void>((resolve) => { setTimeout(resolve, ms).unref?.(); });
}

/**
 * Carries on after the first batch, outside the request: one batch per pause, one pass at a time for each company
 * (or the server). A pass visits each half at most once; a switch change during a pass asks for one more pass.
 */
function continueAnnouncing(db: Db, companyId: string | null, after: HelloCursor) {
  const scope = companyId ?? "*";
  let passes = laterPasses.get(db);
  if (!passes) laterPasses.set(db, passes = new Map());
  const running = passes.get(scope);
  if (running) {
    running.again = true;
    return;
  }
  const state = { again: false };
  passes.set(scope, state);
  void (async () => {
    let cursor: HelloCursor | null = after;
    for (;;) {
      await pause(HELLO_BATCH_PAUSE_MS);
      cursor = await announceBatch(db, companyId, cursor);
      if (cursor) continue;
      if (!state.again) break;
      state.again = false;
    }
  })().catch((error) => {
    logger.warn({ err: error instanceof Error ? error.name : "Error" }, "primary agent link hello pass stopped");
  }).finally(() => passes!.delete(scope));
}

/**
 * After a switch change commits: `hello` for the halves of the company (or the server) that are usable again and
 * not confirmed now. At most one batch is sent inside the caller's request; later passes carry on with the rest.
 */
export async function announcePrimaryAgentLinksAfterSwitch(db: Db, companyId: string | null) {
  const next = await announceBatch(db, companyId, null);
  if (next) continueAnnouncing(db, companyId, next);
}

/** One notice for the committed stop, never for a later restart or a new binding. No automatic retry. */
async function sendStopNotice(db: Db, stopped: PrimaryAgentLinkRow) {
  const [row] = await db.select().from(primaryAgentLinks).where(halfIn(stopped.companyId, stopped.id));
  if (!row || row.peerServer !== stopped.peerServer || (!row.personStoppedAt && !row.adminStoppedAt)) return;
  if (!await contactOn(db, row.companyId)) return;
  const answer = await sendControl(db, row, "stop", "stopped");
  if (answer?.status !== 200) {
    logger.warn({ linkId: row.id, generation: row.stopGeneration, status: answer?.status ?? 0 }, "primary agent link stop not acknowledged");
  }
}

// The exchange: what this layer accepts from the other half, after its statement verified.
registerPrimaryAgentLinkExchangeKind("hello", async ({ db, link, envelope }) => db.transaction(async (rawTx) => {
  const tx = rawTx as unknown as Db;
  const evaluation = await evaluatePrimaryAgentLink(tx, link.companyId, link.id, { lock: true });
  if (!evaluation) return { status: 404, json: { error: "No link matches.", code: CODES.noLink } };
  const row = evaluation.link;
  if (row.peerGeneration !== null && envelope.generation < row.peerGeneration) {
    return { status: 409, json: { error: "This statement is older than one already seen.", code: CODES.staleGeneration } };
  }
  const now = new Date();
  if (!evaluation.usable) {
    const refusal = coarseRefusal(evaluation.blocks);
    if (row.peerGeneration !== envelope.generation) {
      await tx.update(primaryAgentLinks).set({ peerGeneration: envelope.generation, updatedAt: now }).where(halfIn(row.companyId, row.id));
      if (row.peerGeneration !== null && envelope.generation !== row.peerGeneration) {
        for (const handler of stopHandlers) await handler(tx, { companyId: row.companyId, linkIds: [row.id], reason: "peer_generation_changed" });
      }
    }
    // A refusal here is state on the half, counted once per distinct reason and generations: a repeated hello
    // with the same ones changes nothing, and no refusal writes an audit row.
    const reason = evaluation.blocks[0] ?? null;
    if (row.lastInboundRefusalReason !== reason || row.lastInboundRefusalGeneration !== row.stopGeneration
      || row.lastInboundRefusalPeerGeneration !== envelope.generation) {
      await tx.update(primaryAgentLinks).set({
        inboundRefusalCount: sql`${primaryAgentLinks.inboundRefusalCount} + 1`, lastInboundRefusalAt: now,
        lastInboundRefusalReason: reason, lastInboundRefusalGeneration: row.stopGeneration,
        lastInboundRefusalPeerGeneration: envelope.generation, updatedAt: now,
      }).where(halfIn(row.companyId, row.id));
    }
    return { status: 409, json: { error: refusal === "stopped" ? "This link is stopped." : "This link is paused.", code: refusal } };
  }
  // Already confirmed at these generations: answer the same, but store nothing and write no audit row.
  if (row.peerGeneration === envelope.generation && row.confirmedGeneration === row.stopGeneration && row.peerRefusal === null) {
    return { status: 200, json: { ok: true, state: stateOf(row, []), generation: row.stopGeneration } };
  }
  // A confirmation is state on the half (a count and the last time), not an audit row.
  const [updated] = await tx.update(primaryAgentLinks).set({
    peerGeneration: envelope.generation, confirmedGeneration: row.stopGeneration,
    peerConfirmedAt: row.peerConfirmedAt ?? now, peerRefusal: null, peerRefusalAt: null, updatedAt: now,
    confirmCount: sql`${primaryAgentLinks.confirmCount} + 1`, lastConfirmedAt: now,
  }).where(halfIn(row.companyId, row.id)).returning();
  // The other half confirmed a new generation: work bound to its old one ends now, not at its next attempt.
  if (row.peerGeneration !== null && envelope.generation !== row.peerGeneration) {
    for (const handler of stopHandlers) await handler(tx, { companyId: row.companyId, linkIds: [row.id], reason: "peer_generation_changed" });
  }
  return { status: 200, json: { ok: true, state: stateOf(updated ?? row, []), generation: row.stopGeneration } };
}));

registerPrimaryAgentLinkExchangeKind("stop", async ({ db, link, envelope }) => db.transaction(async (rawTx) => {
  const tx = rawTx as unknown as Db;
  const [row] = await tx.select().from(primaryAgentLinks).where(halfIn(link.companyId, link.id)).for("update");
  if (!row) return { status: 404, json: { error: "No link matches.", code: CODES.noLink } };
  if (row.peerGeneration !== null && envelope.generation < row.peerGeneration) {
    return { status: 409, json: { error: "This statement is older than one already seen.", code: CODES.staleGeneration } };
  }
  const refusal = envelope.refusal ?? "stopped";
  // Only the same refusal at both of the same generations leaves the count and time unchanged.
  if (row.peerRefusal === refusal && row.peerRefusalGeneration === row.stopGeneration
    && row.peerGeneration === envelope.generation && row.confirmedGeneration === null) {
    const unchanged = await evaluateRow(tx, row, { record: false });
    return { status: 200, json: { ok: true, state: stateOf(unchanged.link, unchanged.blocks), generation: row.stopGeneration } };
  }
  const now = new Date();
  // The other half's stop is state on the half (which, when, at which generation, how often), not an audit row.
  const [updated] = await tx.update(primaryAgentLinks).set({
    peerRefusal: refusal, peerRefusalAt: now, peerGeneration: envelope.generation, confirmedGeneration: null, updatedAt: now,
    peerRefusalCount: sql`${primaryAgentLinks.peerRefusalCount} + 1`, peerRefusalGeneration: row.stopGeneration,
  }).where(halfIn(row.companyId, row.id)).returning();
  for (const handler of stopHandlers) await handler(tx, { companyId: row.companyId, linkIds: [row.id], reason: "peer_stopped" });
  const evaluation = await evaluateRow(tx, updated ?? row, { record: false });
  return { status: 200, json: { ok: true, state: stateOf(evaluation.link, evaluation.blocks), generation: row.stopGeneration } };
}));

/**
 * Redeems a single-use account_link claim on the server that minted it: locks the claim, refuses a hash
 * mismatch, a used claim or an expired one, re-checks this company and person through the same live guards as
 * any bind, inserts the reciprocal half as made by the person, marks the claim accepted and audits the make.
 * After commit it says hello to the newly created peer half, which confirms both generations. When the half this
 * claim made is here already (its answer never arrived), it is the answer, unchanged; an ended one is made again.
 * A person's or an admin's stop on it stays.
 */
registerPrimaryAgentAccountLinkExchangeHandler(async ({ db, claim, claims, envelope }) => {
  const outcome = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    // The company first, as on every other road: the person may be using a code of the other server here at this moment,
    // which writes the same half and the same claim in the other order.
    await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, claim.companyId)).for("no key update");
    const remember = await companyPress(tx, claim, { claim: claim.id });
    const thisClaim = and(eq(primaryAgentAccountLinks.companyId, claim.companyId), eq(primaryAgentAccountLinks.id, claim.id));
    const [current] = await tx.select().from(primaryAgentAccountLinks).where(thisClaim).for("update");
    if (!current) {
      return { answer: { status: 404, json: { error: "The claim token is not valid.", code: CODES.claimInvalid } } };
    }
    // Lock live and historical halves in one ordered pass before checking
    // time and expiry: a concurrent Stop may hold one without the company.
    const history = await unlinkedHistory(tx, current);
    const existing = history.live ?? history.same;
    // Every lock is held now. The statement was verified before the wait for them: it, and the claim below, must still be current.
    if (Math.floor(Date.now() / 1000) > claims.exp + PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS) {
      return { answer: { status: 401, json: { error: "The signed statement was refused.", code: CODES.assertionInvalid } } };
    }
    if (envelope.claimToken && sha256Hex(envelope.claimToken) !== current.claimTokenHash) {
      return { answer: { status: 403, json: { error: "The claim token is not valid.", code: CODES.claimInvalid } } };
    }
    if (current.acceptedAt) {
      return { answer: { status: 409, json: { error: "This claim token was already used.", code: CODES.claimReplayed } } };
    }
    const now = new Date();
    if (current.claimExpiresAt.getTime() <= now.getTime()) {
      return { answer: { status: 409, json: { error: "This claim token has expired.", code: CODES.claimExpired } } };
    }
    const settings = await readLinkSettings(tx);
    const refused = (error: unknown) => {
      if (!(error instanceof HttpError)) throw error;
      const details = error.details && typeof error.details === "object" && !Array.isArray(error.details)
        ? error.details as Record<string, unknown> : {};
      return { answer: { status: error.status, json: { error: error.message, ...details } } };
    };
    let primaryAgentId: string;
    try {
      primaryAgentId = await assertBindable(tx, current.companyId, current.userId, settings);
    } catch (error) {
      return refused(error);
    }
    if (!existing && history.full) {
      return { answer: { status: 409, json: { error: "Account link limit reached.", code: CODES.linkLimit } } };
    }
    const accepted = () => tx.update(primaryAgentAccountLinks).set({ acceptedAt: now, updatedAt: now })
      .where(thisClaim);
    const answerFor = (half: PrimaryAgentLinkRow, blocks: PrimaryAgentLinkBlock[]) => ({
      status: 200,
      json: {
        ok: true, accountLinkId: current.id, linkId: half.id, generation: half.stopGeneration,
        state: stateOf(half, blocks), claimExpiresAt: current.claimExpiresAt.toISOString(),
      },
    });
    const actor: PrimaryAgentLinkActor = { actorType: "user", actorId: current.userId };
    if (existing) {
      // A half that stands on a hello whose answer was lost carries no claim yet; it takes this one.
      const theirs = existing.accountLinkId === current.id || (existing.accountLinkId === null && existing.madeByKind === "person");
      if (!theirs || existing.peerUserId !== current.peerUserId) {
        return { answer: { status: 409, json: { error: "A link for this person and this other company already exists.", code: CODES.peerConflict } } };
      }
      await remember({ linkId: existing.id });
      if (existing.accountLinkId === null) await tx.update(primaryAgentLinks).set({ accountLinkId: current.id, updatedAt: now }).where(halfIn(existing.companyId, existing.id));
      const evaluation = await evaluateRow(tx, existing, { record: true, settings });
      await accepted();
      if (!evaluation.link.endedReason) return { answer: answerFor(evaluation.link, evaluation.blocks) };
      const { half, publication } = await remakePersonHalf(tx, evaluation.link, { primaryAgentId, actor, now }, history.stops);
      const after = await evaluateRow(tx, half, { record: false, settings });
      return { created: half, publication, answer: answerFor(half, after.blocks) };
    }
    const [taken] = await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
      eq(primaryAgentLinks.companyId, current.companyId),
      eq(primaryAgentLinks.peerCompanyId, current.peerCompanyId), attachedHalf,
      or(
        eq(primaryAgentLinks.userId, current.userId),
        and(eq(primaryAgentLinks.peerServer, current.peerServer), eq(primaryAgentLinks.peerUserId, current.peerUserId)),
      ),
    )).limit(1);
    if (taken) {
      return { answer: { status: 409, json: { error: "A link for this remote login already exists.", code: CODES.peerConflict } } };
    }
    const own = primaryAgentLinkOwnOrigin(db);
    if (!own) {
      return { answer: { status: 422, json: { error: "This server has no public address links may use.", code: CODES.noPublicOrigin } } };
    }
    try {
      await requireLinkSlot(tx, current.companyId, current.peerCompanyId);
    } catch (error) {
      return refused(error);
    }
    const [created] = await tx.insert(primaryAgentLinks).values({
      ...history.stops, companyId: current.companyId, userId: current.userId, primaryAgentId,
      peerServer: current.peerServer, peerCompanyId: current.peerCompanyId, peerUserId: current.peerUserId,
      checkedAt: now, localIssuer: primaryAgentLinkIssuer(own, current.companyId),
      madeByUserId: current.userId, madeByKind: "person", accountLinkId: current.id,
    }).returning();
    await remember({ linkId: created!.id });
    await accepted();
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: current.companyId, linkId: created!.id, event: "link_made", userId: current.userId,
      primaryAgentId, localGeneration: created!.stopGeneration, ...actor,
    });
    const { publication } = await linkActivity(tx, created!, actor, "primary_agent_link.made");
    return { created: created!, publication, answer: answerFor(created!, []) };
  });
  if ("created" in outcome && outcome.created) {
    publishAll([outcome.publication]);
    await announcePrimaryAgentLinkState(db, outcome.created.companyId, outcome.created.id);
  }
  return outcome.answer;
});

const CLAIM_TTL_MS = 10 * 60 * 1000;
const CHECKED_AT_SKEW_MS = 60_000;

/** Why the other server refused a person's claim, in our own words: its text is never shown or logged, only a code we know. */
function accountLinkRefusal(answer: PrimaryAgentLinkExchangeAnswer) {
  const code = Object.values(CODES).find((known) => known === answer.json.code) ?? (answer.status === 0 ? "unreachable" : "invalid_answer");
  const text: Partial<Record<string, string>> = {
    unreachable: "The other server did not answer. Make a new code there and try again.",
    [CODES.claimInvalid]: "The other server does not know this code. Make a new one there.",
    [CODES.claimExpired]: "This code has expired. Make a new one on the other server.",
    [CODES.claimReplayed]: "This code was already used. Make a new one on the other server.",
    [CODES.linkLimit]: "The other company has reached its link limit.",
  };
  return new HttpError(answer.status >= 400 && answer.status < 500 ? answer.status : 502, text[code] ?? "The other server refused the account link.", { code });
}

type StopGroup = Pick<PrimaryAgentLinkRow, "companyId" | "userId" | "peerCompanyId">;

// No server or remote login in this predicate: the restriction belongs to
// this person in this company, for the other company. Keep the same lock
// order for every opening and lift, under the company's write lock.
function groupOf(target: StopGroup) {
  return and(eq(primaryAgentLinks.companyId, target.companyId), eq(primaryAgentLinks.userId, target.userId),
    eq(primaryAgentLinks.peerCompanyId, target.peerCompanyId));
}

function stopGroup(tx: Db, target: StopGroup) {
  return tx.select().from(primaryAgentLinks).where(groupOf(target)).orderBy(primaryAgentLinks.id).for("update");
}

function sharedStops(rows: PrimaryAgentLinkRow[]) {
  let personStoppedAt: Date | null = null;
  let adminStoppedAt: Date | null = null;
  let adminStoppedByUserId: string | null = null;
  for (const row of rows) {
    if (row.personStoppedAt && (!personStoppedAt || row.personStoppedAt > personStoppedAt)) {
      personStoppedAt = row.personStoppedAt;
    }
    if (row.adminStoppedAt && (!adminStoppedAt || row.adminStoppedAt > adminStoppedAt)) {
      adminStoppedAt = row.adminStoppedAt;
      adminStoppedByUserId = row.adminStoppedByUserId;
    }
  }
  return { personStoppedAt, adminStoppedAt, adminStoppedByUserId };
}

// An ended half keeps its thread but no longer reserves either login.
// A stop on it affects the next opening, not an already-open sibling.
async function unlinkedHistory(tx: Db, target: StopGroup & { peerServer: string; peerUserId: string }) {
  const group = await stopGroup(tx, target);
  const ended = group.filter(row => row.endedReason === "account_unlinked");
  return {
    live: group.find(row => row.endedReason !== "account_unlinked" && row.peerServer === target.peerServer),
    full: ended.length >= 8,
    same: ended.find(row => row.peerServer === target.peerServer && row.peerUserId === target.peerUserId),
    stops: sharedStops(group),
  };
}

/** Opens a person's own ended half again after a new claim, for their current primary agent. It clears no stop. */
async function remakePersonHalf(
  tx: Db, row: PrimaryAgentLinkRow, input: { primaryAgentId: string; actor: PrimaryAgentLinkActor; now: Date },
  stops?: ReturnType<typeof sharedStops>,
) {
  stops ??= sharedStops(await stopGroup(tx, row));
  await tx.update(primaryAgentLinks).set({
    ...stops, endedAt: null, endedReason: null, primaryAgentId: input.primaryAgentId, checkedAt: input.now, peerRefusal: null, peerRefusalAt: null,
    madeByUserId: row.userId, madeByKind: "person", madeAt: input.now, updatedAt: input.now,
  }).where(halfIn(row.companyId, row.id));
  await advanceGenerations(tx, row.companyId, [row.id], "link_remade", { clearConfirmation: true });
  const [half] = await tx.select().from(primaryAgentLinks).where(halfIn(row.companyId, row.id));
  await recordPrimaryAgentLinkAudit(tx, {
    companyId: row.companyId, linkId: row.id, event: "link_remade", userId: row.userId, primaryAgentId: input.primaryAgentId,
    reason: row.endedReason, localGeneration: half!.stopGeneration, ...input.actor,
  });
  return { half: half!, publication: (await linkActivity(tx, half!, input.actor, "primary_agent_link.remade")).publication };
}

/** Unlink owns only the selected person-made halves, never an admin half or
 * an unrelated legacy half. Cancel waiting deliveries before removing their
 * authority. The account transaction already holds the step lock. */
export async function endPersonCompanyLinks(tx: Db, row: typeof personLinks.$inferSelect) {
  for (const item of [...row.selection].sort((a, b) =>
    a.local.localeCompare(b.local) || (a.linkId ?? "").localeCompare(b.linkId ?? "") || a.remote.localeCompare(b.remote))) {
    if (item.linkId) {
      const [half] = await tx.select().from(primaryAgentLinks).where(and(
        attachedHalf, halfIn(item.local, item.linkId), eq(primaryAgentLinks.userId, row.userId),
        eq(primaryAgentLinks.peerServer, row.peer), eq(primaryAgentLinks.peerCompanyId, item.remote),
        eq(primaryAgentLinks.peerUserId, row.otherId!), eq(primaryAgentLinks.madeByKind, "person"),
      )).for("update");
      if (half) {
        await recordEnd(tx, half, "account_unlinked", new Date());
      }
    }
    if (item.linkId || item.claimId) {
      await tx.delete(primaryAgentAccountLinks).where(and(
        eq(primaryAgentAccountLinks.companyId, item.local), eq(primaryAgentAccountLinks.userId, row.userId),
        eq(primaryAgentAccountLinks.peerServer, row.peer), eq(primaryAgentAccountLinks.peerCompanyId, item.remote),
        eq(primaryAgentAccountLinks.peerUserId, row.otherId!),
      ));
    }
  }
}

export function primaryAgentLinkService(db: Db) {
  async function view(companyId: string, linkId: string): Promise<PrimaryAgentLink | null> {
    const evaluation = await evaluatePrimaryAgentLink(db, companyId, linkId, { record: false });
    return evaluation ? adminView(db, evaluation) : null;
  }

  async function lockedHalf(tx: Db, companyId: string, linkId: string, personUserId?: string) {
    if (!UUID.test(linkId)) throw notFound("Link not found");
    const [row] = await tx.select().from(primaryAgentLinks).where(and(
      eq(primaryAgentLinks.id, linkId), eq(primaryAgentLinks.companyId, companyId),
      personUserId ? eq(primaryAgentLinks.userId, personUserId) : undefined,
    )).for("update");
    // A person acts on their own link only as an active member, read under the half's lock: anyone else gets the same
    // answer as for a link that does not exist.
    if (!row || (personUserId && await membershipStatus(tx, companyId, personUserId) !== "active")) throw notFound("Link not found");
    return row;
  }

  function parsePeerServer(value: string) {
    const peerServer = primaryAgentLinkOrigin(value);
    if (!peerServer) {
      throw unprocessable("The other server must be an https origin on a public name.", { code: CODES.invalidPeerServer });
    }
    if (!primaryAgentLinkServerApproved(db, peerServer)) {
      throw unprocessable("This server does not link with that one. Whoever runs it names the servers it may link with.", { code: CODES.peerServerNotApproved });
    }
    return boundedLinkField(peerServer);
  }

  /** The server that a person's own link names. Outside a round of Link my accounts it can only be this one. */
  function personPeerServer(value: string, press?: CompanyPress) {
    const named = primaryAgentLinkOrigin(value);
    if (!press && named && named !== primaryAgentLinkOwnOrigin(db)) {
      throw forbidden("Use Link my accounts.", { code: "round_required" });
    }
    return parsePeerServer(value);
  }

  function ownOriginOrRefuse() {
    const own = primaryAgentLinkOwnOrigin(db);
    if (!own) throw unprocessable("This server has no public address links may use.", { code: CODES.noPublicOrigin });
    return boundedLinkField(own);
  }

  function parseCheckedAt(value: string) {
    const checkedAt = new Date(value);
    if (checkedAt.getTime() > Date.now() + CHECKED_AT_SKEW_MS) {
      throw unprocessable("checkedAt is in the future.", { code: CODES.checkedAtInFuture });
    }
    return checkedAt;
  }

  return {
    /**
     * Peer side of the person's own cross-server link: the signed-in person, active with a chosen primary agent
     * and the company settings on, gets a random 32-byte token bound to this user, this company and the peer
     * origin. Only its SHA-256 hash and a short expiry are stored; the raw token is returned once.
     */
    async createAccountLinkClaim(companyId: string, actorUserId: string, input: CreateAccountLinkClaim, press?: CompanyPress) {
      boundedLinkField(actorUserId);
      const [company] = await db.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId));
      if (!company) throw notFound("Company not found");
      const peerServer = personPeerServer(input.peer.server, press);
      const own = primaryAgentLinkOwnOrigin(db);
      const peerCompanyId = input.peer.companyId.toLowerCase();
      if (own && peerServer === own && peerCompanyId === companyId) {
        throw unprocessable("A company cannot be linked to itself.", { code: CODES.selfLink });
      }
      const token = randomBytes(32).toString("base64url");
      const tokenHash = sha256Hex(token);
      const now = new Date();
      const expiresAt = new Date(now.getTime() + CLAIM_TTL_MS);
      const outcome = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        // "no key update" here and below: writers of a half (a Stop, say) refer to the company by a key-share lock while they
        // hold the half. A full lock would deadlock with them.
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        const settings = await readLinkSettings(tx);
        const remember = press ? await companyPress(tx, {
          companyId, userId: actorUserId, peerServer, peerCompanyId, peerUserId: input.peer.userId,
        }, press) : null;
        await assertBindable(tx, companyId, actorUserId, settings);
        const [existing] = await tx.select().from(primaryAgentAccountLinks).where(and(
          eq(primaryAgentAccountLinks.companyId, companyId),
          eq(primaryAgentAccountLinks.userId, actorUserId),
          eq(primaryAgentAccountLinks.peerServer, peerServer),
          eq(primaryAgentAccountLinks.peerCompanyId, peerCompanyId),
        )).for("update");
        if (existing) {
          // A used claim can be asked for again by the same person for the same account over there: the other server may
          // never have had the answer, or a half ended since. The half that exists here keeps the account it names.
          const [half] = await tx.select({ peerUserId: primaryAgentLinks.peerUserId }).from(primaryAgentLinks).where(and(
            eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.accountLinkId, existing.id),
          )).limit(1);
          const keptAccount = half?.peerUserId ?? (existing.acceptedAt ? existing.peerUserId : null);
          if (keptAccount && keptAccount !== input.peer.userId) return { otherAccount: true } as const;
          const [updated] = await tx.update(primaryAgentAccountLinks).set({
            peerUserId: input.peer.userId, claimTokenHash: tokenHash, claimExpiresAt: expiresAt,
            acceptedAt: null, endedAt: null, endedReason: null, updatedAt: now,
          }).where(and(eq(primaryAgentAccountLinks.companyId, companyId), eq(primaryAgentAccountLinks.id, existing.id))).returning();
          await remember?.({ claimId: updated!.id });
          return { row: updated! } as const;
        }
        await requireClaimSlot(tx, companyId, actorUserId, now);
        const [created] = await tx.insert(primaryAgentAccountLinks).values({
          companyId, userId: actorUserId, peerServer, peerCompanyId, peerUserId: input.peer.userId,
          claimTokenHash: tokenHash, claimExpiresAt: expiresAt, createdAt: now, updatedAt: now,
        }).returning();
        await remember?.({ claimId: created!.id });
        return { row: created! } as const;
      });
      if ("otherAccount" in outcome) {
        throw conflict("This person is already linked with another account in the other company.", { code: CODES.peerConflict });
      }
      return { accountLinkId: outcome.row.id, claimToken: token, expiresAt: expiresAt.toISOString() };
    },

    /**
     * The person's own account link. On one server (peer.server omitted or this server's own origin) the
     * signed-in person links their accounts in two companies in one call: both halves are checked and written
     * in one transaction, marked made by the person, tied by one account-link row; never clears a stored stop.
     * Across two servers the signed-in person creates the near half here and sends a signed `account_link`
     * exchange with the claim token minted on the peer. The peer verifies the token and the statement against
     * its own claim row, writes the far half and returns; the near half is finalized with the shared account
     * link id and a hello confirms both generations. A refused claim deletes a near half created by this call
     * and leaves both servers as they were. When the answer is lost after the peer's hello, the link stands; without
     * a hello the person asks the peer for a new claim and links again; the same way opens a half that ended (a replaced primary agent, a membership that came back).
     */
    async linkOwnAccount(companyId: string, actorUserId: string, input: MakeOwnAccountLink, press?: CompanyPress): Promise<MakeOwnAccountLinkResult & { link?: PrimaryAgentLink }> {
      boundedLinkField(actorUserId);
      const own = ownOriginOrRefuse();
      const peerServer = input.peer.server === undefined ? own : personPeerServer(input.peer.server, press);
      if (peerServer === own) {
        const peerCompanyId = input.peer.companyId.toLowerCase();
        if (peerCompanyId === companyId) {
          throw unprocessable("A company cannot be linked to itself.", { code: CODES.selfLink });
        }
        if (input.peer.userId !== actorUserId) {
          throw forbidden("A person can only link their own account on this server.", { code: CODES.notLinkPerson });
        }
        const label = input.peer.companyName?.trim() || null;
        const asUser: PrimaryAgentLinkActor = { actorType: "user", actorId: actorUserId };
        type Half = { companyId: string; linkId: string };
        const outcome = await db.transaction(async (rawTx) => {
          const tx = rawTx as unknown as Db;
          const companyRows = await tx.select({ id: companies.id, name: companies.name }).from(companies)
            .where(inArray(companies.id, [companyId, peerCompanyId])).orderBy(companies.id).for("no key update");
          if (companyRows.length !== 2) throw notFound("Company not found");
          const settings = await readLinkSettings(tx);
          const localAgent = await assertBindable(tx, companyId, actorUserId, settings);
          const peerAgent = await assertBindable(tx, peerCompanyId, actorUserId, settings);
          const now = new Date();
          const localCompany = companyRows.find((row) => row.id === companyId)!;
          const peerCompany = companyRows.find((row) => row.id === peerCompanyId)!;
          const existing = await tx.select().from(primaryAgentLinks).where(and(attachedHalf, or(
            and(
              eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, actorUserId),
              eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerCompanyId, peerCompanyId),
            ),
            and(
              eq(primaryAgentLinks.companyId, peerCompanyId), eq(primaryAgentLinks.userId, actorUserId),
              eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerCompanyId, companyId),
            ),
          ))).orderBy(primaryAgentLinks.companyId, primaryAgentLinks.id).for("update");
          const localExisting = existing.find((row) => row.companyId === companyId) ?? null;
          const peerExisting = existing.find((row) => row.companyId === peerCompanyId) ?? null;
          for (const row of [localExisting, peerExisting]) {
            if (row && row.peerUserId !== actorUserId) {
              throw new PrimaryAgentLinkConflict(await adminView(tx, await evaluateRow(tx, row, { record: false, settings })));
            }
          }
          const localEval = localExisting ? await evaluateRow(tx, localExisting, { record: true, settings }) : null;
          const peerEval = peerExisting ? await evaluateRow(tx, peerExisting, { record: true, settings }) : null;
          const localNeedsWrite = !localEval || localEval.link.endedReason !== null;
          const peerNeedsWrite = !peerEval || peerEval.link.endedReason !== null;
          if (!localNeedsWrite && !peerNeedsWrite && localEval && peerEval) {
            return {
              created: false, remade: false, publications: [] as ActivityPublication[],
              halves: [
                { companyId, linkId: localEval.link.id },
                { companyId: peerCompanyId, linkId: peerEval.link.id },
              ] as Half[],
            };
          }
          let accountLinkId = localEval?.link.accountLinkId ?? peerEval?.link.accountLinkId ?? null;
          if (!accountLinkId) {
            const [accountLink] = await tx.insert(primaryAgentAccountLinks).values({
              companyId, userId: actorUserId, peerServer, peerCompanyId, peerUserId: actorUserId,
              claimTokenHash: sha256Hex(randomUUID()), claimExpiresAt: new Date(now.getTime() + 10 * 60 * 1000),
              acceptedAt: now,
            }).onConflictDoUpdate({
              // A claim made for this same server: nobody needs it now, both halves are written here.
              target: [primaryAgentAccountLinks.companyId, primaryAgentAccountLinks.userId,
                primaryAgentAccountLinks.peerServer, primaryAgentAccountLinks.peerCompanyId],
              set: { peerUserId: actorUserId, claimTokenHash: sha256Hex(randomUUID()), acceptedAt: now, endedAt: null, endedReason: null, updatedAt: now },
            }).returning();
            accountLinkId = accountLink!.id;
          }
          const publications: ActivityPublication[] = [];
          let created = false;
          let remade = false;
          const halves: Half[] = [];
          const writeHalf = async (inputHalf: {
            sideCompanyId: string; peerSideCompanyId: string; peerLabel: string | null; issuer: string;
            primaryAgentId: string; existing: PrimaryAgentLinkRow | null; needsWrite: boolean;
          }): Promise<Half> => {
            const { sideCompanyId, peerSideCompanyId, peerLabel, issuer, primaryAgentId, existing: row, needsWrite } = inputHalf;
            const stops = needsWrite ? sharedStops(await stopGroup(tx, {
              companyId: sideCompanyId, userId: actorUserId, peerCompanyId: peerSideCompanyId,
            })) : {};
            if (!row) {
              await requireLinkSlot(tx, sideCompanyId, peerSideCompanyId);
              const [inserted] = await tx.insert(primaryAgentLinks).values({
                ...stops, companyId: sideCompanyId, userId: actorUserId, primaryAgentId, peerServer,
                peerCompanyId: peerSideCompanyId, peerUserId: actorUserId, peerCompanyLabel: peerLabel,
                checkedAt: now, localIssuer: issuer, madeByUserId: actorUserId, madeByKind: "person",
                accountLinkId,
              }).returning();
              await recordPrimaryAgentLinkAudit(tx, {
                companyId: sideCompanyId, linkId: inserted!.id, event: "link_made", userId: actorUserId,
                primaryAgentId, localGeneration: inserted!.stopGeneration, ...asUser,
              });
              publications.push((await linkActivity(tx, inserted!, asUser, "primary_agent_link.made")).publication);
              created = true;
              return { companyId: sideCompanyId, linkId: inserted!.id };
            }
            if (!needsWrite) {
              if (!row.accountLinkId) {
                await tx.update(primaryAgentLinks).set({ accountLinkId, updatedAt: now }).where(halfIn(row.companyId, row.id));
              }
              return { companyId: sideCompanyId, linkId: row.id };
            }
            const previousEndedReason = row.endedReason;
            const [updated] = await tx.update(primaryAgentLinks).set({
              ...stops, endedAt: null, endedReason: null, primaryAgentId, checkedAt: now, localIssuer: issuer,
              peerCompanyLabel: peerLabel ?? row.peerCompanyLabel, peerUserId: actorUserId,
              peerRefusal: null, peerRefusalAt: null, madeByUserId: actorUserId, madeByKind: "person",
              accountLinkId, madeAt: now, updatedAt: now,
            }).where(halfIn(row.companyId, row.id)).returning();
            await advanceGenerations(tx, row.companyId, [row.id], "link_remade", { clearConfirmation: true });
            await recordPrimaryAgentLinkAudit(tx, {
              companyId: sideCompanyId, linkId: row.id, event: "link_remade", userId: actorUserId,
              primaryAgentId, reason: previousEndedReason, localGeneration: row.stopGeneration + 1, ...asUser,
            });
            publications.push((await linkActivity(tx, updated ?? row, asUser, "primary_agent_link.remade")).publication);
            remade = true;
            return { companyId: sideCompanyId, linkId: row.id };
          };
          const localHalf = await writeHalf({
            sideCompanyId: companyId, peerSideCompanyId: peerCompanyId,
            peerLabel: label ?? peerCompany.name ?? null, issuer: primaryAgentLinkIssuer(own, companyId),
            primaryAgentId: localAgent, existing: localEval?.link ?? null, needsWrite: localNeedsWrite,
          });
          const peerHalf = await writeHalf({
            sideCompanyId: peerCompanyId, peerSideCompanyId: companyId, peerLabel: localCompany.name ?? null,
            issuer: primaryAgentLinkIssuer(own, peerCompanyId), primaryAgentId: peerAgent,
            existing: peerEval?.link ?? null, needsWrite: peerNeedsWrite,
          });
          halves.push(localHalf, peerHalf);
          return { created, remade, publications, halves };
        });
        publishAll(outcome.publications);
        if (outcome.created || outcome.remade) {
          for (const half of outcome.halves) await announcePrimaryAgentLinkState(db, half.companyId, half.linkId);
        }
        const links: MakeOwnAccountLinkResult["links"] = [];
        for (const half of outcome.halves) {
          const evaluation = await evaluatePrimaryAgentLink(db, half.companyId, half.linkId, { record: false });
          if (evaluation) links.push(personView(evaluation));
        }
        return { created: outcome.created, remade: outcome.remade, links };
      }
      const [company] = await db.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId));
      if (!company) throw notFound("Company not found");
      const peerCompanyId = input.peer.companyId.toLowerCase();
      const claimToken = input.claimToken?.trim();
      if (!claimToken) {
        throw unprocessable("A claim token minted by the other server is required to link two accounts.", { code: CODES.claimRequired });
      }
      const issuer = primaryAgentLinkIssuer(own, companyId);
      const now = new Date();
      const asUser: PrimaryAgentLinkActor = { actorType: "user", actorId: actorUserId };
      if (!press) throw forbidden("Use Link my accounts.", { code: "round_required" });
      const target = { companyId, userId: actorUserId, peerServer, peerCompanyId, peerUserId: input.peer.userId };
      const nearOutcome = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        const settings = await readLinkSettings(tx);
        const remember = await companyPress(tx, target, press);
        await assertBindable(tx, companyId, actorUserId, settings);
        const history = await unlinkedHistory(tx, target);
        const existing = history.live ?? history.same;
        if (existing) {
          if (existing.peerUserId !== input.peer.userId || existing.madeByKind !== "person") {
            return { conflict: await adminView(tx, await evaluateRow(tx, existing, { record: false, settings })) } as const;
          }
          // An ended half stays ended until the other server has accepted the claim: a refusal changes nothing here.
          const evaluation = await evaluateRow(tx, existing, { record: true, settings });
          return { near: evaluation.link, created: false } as const;
        }
        const [taken] = await tx.select().from(primaryAgentLinks).where(and(
          eq(primaryAgentLinks.companyId, companyId),
          eq(primaryAgentLinks.peerCompanyId, peerCompanyId), attachedHalf,
          or(
            eq(primaryAgentLinks.userId, actorUserId),
            and(eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerUserId, input.peer.userId)),
          ),
        )).limit(1);
        if (taken) {
          return { taken: taken.userId === actorUserId ? await adminView(tx, await evaluateRow(tx, taken, { record: false, settings })) : null } as const;
        }
        if (history.full) throw conflict("Account link limit reached.", { code: CODES.linkLimit });
        const currentAgent = await currentPrimaryAgentId(tx, companyId, actorUserId);
        await requireLinkSlot(tx, companyId, peerCompanyId);
        const [created] = await tx.insert(primaryAgentLinks).values({
          ...history.stops, companyId, userId: actorUserId, primaryAgentId: currentAgent, peerServer, peerCompanyId,
          peerUserId: input.peer.userId, peerCompanyLabel: input.peer.companyName?.trim() || null,
          checkedAt: now, localIssuer: issuer, madeByUserId: actorUserId, madeByKind: "person",
        }).returning();
        await remember({ linkId: created!.id });
        return { near: created!, created: true } as const;
      });
      if ("conflict" in nearOutcome && nearOutcome.conflict) throw new PrimaryAgentLinkConflict(nearOutcome.conflict);
      if ("taken" in nearOutcome) throw new PrimaryAgentLinkConflict(nearOutcome.taken ?? null);
      const near = (nearOutcome as { near: PrimaryAgentLinkRow; created: boolean }).near;
      const created = (nearOutcome as { near: PrimaryAgentLinkRow; created: boolean }).created;
      const answer = await sendPrimaryAgentLinkEnvelope(db, near, {
        kind: "account_link", generation: near.stopGeneration, claimToken,
      });
      const claimId = answer.status === 200 && typeof answer.json.accountLinkId === "string" && UUID.test(answer.json.accountLinkId)
        ? answer.json.accountLinkId : null;
      if (!claimId) {
        const refused = answer.status >= 400 && answer.status < 500;
        const stands = created && await db.transaction(async (rawTx) => {
          const tx = rawTx as unknown as Db;
          const [half] = await tx.select().from(primaryAgentLinks).where(halfIn(companyId, near.id)).for("update");
          // Its verified hello is as good as the answer that didn't arrive: both sides are open and may have exchanged
          // messages. That half is never taken away again, also not when a re-issue has cleared its generations since.
          if (!half || half.peerGeneration !== null || half.confirmCount > 0) return Boolean(half);
          // Without an answer the other half may exist: a stop set meanwhile stays, so that it holds when they link again.
          if (refused || (!half.personStoppedAt && !half.adminStoppedAt)) await tx.delete(primaryAgentLinks).where(halfIn(companyId, near.id));
          return false;
        });
        if (!stands) throw accountLinkRefusal(answer);
      }
      const finalize = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        // The company first: the other server may be using this person's own claim here at this moment.
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        const remember = await companyPress(tx, target, press);
        const [locked] = await tx.select().from(primaryAgentLinks).where(halfIn(companyId, near.id)).for("update");
        if (!locked) throw notFound("Link not found");
        await remember({ linkId: locked.id });
        const finishedAt = new Date();
        if (claimId) {
        const own = [
          eq(primaryAgentAccountLinks.companyId, companyId), eq(primaryAgentAccountLinks.userId, actorUserId),
          eq(primaryAgentAccountLinks.peerServer, peerServer), eq(primaryAgentAccountLinks.peerCompanyId, peerCompanyId),
        ];
        // The person may have made a claim here as well: this link stands on the other server's, so theirs gives way.
        await tx.delete(primaryAgentAccountLinks).where(and(...own, ne(primaryAgentAccountLinks.id, claimId)));
        const [mirror] = await tx.select({ id: primaryAgentAccountLinks.id }).from(primaryAgentAccountLinks)
          .where(and(...own, eq(primaryAgentAccountLinks.id, claimId)));
        if (!mirror) {
          const claimExpiresAt = typeof answer.json.claimExpiresAt === "string"
            && !Number.isNaN(new Date(answer.json.claimExpiresAt).getTime())
            ? new Date(answer.json.claimExpiresAt) : new Date(finishedAt.getTime() + CLAIM_TTL_MS);
          await tx.insert(primaryAgentAccountLinks).values({
            id: claimId, companyId, userId: actorUserId, peerServer, peerCompanyId, peerUserId: input.peer.userId,
            claimTokenHash: sha256Hex(claimToken), claimExpiresAt, acceptedAt: finishedAt,
            createdAt: finishedAt, updatedAt: finishedAt,
          });
        }
        }
        const [updated] = await tx.update(primaryAgentLinks).set({ ...(claimId ? { accountLinkId: claimId } : {}), updatedAt: finishedAt })
          .where(halfIn(companyId, near.id)).returning();
        if (!created && updated?.endedReason) {
          const primaryAgentId = await assertBindable(tx, companyId, actorUserId, await readLinkSettings(tx));
          const { publication } = await remakePersonHalf(tx, updated, { primaryAgentId, actor: asUser, now: finishedAt });
          return { publication, remade: true };
        }
        if (!created) return { publication: null as ActivityPublication | null, remade: false };
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: near.id, event: "link_made", userId: actorUserId, primaryAgentId: locked.primaryAgentId,
          localGeneration: locked.stopGeneration, ...asUser,
        });
        const { publication } = await linkActivity(tx, updated ?? locked, asUser, "primary_agent_link.made");
        return { publication, remade: false };
      });
      publishAll([finalize.publication]);
      await announcePrimaryAgentLinkState(db, companyId, near.id);
      // A half that carries an earlier stop says no hello. Without its stop the other server couldn't tell it from a half
      // that was never made, because the answer to the code was lost on the way here.
      await sendStopNotice(db, near);
      const link = await view(companyId, near.id);
      if (!link) throw notFound("Link not found");
      return { link, created, remade: finalize.remade, links: [] };
    },

    /**
     * R1 to R4: make a half; or return the one that exists for this person and other company, in any state,
     * changing nothing; or remake it only after a stored end with a later `checkedAt` and the current checks.
     * Never clears a person's or an admin's stop. A half for this person and other company at another address,
     * or for this remote login, is a conflict (a move goes through re-issue).
     */
    async make(companyId: string, input: MakePrimaryAgentLink, actor: { userId: string | null }): Promise<MakePrimaryAgentLinkResult> {
      if (!(await readLinkSettings(db)).enabled) {
        throw unprocessable("Primary agent links are not enabled on this server.", { code: CODES.linksDisabled });
      }
      const [company] = await db.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId));
      if (!company) throw notFound("Company not found");
      const peerServer = parsePeerServer(input.peer.server);
      const own = ownOriginOrRefuse();
      const checkedAt = parseCheckedAt(input.checkedAt);
      const peerCompanyId = input.peer.companyId.toLowerCase();
      if (peerServer === own && peerCompanyId === companyId) {
        throw unprocessable("A company cannot be linked to itself.", { code: CODES.selfLink });
      }
      const issuer = primaryAgentLinkIssuer(own, companyId);
      const label = input.peer.companyName?.trim() || null;
      const madeBy = actor.userId ?? "unknown";
      const asUser: PrimaryAgentLinkActor = { actorType: "user", actorId: madeBy };
      const outcome = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        // One make at a time per company, so the unique keys are checked and written without a race.
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        const settings = await readLinkSettings(tx);
        const [existing] = await tx.select().from(primaryAgentLinks).where(and(
          attachedHalf, eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, input.userId),
          eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerCompanyId, peerCompanyId),
        )).for("update");
        if (existing) {
          if (existing.peerUserId !== input.peer.userId) {
            return { conflict: await adminView(tx, await evaluateRow(tx, existing, { record: false, settings })) };
          }
          const evaluation = await evaluateRow(tx, existing, { record: true, settings });
          const row = evaluation.link;
          if (peerServer !== own && row.madeByKind === "person" && row.endedReason) {
            throw conflict("The person must link their accounts again.", { code: CODES.personLinkRequired });
          }
          if (!(row.endedReason && row.endedAt && checkedAt > row.endedAt)) {
            return { linkId: row.id, created: false, remade: false, publications: [] as ActivityPublication[] };
          }
          const current = await assertBindable(tx, companyId, input.userId, settings);
          const now = new Date();
          const stops = sharedStops(await stopGroup(tx, row));
          const [remade] = await tx.update(primaryAgentLinks).set({
            ...stops, endedAt: null, endedReason: null, primaryAgentId: current, checkedAt, localIssuer: issuer,
            peerCompanyLabel: label ?? row.peerCompanyLabel, madeByUserId: boundedLinkField(madeBy), madeAt: now, peerRefusal: null, peerRefusalAt: null,
            updatedAt: now,
          }).where(halfIn(row.companyId, row.id)).returning();
          await advanceGenerations(tx, row.companyId, [row.id], "link_remade", { clearConfirmation: true });
          await recordPrimaryAgentLinkAudit(tx, {
            companyId, linkId: row.id, event: "link_remade", userId: input.userId, primaryAgentId: current,
            reason: row.endedReason, localGeneration: row.stopGeneration + 1, ...asUser,
          });
          const { publication } = await linkActivity(tx, remade!, asUser, "primary_agent_link.remade");
          return { linkId: row.id, created: false, remade: true, publications: [publication] };
        }
        const [taken] = await tx.select().from(primaryAgentLinks).where(and(
          attachedHalf, eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.peerCompanyId, peerCompanyId),
          or(
            eq(primaryAgentLinks.userId, input.userId),
            and(eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerUserId, input.peer.userId)),
          ),
        )).limit(1);
        if (taken) return { conflict: await adminView(tx, await evaluateRow(tx, taken, { record: false, settings })) };
        const history = await unlinkedHistory(tx, {
          companyId, userId: input.userId, peerCompanyId, peerServer, peerUserId: input.peer.userId,
        });
        if (peerServer !== own && history.same) {
          throw conflict("The person must link their accounts again.", { code: CODES.personLinkRequired });
        }
        if (history.full) throw conflict("Account link limit reached.", { code: CODES.linkLimit });
        const current = await assertBindable(tx, companyId, input.userId, settings);
        await requireLinkSlot(tx, companyId, peerCompanyId);
        const [created] = await tx.insert(primaryAgentLinks).values({
          ...history.stops, companyId, userId: input.userId, primaryAgentId: current, peerServer, peerCompanyId,
          peerUserId: input.peer.userId, peerCompanyLabel: label, checkedAt, localIssuer: issuer, madeByUserId: boundedLinkField(madeBy),
        }).returning();
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: created!.id, event: "link_made", userId: input.userId, primaryAgentId: current,
          localGeneration: created!.stopGeneration, ...asUser,
        });
        const { publication } = await linkActivity(tx, created!, asUser, "primary_agent_link.made");
        return { linkId: created!.id, created: true, remade: false, publications: [publication] };
      });
      if ("conflict" in outcome && outcome.conflict) throw new PrimaryAgentLinkConflict(outcome.conflict);
      const result = outcome as { linkId: string; created: boolean; remade: boolean; publications: ActivityPublication[] };
      publishAll(result.publications);
      if (result.created || result.remade) await announcePrimaryAgentLinkState(db, companyId, result.linkId);
      const link = await view(companyId, result.linkId);
      if (!link) throw notFound("Link not found");
      return { link, created: result.created, remade: result.remade };
    },


    /** R6: every half of the company, or one person's. The label the admin gave the other company is left out. */
    async list(companyId: string, filter: { userId?: string } = {}): Promise<PrimaryAgentLink[]> {
      const rows = await db.select().from(primaryAgentLinks).where(and(
        eq(primaryAgentLinks.companyId, companyId),
        filter.userId ? eq(primaryAgentLinks.userId, filter.userId) : undefined,
      )).orderBy(primaryAgentLinks.madeAt, primaryAgentLinks.id);
      const settings = await readLinkSettings(db);
      const links: PrimaryAgentLink[] = [];
      for (const row of rows) links.push(await adminView(db, await evaluateRow(db, row, { record: false, settings })));
      return links;
    },

    /** The person's own halves in this company, with only the label they were given for the other company. */
    async listForPerson(companyId: string, userId: string): Promise<PrimaryAgentLinkForPerson[]> {
      // Someone who left the company sees nothing of it here, their own ended link included.
      if (await membershipStatus(db, companyId, userId) !== "active") return [];
      const rows = await db.select().from(primaryAgentLinks).where(and(
        eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, userId),
      )).orderBy(primaryAgentLinks.madeAt, primaryAgentLinks.id);
      const settings = await readLinkSettings(db);
      const links: PrimaryAgentLinkForPerson[] = [];
      for (const row of rows) {
        const view = personView(await evaluateRow(db, row, { record: false, settings }));
        const waits = view.state === "open" && waitsForPersonReader ? await waitsForPersonReader(db, row) : false;
        links.push(waits ? { ...view, waitsForPerson: true } : view);
      }
      const running = runningWorkReader ? await runningWorkReader(db, companyId, links.map((link) => link.id)) : null;
      return running ? links.map((link) => ({ ...link, runningWork: running.get(link.id) ?? [] })) : links;
    },

    async get(companyId: string, linkId: string): Promise<PrimaryAgentLink | null> {
      return view(companyId, linkId);
    },

    /**
     * The person's own Stop (`person`, only their own half) or an instance admin's stop of one half (`admin`).
     * Advances the generation and stops waiting work in the same transaction; then, only while contact is on
     * here, tells the other half once. An admin's stop also drops the other server's cached key set.
     */
    async stop(companyId: string, linkId: string, input: { kind: "person" | "admin"; actorUserId: string; personUserId?: string }) {
      const asUser: PrimaryAgentLinkActor = { actorType: "user", actorId: input.actorUserId };
      const result = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        const row = await lockedHalf(tx, companyId, linkId, input.kind === "person" ? input.personUserId : undefined);
        const already = input.kind === "person" ? row.personStoppedAt : row.adminStoppedAt;
        if (already) return { row, publication: null, changed: false };
        const now = new Date();
        const { activity, publication } = await linkActivity(tx, row, asUser, "primary_agent_link.stopped", { stopKind: input.kind });
        const actorId = input.kind === "admin" ? linkCutoffActorId(input.actorUserId, activity.id) : input.actorUserId;
        const [updated] = await tx.update(primaryAgentLinks).set(input.kind === "person"
          ? { personStoppedAt: now, updatedAt: now }
          : { adminStoppedAt: now, adminStoppedByUserId: actorId, updatedAt: now })
          .where(halfIn(row.companyId, row.id)).returning();
        await advanceGenerations(tx, row.companyId, [row.id], input.kind === "person" ? "person_stopped" : "admin_stopped");
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: row.id, event: "link_stopped", stopKind: input.kind, userId: row.userId,
          primaryAgentId: row.primaryAgentId, localGeneration: row.stopGeneration + 1, actorType: "user", actorId,
        });
        return { row: updated!, publication, changed: true };
      });
      publishAll([result.publication]);
      if (result.changed) {
        if (input.kind === "admin") evictPrimaryAgentLinkKeySetCache({ peerServer: result.row.peerServer, peerCompanyId: result.row.peerCompanyId });
        if (result.row.endedReason !== "account_unlinked") await sendStopNotice(db, result.row);
      }
      return (await view(companyId, linkId))!;
    },

    /**
     * Clears only the stop of the same kind (the person's own, or an admin's) and advances the generation; then
     * says `hello` to the other half if the half is usable and contact is on here.
     */
    async restart(companyId: string, linkId: string, input: { kind: "person" | "admin"; actorUserId: string; personUserId?: string }) {
      const asUser: PrimaryAgentLinkActor = { actorType: "user", actorId: input.actorUserId };
      const result = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        const row = await lockedHalf(tx, companyId, linkId, input.kind === "person" ? input.personUserId : undefined);
        if (row.endedReason === "account_unlinked") throw forbidden("An unlinked account cannot be restarted.");
        const personal = input.kind === "person";
        const stopped = (half: PrimaryAgentLinkRow) => personal ? half.personStoppedAt : half.adminStoppedAt;
        if (!stopped(row)) return [];
        const affected = (await stopGroup(tx, row)).filter(stopped);
        const now = new Date();
        const ids = affected.map(half => half.id);
        await tx.update(primaryAgentLinks).set(personal
          ? { personStoppedAt: null, updatedAt: now }
          : { adminStoppedAt: null, adminStoppedByUserId: null, updatedAt: now })
          .where(and(groupOf(row), inArray(primaryAgentLinks.id, ids)));
        await advanceGenerations(tx, row.companyId, ids, personal ? "person_restarted" : "admin_restarted");
        const publications: ActivityPublication[] = [];
        for (const half of affected) {
          await recordPrimaryAgentLinkAudit(tx, {
            companyId, linkId: half.id, event: "link_restarted", stopKind: input.kind, userId: half.userId,
            primaryAgentId: half.primaryAgentId, localGeneration: half.stopGeneration + 1, ...asUser,
          });
          const { publication } = await linkActivity(tx, half, asUser, "primary_agent_link.restarted", { stopKind: input.kind });
          publications.push(publication);
        }
        return publications;
      });
      publishAll(result);
      if (result.length) await announcePrimaryAgentLinkState(db, companyId, linkId);
      return (await view(companyId, linkId))!;
    },

    /**
     * Clears "needs re-issue" and re-binds the half to this server's current address. A new address for the
     * other server is a new bind of the same person and other company: it needs a `checkedAt` later than the
     * half's and the current checks, is refused for self or a conflict, keeps every stop, and drops the old
     * confirmation and all waiting work (nothing queued moves to the new address). Then `hello`, if usable.
     */
    async reissue(companyId: string, linkId: string, input: { peerServer?: string; checkedAt?: string; actorUserId: string }) {
      const own = ownOriginOrRefuse();
      const peerServer = input.peerServer === undefined ? undefined : parsePeerServer(input.peerServer);
      const checkedAt = input.checkedAt === undefined ? undefined : parseCheckedAt(input.checkedAt);
      const asUser: PrimaryAgentLinkActor = { actorType: "user", actorId: input.actorUserId };
      const outcome = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        const row = await lockedHalf(tx, companyId, linkId);
        const settings = await readLinkSettings(tx);
        if (!settings.enabled) throw unprocessable("Primary agent links are not enabled on this server.", { code: CODES.linksDisabled });
        const moving = peerServer !== undefined && peerServer !== row.peerServer;
        let current: string | null = null;
        if (moving) {
          if (row.madeByKind === "person") throw forbidden("A person chooses their own account.");
          if (!checkedAt || checkedAt <= row.checkedAt) {
            throw unprocessable("A new address for the other server needs a checkedAt later than the link's.", { code: CODES.checkedAtRequired });
          }
          if (peerServer === own && row.peerCompanyId === companyId) {
            throw unprocessable("A company cannot be linked to itself.", { code: CODES.selfLink });
          }
          const [taken] = await tx.select().from(primaryAgentLinks).where(and(
            attachedHalf, eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.peerCompanyId, row.peerCompanyId),
            eq(primaryAgentLinks.peerServer, peerServer), ne(primaryAgentLinks.id, row.id),
            or(eq(primaryAgentLinks.userId, row.userId), eq(primaryAgentLinks.peerUserId, row.peerUserId)),
          )).limit(1);
          if (taken) return { conflict: await adminView(tx, await evaluateRow(tx, taken, { record: false, settings })) };
          current = await assertBindable(tx, companyId, row.userId, settings);
          if (current !== row.primaryAgentId && !row.endedReason) {
            throw unprocessable("This person's primary agent changed: the link ended and must be remade.", { code: CODES.noPrimaryAgent });
          }
        }
        const now = new Date();
        const [updated] = await tx.update(primaryAgentLinks).set({
          reissueNeededAt: null, reissueReason: null, assertionRefusalCount: 0, localIssuer: primaryAgentLinkIssuer(own, companyId),
          peerRefusal: null, peerRefusalAt: null,
          ...(moving ? { peerServer: peerServer!, checkedAt: checkedAt! } : {}), updatedAt: now,
        }).where(halfIn(row.companyId, row.id)).returning();
        await advanceGenerations(tx, row.companyId, [row.id], moving ? "peer_moved" : "link_reissued", { clearConfirmation: true });
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: row.id, event: "link_reissued", userId: row.userId, primaryAgentId: row.primaryAgentId,
          reason: moving ? "peer_server_changed" : null, localGeneration: row.stopGeneration + 1, ...asUser,
        });
        const { publication } = await linkActivity(tx, updated!, asUser, "primary_agent_link.reissued", { moved: moving });
        return { publication, previousPeerServer: row.peerServer, peerCompanyId: row.peerCompanyId };
      });
      if ("conflict" in outcome && outcome.conflict) throw new PrimaryAgentLinkConflict(outcome.conflict);
      const done = outcome as { publication: ActivityPublication; previousPeerServer: string; peerCompanyId: string };
      publishAll([done.publication]);
      evictPrimaryAgentLinkKeySetCache({ peerServer: done.previousPeerServer, peerCompanyId: done.peerCompanyId });
      await announcePrimaryAgentLinkState(db, companyId, linkId);
      return (await view(companyId, linkId))!;
    },

    /** The company's link audit, newest first; for instance admins. */
    async audit(companyId: string, filter: { linkId?: string; limit: number }): Promise<PrimaryAgentLinkAuditEvent[]> {
      const rows = await db.select().from(primaryAgentLinkAuditEvents).where(and(
        eq(primaryAgentLinkAuditEvents.companyId, companyId),
        filter.linkId ? eq(primaryAgentLinkAuditEvents.linkId, filter.linkId) : undefined,
      )).orderBy(desc(primaryAgentLinkAuditEvents.createdAt), desc(primaryAgentLinkAuditEvents.id)).limit(filter.limit);
      const events = rows.map(auditView);
      const cutoffs = events.filter((event) =>
        (event.event === "link_stopped" && event.stopKind === "admin") ||
        (event.event === "company_setting_changed" && event.reason === "off"));
      const resolve = await linkCutoffActors(db, companyId, cutoffs.map((event) => event.actorId));
      for (const event of cutoffs) event.actorId = resolve(event.actorId, event.linkId);
      return events;
    },
  };
}

export type PrimaryAgentLinkService = ReturnType<typeof primaryAgentLinkService>;
