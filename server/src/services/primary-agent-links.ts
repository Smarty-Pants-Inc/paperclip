import { and, desc, eq, gt, inArray, isNull, ne, or, sql } from "drizzle-orm";
import {
  companies,
  companyMemberships,
  primaryAgentLinkAuditEvents,
  primaryAgentLinks,
  userCompanyPreferences,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  type MakePrimaryAgentLink,
  type MakePrimaryAgentLinkResult,
  type PrimaryAgentLink,
  type PrimaryAgentLinkAuditEvent,
  type PrimaryAgentLinkAuditEventType,
  type PrimaryAgentLinkBlock,
  type PrimaryAgentLinkEndedReason,
  type PrimaryAgentLinkForPerson,
  type PrimaryAgentLinkPeerRefusal,
  type PrimaryAgentLinkState,
  type PrimaryAgentLinkStopKind,
} from "@paperclipai/shared";
import { notFound, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { instanceSettingsService } from "./instance-settings.js";
import { admitLinkAudit, boundedLinkField, requireLinkSlot } from "./primary-agent-link-storage.js";
import { setPrimaryAgentLinkSettingsAfterCommitHook, setPrimaryAgentLinkSettingsSwitchHook } from "./primary-agent-link-settings-hook.js";
import { setPrimaryAgentLinkKeyPublishedHook } from "./workload-identity.js";
import {
  PrimaryAgentLinkTrustError,
  evictPrimaryAgentLinkKeySetCache,
  primaryAgentLinkIssuer,
  primaryAgentLinkOrigin,
  primaryAgentLinkOwnOrigin,
  primaryAgentLinkExchangeKinds,
  recordPrimaryAgentLinkTrustAtBind,
  registerPrimaryAgentLinkExchangeKind,
  setPrimaryAgentLinkActsReissueHook,
  sendPrimaryAgentLinkEnvelope,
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
  constructor(readonly link: PrimaryAgentLink) {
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
  actId?: string | null;
  operation?: string | null;
  httpStatus?: number | null;
  sizeBytes?: number | null;
  runId?: string | null;
  taskId?: string | null;
  originLabel?: string | null;
  requestSha256?: string | null;
  attempt?: string | null;
  settledAt?: Date | null;
  originCommentId?: string | null;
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
    actId: row.actId ?? null,
    operation: row.operation ?? null,
    httpStatus: row.httpStatus ?? null,
    sizeBytes: row.sizeBytes ?? null,
    runId: row.runId ?? null,
    taskId: row.taskId ?? null,
    originLabel: row.originLabel ?? null,
    requestSha256: row.requestSha256 ?? null,
    attempt: row.attempt ?? null,
    settledAt: row.settledAt ?? null,
    originCommentId: row.originCommentId ?? null,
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

/**
 * The instance guard and kill switch, through instance settings' own normalisation: a missing or invalid guard
 * reads as off. Inside a transaction they are read uncached; outside, through the settings cache.
 */
async function readLinkSettings(db: Db): Promise<LinkSettings> {
  const settings = instanceSettingsService(db);
  const [general, experimental] = await Promise.all([
    settings.getGeneral({ db }),
    settings.getExperimental({ db }),
  ]);
  return {
    enabled: experimental.enablePrimaryAgentLinks === true,
    killSwitchOn: general.primaryAgentLinksStopped === true,
  };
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

/** The instance guard `enablePrimaryAgentLinks`: off (or missing, or invalid), nothing about links serves. */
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

/** Records a stored end on a half (once), advances its generation and writes its audit row, in the caller's transaction. */
async function recordEnd(tx: Db, row: PrimaryAgentLinkRow, reason: PrimaryAgentLinkEndedReason, at: Date) {
  const [updated] = await tx.update(primaryAgentLinks)
    .set({ endedAt: at, endedReason: reason, updatedAt: at })
    .where(and(halfIn(row.companyId, row.id), isNull(primaryAgentLinks.endedReason)))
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
    block === "membership_ended" || block === "primary_agent_replaced");
  return computedEnd ? { kind: computedEnd, at: new Date() } : null;
}

const iso = (value: Date | null | undefined) => value ? value.toISOString() : null;

function adminView(evaluation: PrimaryAgentLinkEvaluation): PrimaryAgentLink {
  const { link, blocks } = evaluation;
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
      admin: link.adminStoppedAt ? { at: link.adminStoppedAt.toISOString(), byUserId: link.adminStoppedByUserId } : null,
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
    actsNeedReissue: link.actsReissueNeededAt !== null,
    trustedKeys: link.trustedKeys ? link.trustedKeys.map((key) => ({ kid: key.kid, via: key.via, at: key.at })) : null,
    threadIssueId: link.threadIssueId,
    madeBy: link.madeByUserId,
    madeAt: link.madeAt.toISOString(),
    updatedAt: link.updatedAt.toISOString(),
  };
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
    canRestart: link.personStoppedAt !== null,
    canStop: link.personStoppedAt === null,
    actsNeedReissue: link.actsReissueNeededAt !== null,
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
    actId: row.actId,
    operation: row.operation,
    httpStatus: row.httpStatus,
    sizeBytes: row.sizeBytes,
    runId: row.runId,
    taskId: row.taskId,
    originLabel: row.originLabel,
    requestSha256: row.requestSha256,
    attempt: row.attempt,
    settledAt: iso(row.settledAt),
    originCommentId: row.originCommentId,
    actorType: row.actorType,
    actorId: row.actorId,
    createdAt: row.createdAt.toISOString(),
  };
}

async function linkActivity(tx: Db, link: PrimaryAgentLinkRow, actor: PrimaryAgentLinkActor, action: string, details?: Record<string, unknown>) {
  // The entity is the half; the activity names nothing about the other company. Company feeds hide it.
  const { publication } = await persistActivity(tx, {
    companyId: link.companyId, actorType: actor.actorType, actorId: actor.actorId, action,
    entityType: "primary_agent_link", entityId: link.id, details: details ?? null,
  });
  return publication;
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
  const rows = await tx.select({ id: primaryAgentLinks.id, companyId: primaryAgentLinks.companyId, stopGeneration: primaryAgentLinks.stopGeneration })
    .from(primaryAgentLinks)
    .where(companyId ? eq(primaryAgentLinks.companyId, companyId) : undefined)
    .for("update");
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
setPrimaryAgentLinkContactGate(async (db, link) => (await contactOn(db, link.companyId)) ? null : "paused");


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
    // The kinds the other server takes: a sender acts only where the last confirming answer listed `act`.
    const kinds = Array.isArray(answer.json.kinds)
      ? (answer.json.kinds as unknown[]).filter((kind): kind is string => typeof kind === "string" && /^[a-z_]{1,32}$/.test(kind)).slice(0, 16)
      : [];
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
      const kindsChanged = JSON.stringify(row.peerKinds ?? []) !== JSON.stringify(kinds);
      if (!confirms) {
        if (reset || (kindsChanged && row.stopGeneration === sentGeneration)) {
          await tx.update(primaryAgentLinks).set({ ...reset, ...(kindsChanged ? { peerKinds: kinds } : {}), updatedAt: now })
            .where(halfIn(row.companyId, row.id));
        }
        return;
      }
      // A confirmation is state on the half (a count and the last time), not an audit row.
      await tx.update(primaryAgentLinks).set({
        peerGeneration, confirmedGeneration: sentGeneration, peerConfirmedAt: row.peerConfirmedAt ?? now, peerKinds: kinds,
        peerRefusal: null, peerRefusalAt: null, updatedAt: now, assertionRefusalCount: 0,
        confirmCount: sql`${primaryAgentLinks.confirmCount} + 1`, lastConfirmedAt: now,
      }).where(halfIn(row.companyId, row.id));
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
  await sendControl(db, evaluation.link, "hello");
}

/** At most this many halves are said `hello` at once after a switch change; later passes carry on with the rest. */
export const PRIMARY_AGENT_LINK_HELLO_BATCH = 10;
/** The pause before each later pass's batch. */
const HELLO_BATCH_PAUSE_MS = 1_000;

/**
 * One batch: the next halves (by id, after `afterId`) of the company, or of the server, that hold no stored stop,
 * end or "needs re-issue" and whose generations are not confirmed now. Each one that is usable is said `hello`.
 * A half already confirmed at its generation is never contacted. Returns the id to continue after, or null.
 */
async function announceBatch(db: Db, companyId: string | null, afterId: string | null): Promise<string | null> {
  const rows = await db.select({ id: primaryAgentLinks.id, companyId: primaryAgentLinks.companyId }).from(primaryAgentLinks)
    .where(and(
      companyId ? eq(primaryAgentLinks.companyId, companyId) : undefined,
      afterId ? gt(primaryAgentLinks.id, afterId) : undefined,
      isNull(primaryAgentLinks.endedReason), isNull(primaryAgentLinks.personStoppedAt),
      isNull(primaryAgentLinks.adminStoppedAt), isNull(primaryAgentLinks.reissueNeededAt),
      or(isNull(primaryAgentLinks.confirmedGeneration), ne(primaryAgentLinks.confirmedGeneration, primaryAgentLinks.stopGeneration)),
    ))
    .orderBy(primaryAgentLinks.id)
    .limit(PRIMARY_AGENT_LINK_HELLO_BATCH);
  await Promise.allSettled(rows.map((row) => announcePrimaryAgentLinkState(db, row.companyId, row.id)));
  return rows.length === PRIMARY_AGENT_LINK_HELLO_BATCH ? rows[rows.length - 1]!.id : null;
}

const laterPasses = new WeakMap<Db, Map<string, { again: boolean }>>();

function pause(ms: number) {
  return new Promise<void>((resolve) => { setTimeout(resolve, ms).unref?.(); });
}

/**
 * Carries on after the first batch, outside the request: one batch per pause, one pass at a time for each company
 * (or the server). A pass visits each half at most once; a switch change during a pass asks for one more pass.
 */
function continueAnnouncing(db: Db, companyId: string | null, afterId: string) {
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
    let cursor: string | null = afterId;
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

/**
 * The trust decision at a bind (a make, a remake, a re-issue): the other company's published link key ids, read now
 * from the address on the half. Best effort: when they cannot be read, the half's next verified `hello`, `stop` or
 * message records the key that signed it, and an act is refused until then.
 */
async function recordTrustAtBind(db: Db, companyId: string, linkId: string, via: "make" | "reissue") {
  const [row] = await db.select().from(primaryAgentLinks).where(halfIn(companyId, linkId));
  if (!row || row.trustedKeys !== null) return;
  await recordPrimaryAgentLinkTrustAtBind(db, row, via).catch((error) => {
    logger.warn({ linkId, err: error instanceof Error ? error.name : "Error" }, "primary agent link trust not recorded at bind");
  });
}

/**
 * After a planned rotation publishes a company's next link key: every usable half of the company says `hello` once,
 * confirmed or not, in batches of ten. Each statement is signed with the active key and lists the next one, so the
 * other half adds it to the keys it trusts for acts before the next key signs, even on a link that is otherwise quiet.
 */
export async function announcePrimaryAgentLinkKeyRotation(db: Db, companyId: string) {
  let afterId: string | null = null;
  for (;;) {
    const rows: Array<{ id: string }> = await db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
      eq(primaryAgentLinks.companyId, companyId), afterId ? gt(primaryAgentLinks.id, afterId) : undefined,
      isNull(primaryAgentLinks.endedReason), isNull(primaryAgentLinks.personStoppedAt),
      isNull(primaryAgentLinks.adminStoppedAt), isNull(primaryAgentLinks.reissueNeededAt),
    )).orderBy(primaryAgentLinks.id).limit(PRIMARY_AGENT_LINK_HELLO_BATCH);
    await Promise.allSettled(rows.map((row) => announcePrimaryAgentLinkState(db, companyId, row.id)));
    if (rows.length < PRIMARY_AGENT_LINK_HELLO_BATCH) return;
    afterId = rows[rows.length - 1]!.id;
  }
}

setPrimaryAgentLinkKeyPublishedHook(announcePrimaryAgentLinkKeyRotation);

// An act came signed with a key that has no trusted path: one audit row, naming the key id only.
setPrimaryAgentLinkActsReissueHook(async (db, link, kid) => {
  await recordPrimaryAgentLinkAudit(db, {
    companyId: link.companyId, linkId: link.id, event: "acts_reissue_needed", userId: link.userId,
    primaryAgentId: link.primaryAgentId, reason: `untrusted_key:${kid.slice(0, 120)}`, localGeneration: link.stopGeneration,
    ...SYSTEM_ACTOR,
  });
});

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
    return { status: 200, json: { ok: true, state: stateOf(row, []), generation: row.stopGeneration, kinds: primaryAgentLinkExchangeKinds() } };
  }
  // A confirmation is state on the half (a count and the last time), not an audit row.
  const [updated] = await tx.update(primaryAgentLinks).set({
    peerGeneration: envelope.generation, confirmedGeneration: row.stopGeneration,
    peerConfirmedAt: row.peerConfirmedAt ?? now, peerRefusal: null, peerRefusalAt: null, updatedAt: now,
    confirmCount: sql`${primaryAgentLinks.confirmCount} + 1`, lastConfirmedAt: now,
  }).where(halfIn(row.companyId, row.id)).returning();
  return { status: 200, json: { ok: true, state: stateOf(updated ?? row, []), generation: row.stopGeneration, kinds: primaryAgentLinkExchangeKinds() } };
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

const CHECKED_AT_SKEW_MS = 60_000;

/** Links of a person's primary agents across companies: make, read, stop, restart and re-issue a half. */
export function primaryAgentLinkService(db: Db) {
  async function view(companyId: string, linkId: string): Promise<PrimaryAgentLink | null> {
    const evaluation = await evaluatePrimaryAgentLink(db, companyId, linkId, { record: false });
    return evaluation ? adminView(evaluation) : null;
  }

  async function lockedHalf(tx: Db, companyId: string, linkId: string, personUserId?: string) {
    if (!UUID.test(linkId)) throw notFound("Link not found");
    const [row] = await tx.select().from(primaryAgentLinks).where(and(
      eq(primaryAgentLinks.id, linkId), eq(primaryAgentLinks.companyId, companyId),
      personUserId ? eq(primaryAgentLinks.userId, personUserId) : undefined,
    )).for("update");
    if (!row) throw notFound("Link not found");
    return row;
  }

  /** The current checks every effective bind (a make, a remake, a move to a new address) must pass. */
  async function assertBindable(tx: Db, companyId: string, userId: string, settings: LinkSettings) {
    if (!settings.enabled) throw unprocessable("Primary agent links are not enabled on this server.", { code: CODES.linksDisabled });
    if (!await companyAllowsPrimaryAgentLinks(tx, companyId)) {
      throw unprocessable("This company's setting for primary agents across companies is off.", { code: CODES.companySettingOff });
    }
    if (settings.killSwitchOn) throw unprocessable("Primary agent links are stopped on this server.", { code: CODES.killSwitchOn });
    if (await membershipStatus(tx, companyId, userId) !== "active") {
      throw unprocessable("That person is not an active member of this company.", { code: CODES.memberInactive });
    }
    const current = await currentPrimaryAgentId(tx, companyId, userId);
    if (!current) throw unprocessable("That person has no primary agent in this company.", { code: CODES.noPrimaryAgent });
    return current;
  }

  function parsePeerServer(value: string) {
    const peerServer = primaryAgentLinkOrigin(value);
    if (!peerServer) {
      throw unprocessable("The other server must be an https origin on a public name.", { code: CODES.invalidPeerServer });
    }
    return boundedLinkField(peerServer);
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
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("update");
        const settings = await readLinkSettings(tx);
        const [existing] = await tx.select().from(primaryAgentLinks).where(and(
          eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, input.userId),
          eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerCompanyId, peerCompanyId),
        )).for("update");
        if (existing) {
          if (existing.peerUserId !== input.peer.userId) {
            return { conflict: adminView(await evaluateRow(tx, existing, { record: false, settings })) };
          }
          const evaluation = await evaluateRow(tx, existing, { record: true, settings });
          const row = evaluation.link;
          if (!(row.endedReason && row.endedAt && checkedAt > row.endedAt)) {
            return { linkId: row.id, created: false, remade: false, publications: [] as ActivityPublication[] };
          }
          const current = await assertBindable(tx, companyId, input.userId, settings);
          const now = new Date();
          const [remade] = await tx.update(primaryAgentLinks).set({
            endedAt: null, endedReason: null, primaryAgentId: current, checkedAt, localIssuer: issuer,
            peerCompanyLabel: label ?? row.peerCompanyLabel, madeByUserId: boundedLinkField(madeBy), madeAt: now, peerRefusal: null, peerRefusalAt: null,
            trustedKeys: null, trustRecordedAt: null, actsReissueNeededAt: null, updatedAt: now,
          }).where(halfIn(row.companyId, row.id)).returning();
          await advanceGenerations(tx, row.companyId, [row.id], "link_remade", { clearConfirmation: true });
          await recordPrimaryAgentLinkAudit(tx, {
            companyId, linkId: row.id, event: "link_remade", userId: input.userId, primaryAgentId: current,
            reason: row.endedReason, localGeneration: row.stopGeneration + 1, ...asUser,
          });
          const publication = await linkActivity(tx, remade!, asUser, "primary_agent_link.remade");
          return { linkId: row.id, created: false, remade: true, publications: [publication] };
        }
        const [taken] = await tx.select().from(primaryAgentLinks).where(and(
          eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.peerCompanyId, peerCompanyId),
          or(
            eq(primaryAgentLinks.userId, input.userId),
            and(eq(primaryAgentLinks.peerServer, peerServer), eq(primaryAgentLinks.peerUserId, input.peer.userId)),
          ),
        )).limit(1);
        if (taken) return { conflict: adminView(await evaluateRow(tx, taken, { record: false, settings })) };
        const current = await assertBindable(tx, companyId, input.userId, settings);
        await requireLinkSlot(tx, companyId, peerCompanyId);
        const [created] = await tx.insert(primaryAgentLinks).values({
          companyId, userId: input.userId, primaryAgentId: current, peerServer, peerCompanyId,
          peerUserId: input.peer.userId, peerCompanyLabel: label, checkedAt, localIssuer: issuer, madeByUserId: boundedLinkField(madeBy),
        }).returning();
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: created!.id, event: "link_made", userId: input.userId, primaryAgentId: current,
          localGeneration: created!.stopGeneration, ...asUser,
        });
        const publication = await linkActivity(tx, created!, asUser, "primary_agent_link.made");
        return { linkId: created!.id, created: true, remade: false, publications: [publication] };
      });
      if ("conflict" in outcome && outcome.conflict) throw new PrimaryAgentLinkConflict(outcome.conflict);
      const result = outcome as { linkId: string; created: boolean; remade: boolean; publications: ActivityPublication[] };
      publishAll(result.publications);
      if (result.created || result.remade) {
        await recordTrustAtBind(db, companyId, result.linkId, "make");
        await announcePrimaryAgentLinkState(db, companyId, result.linkId);
      }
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
      for (const row of rows) links.push(adminView(await evaluateRow(db, row, { record: false, settings })));
      return links;
    },

    /** The person's own halves in this company, with only the label they were given for the other company. */
    async listForPerson(companyId: string, userId: string): Promise<PrimaryAgentLinkForPerson[]> {
      const rows = await db.select().from(primaryAgentLinks).where(and(
        eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.userId, userId),
      )).orderBy(primaryAgentLinks.madeAt, primaryAgentLinks.id);
      const settings = await readLinkSettings(db);
      const links: PrimaryAgentLinkForPerson[] = [];
      for (const row of rows) links.push(personView(await evaluateRow(db, row, { record: false, settings })));
      return links;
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
        const [updated] = await tx.update(primaryAgentLinks).set(input.kind === "person"
          ? { personStoppedAt: now, updatedAt: now }
          : { adminStoppedAt: now, adminStoppedByUserId: boundedLinkField(input.actorUserId), updatedAt: now })
          .where(halfIn(row.companyId, row.id)).returning();
        await advanceGenerations(tx, row.companyId, [row.id], input.kind === "person" ? "person_stopped" : "admin_stopped");
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: row.id, event: "link_stopped", stopKind: input.kind, userId: row.userId,
          primaryAgentId: row.primaryAgentId, localGeneration: row.stopGeneration + 1, ...asUser,
        });
        const publication = await linkActivity(tx, updated!, asUser, "primary_agent_link.stopped", { stopKind: input.kind });
        return { row: updated!, publication, changed: true };
      });
      publishAll([result.publication]);
      if (result.changed) {
        if (input.kind === "admin") evictPrimaryAgentLinkKeySetCache({ peerServer: result.row.peerServer, peerCompanyId: result.row.peerCompanyId });
        await sendStopNotice(db, result.row);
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
        const row = await lockedHalf(tx, companyId, linkId, input.kind === "person" ? input.personUserId : undefined);
        const stopped = input.kind === "person" ? row.personStoppedAt : row.adminStoppedAt;
        if (!stopped) return { publication: null, changed: false };
        const now = new Date();
        const [updated] = await tx.update(primaryAgentLinks).set(input.kind === "person"
          ? { personStoppedAt: null, updatedAt: now }
          : { adminStoppedAt: null, adminStoppedByUserId: null, updatedAt: now })
          .where(halfIn(row.companyId, row.id)).returning();
        await advanceGenerations(tx, row.companyId, [row.id], input.kind === "person" ? "person_restarted" : "admin_restarted");
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: row.id, event: "link_restarted", stopKind: input.kind, userId: row.userId,
          primaryAgentId: row.primaryAgentId, localGeneration: row.stopGeneration + 1, ...asUser,
        });
        const publication = await linkActivity(tx, updated!, asUser, "primary_agent_link.restarted", { stopKind: input.kind });
        return { publication, changed: true };
      });
      publishAll([result.publication]);
      if (result.changed) await announcePrimaryAgentLinkState(db, companyId, linkId);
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
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("update");
        const row = await lockedHalf(tx, companyId, linkId);
        const settings = await readLinkSettings(tx);
        if (!settings.enabled) throw unprocessable("Primary agent links are not enabled on this server.", { code: CODES.linksDisabled });
        const moving = peerServer !== undefined && peerServer !== row.peerServer;
        let current: string | null = null;
        if (moving) {
          if (!checkedAt || checkedAt <= row.checkedAt) {
            throw unprocessable("A new address for the other server needs a checkedAt later than the link's.", { code: CODES.checkedAtRequired });
          }
          if (peerServer === own && row.peerCompanyId === companyId) {
            throw unprocessable("A company cannot be linked to itself.", { code: CODES.selfLink });
          }
          const [taken] = await tx.select().from(primaryAgentLinks).where(and(
            eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.peerCompanyId, row.peerCompanyId),
            eq(primaryAgentLinks.peerServer, peerServer), ne(primaryAgentLinks.id, row.id),
            or(eq(primaryAgentLinks.userId, row.userId), eq(primaryAgentLinks.peerUserId, row.peerUserId)),
          )).limit(1);
          if (taken) return { conflict: adminView(await evaluateRow(tx, taken, { record: false, settings })) };
          current = await assertBindable(tx, companyId, row.userId, settings);
          if (current !== row.primaryAgentId && !row.endedReason) {
            throw unprocessable("This person's primary agent changed: the link ended and must be remade.", { code: CODES.noPrimaryAgent });
          }
        }
        const now = new Date();
        const [updated] = await tx.update(primaryAgentLinks).set({
          reissueNeededAt: null, reissueReason: null, assertionRefusalCount: 0, localIssuer: primaryAgentLinkIssuer(own, companyId),
          peerRefusal: null, peerRefusalAt: null, trustedKeys: null, trustRecordedAt: null, actsReissueNeededAt: null,
          ...(moving ? { peerServer: peerServer!, checkedAt: checkedAt! } : {}), updatedAt: now,
        }).where(halfIn(row.companyId, row.id)).returning();
        await advanceGenerations(tx, row.companyId, [row.id], moving ? "peer_moved" : "link_reissued", { clearConfirmation: true });
        await recordPrimaryAgentLinkAudit(tx, {
          companyId, linkId: row.id, event: "link_reissued", userId: row.userId, primaryAgentId: row.primaryAgentId,
          reason: moving ? "peer_server_changed" : null, localGeneration: row.stopGeneration + 1, ...asUser,
        });
        const publication = await linkActivity(tx, updated!, asUser, "primary_agent_link.reissued", { moved: moving });
        return { publication, previousPeerServer: row.peerServer, peerCompanyId: row.peerCompanyId };
      });
      if ("conflict" in outcome && outcome.conflict) throw new PrimaryAgentLinkConflict(outcome.conflict);
      const done = outcome as { publication: ActivityPublication; previousPeerServer: string; peerCompanyId: string };
      publishAll([done.publication]);
      evictPrimaryAgentLinkKeySetCache({ peerServer: done.previousPeerServer, peerCompanyId: done.peerCompanyId });
      await recordTrustAtBind(db, companyId, linkId, "reissue");
      await announcePrimaryAgentLinkState(db, companyId, linkId);
      return (await view(companyId, linkId))!;
    },

    /** The company's link audit, newest first; for instance admins. */
    async audit(companyId: string, filter: { linkId?: string; limit: number }): Promise<PrimaryAgentLinkAuditEvent[]> {
      const rows = await db.select().from(primaryAgentLinkAuditEvents).where(and(
        eq(primaryAgentLinkAuditEvents.companyId, companyId),
        filter.linkId ? eq(primaryAgentLinkAuditEvents.linkId, filter.linkId) : undefined,
      )).orderBy(desc(primaryAgentLinkAuditEvents.createdAt), desc(primaryAgentLinkAuditEvents.id)).limit(filter.limit);
      return rows.map(auditView);
    },
  };
}

export type PrimaryAgentLinkService = ReturnType<typeof primaryAgentLinkService>;
