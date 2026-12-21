import { createHash } from "node:crypto";
import { IncomingMessage } from "node:http";
import express, { type Router } from "express";
import { inject } from "light-my-request";
import { and, eq, gte, lt, sql } from "drizzle-orm";
import { isDeepStrictEqual } from "node:util";
import {
  agents,
  authUsers,
  primaryAgentLinkActs,
  primaryAgentLinkAuditEvents,
  primaryAgentLinks,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_ACT_OPERATIONS,
  PRIMARY_AGENT_LINK_ACT_PAUSED_OPERATIONS,
  PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS,
  PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES as ACT_CODES,
  PRIMARY_AGENT_LINK_ACT_REPEAT_WINDOW_MS,
  PRIMARY_AGENT_LINK_ACTS_PER_HOUR,
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  isUuidLike,
  primaryAgentLinkActOperationArgumentSchemas,
  sendPrimaryAgentLinkActSchema,
  type PrimaryAgentLinkActOperation,
  type PrimaryAgentLinkActProjection,
  type PrimaryAgentLinkActReceipt,
  type PrimaryAgentLinkActRefusal,
} from "@paperclipai/shared";
import { DEFAULT_JSON_BODY_LIMIT } from "../http/body-limits.js";
import { errorHandler } from "../middleware/error-handler.js";
import { loadResponsibleUserMemberships } from "../middleware/auth.js";
import { logger } from "../middleware/logger.js";
import { runWithPrimaryAgentLinkActOrigin } from "./primary-agent-link-act-origin.js";
import {
  checkPrimaryAgentLinkSender,
  primaryAgentLinkActOrigin,
  primaryAgentLinkBlockedRefusal,
  primaryAgentLinkStandardScope,
  refusePrimaryAgentLinkSender as refuse,
  type PrimaryAgentLinkSenderActor,
} from "./primary-agent-link-sender.js";
import {
  PrimaryAgentLinkTrustError,
  registerPrimaryAgentLinkExchangeKind,
  sendPrimaryAgentLinkEnvelope,
  type PrimaryAgentLinkExchangeAnswer,
  type PrimaryAgentLinkRow,
} from "./primary-agent-link-trust.js";
import {
  announcePrimaryAgentLinkState,
  evaluatePrimaryAgentLink,
  recordPrimaryAgentLinkAudit,
  recordPrimaryAgentLinkPeerAnswer,
} from "./primary-agent-links.js";
import { postgresErrorCode, retryTransientLockContention } from "./transient-lock-contention.js";

/**
 * Acts over a primary agent link. A person's primary agent here asks, from a run the person's own chat message
 * started, for one listed operation to run as the same person's primary agent in the other company. The receiving
 * server runs it through its own routes, with every guard, permission decision and activity row a run's call gets,
 * and answers a projection. Each act has one identity (the link, the act id and the hash of its request), one
 * receipt on each server, one change and one settlement; a repeat answers from the receipt.
 */

const IN_FLIGHT_STALE_MS = 5 * 60_000;
const SEND_ATTEMPTS = 3;
const SAFE_CODE = /^[A-Za-z0-9_.:-]{1,100}$/;

/** A name-based UUID (version 5 layout) derived from text, so the same inputs always give the same id. */
function uuidFrom(text: string) {
  const hex = createHash("sha256").update(text).digest("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-5${hex.slice(13, 16)}-${((parseInt(hex[16]!, 16) & 3) | 8).toString(16)}${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

/** The act id for one request of one task over one link: the same key from the same task names the same act. */
export function primaryAgentLinkActId(linkId: string, sourceTaskId: string, idempotencyKey: string) {
  return uuidFrom(`act:${linkId}:${sourceTaskId}:${idempotencyKey}`);
}

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value as Record<string, unknown>).sort()
      .map((key) => `${JSON.stringify(key)}:${canonical((value as Record<string, unknown>)[key])}`).join(",")}}`;
  }
  return JSON.stringify(value ?? null);
}

/** The hash an act's identity binds: the operation and its arguments, in a canonical form both servers compute alike. */
export function primaryAgentLinkActRequestSha256(operation: string, args: Record<string, unknown>) {
  return createHash("sha256").update(canonical({ operation, arguments: args })).digest("hex");
}

function isListed(operation: string): operation is PrimaryAgentLinkActOperation {
  return (PRIMARY_AGENT_LINK_ACT_OPERATIONS as readonly string[]).includes(operation);
}

function argumentsFit(operation: PrimaryAgentLinkActOperation, args: Record<string, unknown>) {
  return primaryAgentLinkActOperationArgumentSchemas[operation].safeParse(args).success;
}

// ---- What each assembled server lends this layer: its own API routes, for running an act's call ----

export type PrimaryAgentLinkActCall = (
  actor: Express.Request["actor"],
  method: "GET" | "PATCH",
  path: string,
  body?: unknown,
) => Promise<{ status: number; json: unknown }>;

const dispatchers = new WeakMap<object, PrimaryAgentLinkActCall>();

/** Registers how this server runs an act's call: through its own API routes, with the actor the act builds. */
export function configurePrimaryAgentLinkActDispatch(db: Db, call: PrimaryAgentLinkActCall) {
  dispatchers.set(db, call);
}

/**
 * Runs one call through the API router in this process, as a request with the given actor: every route guard, every
 * permission decision and every activity row runs as it does for a run's call. Nothing else reaches the router: no
 * header, cookie or credential is read, and the actor is set by the act, never by the other server.
 */
export function createPrimaryAgentLinkActDispatch(api: Router, parentLocals?: Record<string, unknown>): PrimaryAgentLinkActCall {
  return async (actor, method, path, body) => {
    const app = express();
    if (parentLocals) {
      Object.defineProperty(app.locals, "paperclipDatabaseClosing", {
        get: () => parentLocals.paperclipDatabaseClosing === true,
      });
    }
    // light-my-request adapts the parent prototypes of app.request/response; clone them so real traffic is untouched.
    for (const target of [app.request, app.response]) {
      const parent = Object.getPrototypeOf(target);
      Object.setPrototypeOf(target, Object.create(Object.getPrototypeOf(parent), Object.getOwnPropertyDescriptors(parent)));
    }
    app.use(express.json({ limit: DEFAULT_JSON_BODY_LIMIT }));
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", api);
    app.use("/api", (_req, res) => { res.status(404).json({ error: "API route not found" }); });
    app.use(errorHandler);
    const response = await inject(app, {
      method, url: `/api${path}`, Request: IncomingMessage,
      ...(body === undefined ? {} : { payload: JSON.stringify(body), headers: { "content-type": "application/json" } }),
    });
    let json: unknown = null;
    try { json = response.payload ? JSON.parse(response.payload) : null; } catch { json = null; }
    return { status: response.statusCode, json };
  };
}

// ---- Projections: the fields named for each operation, never a whole record ----

const asRecord = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const asString = (value: unknown) => typeof value === "string" ? value : null;
const asIso = (value: unknown) => {
  if (typeof value !== "string" && !(value instanceof Date)) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
};

/** A route's refusal, as codes only: its machine code and reason, each a short token, never its text. */
function refusalOf(json: unknown): PrimaryAgentLinkActRefusal {
  const body = asRecord(json);
  const details = asRecord(body.details);
  const code = asString(body.code) ?? asString(details.code);
  const reason = asString(details.reason) ?? asString(body.reason);
  return { code: code && SAFE_CODE.test(code) ? code : null, reason: reason && SAFE_CODE.test(reason) ? reason : null };
}

type ActOutcome = { status: number; projection: PrimaryAgentLinkActProjection | null; refusal: PrimaryAgentLinkActRefusal | null };

const refused = (status: number, code: string): ActOutcome => ({ status, projection: null, refusal: { code, reason: null } });

/** The settings that must not move when only the model changes: the harness, the provider and the AI connection binding. */
function bindingOf(agent: Record<string, unknown>) {
  const adapterConfig = asRecord(agent.adapterConfig);
  const runtimeConfig = asRecord(agent.runtimeConfig);
  return {
    adapterType: agent.adapterType ?? null,
    provider: adapterConfig.provider ?? null,
    acpxAgent: adapterConfig.acpxAgent ?? null,
    engine: adapterConfig.engine ?? null,
    aiConnection: runtimeConfig.aiConnection ?? null,
  };
}

async function revisionTime(call: PrimaryAgentLinkActCall, actor: Express.Request["actor"], agentId: string, fallback: unknown) {
  const revisions = await call(actor, "GET", `/agents/${agentId}/config-revisions`);
  const newest = Array.isArray(revisions.json) ? asRecord(revisions.json[0]) : {};
  return asIso(newest.createdAt) ?? asIso(fallback);
}

async function runOperation(db: Db, call: PrimaryAgentLinkActCall, input: {
  actor: Express.Request["actor"]; companyId: string; operation: PrimaryAgentLinkActOperation; args: Record<string, unknown>; actingAgentId: string;
}): Promise<ActOutcome> {
  const target = asString(input.args.agentId) ?? input.actingAgentId;
  if (input.operation === "agent.read") {
    const read = await call(input.actor, "GET", `/agents/${target}/configuration`);
    if (read.status < 200 || read.status >= 300) return { status: read.status, projection: null, refusal: refusalOf(read.json) };
    const agent = asRecord(read.json);
    return { status: read.status, refusal: null, projection: {
      agentId: asString(agent.id) ?? target,
      model: asString(asRecord(agent.adapterConfig).model),
      configurationRevision: asString(agent.configurationRevision) ?? "",
      revisionAt: await revisionTime(call, input.actor, target, agent.updatedAt),
    } };
  }
  if (input.operation === "agent.model.update") {
    // The saved state the change applies to. It is shown only after the route accepted the change with the caller's
    // configuration revision, so it is the state that revision names.
    const [before] = await db.select().from(agents).where(and(eq(agents.id, target), eq(agents.companyId, input.companyId)));
    const changed = await call(input.actor, "PATCH", `/agents/${target}`, {
      adapterConfig: { model: input.args.model },
      expectedConfigurationRevision: input.args.expectedConfigurationRevision,
    });
    if (changed.status < 200 || changed.status >= 300) return { status: changed.status, projection: null, refusal: refusalOf(changed.json) };
    const after = asRecord(changed.json);
    return { status: changed.status, refusal: null, projection: {
      agentId: asString(after.id) ?? target,
      previousModel: before ? asString(asRecord(before.adapterConfig).model) : null,
      model: asString(asRecord(after.adapterConfig).model),
      providerHarnessAndBindingUnchanged: before ? isDeepStrictEqual(bindingOf(before as unknown as Record<string, unknown>), bindingOf(after)) : false,
      configurationRevision: asString(after.configurationRevision) ?? "",
      revisionAt: await revisionTime(call, input.actor, target, after.updatedAt),
    } };
  }
  const runs = await call(input.actor, "GET", `/companies/${input.companyId}/heartbeat-runs?agentId=${target}&limit=1`);
  if (runs.status < 200 || runs.status >= 300) return { status: runs.status, projection: null, refusal: refusalOf(runs.json) };
  const last = Array.isArray(runs.json) && runs.json.length > 0 ? asRecord(runs.json[0]) : null;
  const usage = asRecord(last?.usageJson);
  const profile = asRecord(last?.runnerProfileJson);
  return { status: runs.status, refusal: null, projection: {
    agentId: target,
    run: last ? {
      runId: asString(last.id) ?? "",
      status: asString(last.status) ?? "",
      model: asString(usage.model) ?? asString(profile.model) ?? null,
      startedAt: asIso(last.startedAt),
      finishedAt: asIso(last.finishedAt),
    } : null,
  } };
}

// ---- Receipts ----

type ActRow = typeof primaryAgentLinkActs.$inferSelect;

function receiptOf(row: ActRow, replayed: boolean): PrimaryAgentLinkActReceipt {
  const projection = row.projection ?? null;
  const refusal = projection && "refusal" in projection ? projection.refusal as PrimaryAgentLinkActRefusal : null;
  const result = projection && "result" in projection ? projection.result as PrimaryAgentLinkActProjection : null;
  return {
    linkId: row.linkId, actId: row.actId, operation: row.operation, state: row.state,
    status: row.state === "settled" ? row.httpStatus : null, result: row.state === "settled" ? result : null,
    refusal: row.state === "settled" ? refusal : null, replayed,
  };
}

/** Drops this half's receipts whose time is up, scoped by its company: they are kept for a bounded time only. */
async function pruneReceipts(tx: Db, link: PrimaryAgentLinkRow) {
  await tx.delete(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, link.companyId),
    eq(primaryAgentLinkActs.linkId, link.id), lt(primaryAgentLinkActs.expiresAt, new Date())));
}

async function actsInLastHour(tx: Db, link: PrimaryAgentLinkRow, direction: "outbound" | "inbound") {
  const [row] = await tx.select({ count: sql<number>`count(*)::int` }).from(primaryAgentLinkActs).where(and(
    eq(primaryAgentLinkActs.companyId, link.companyId), eq(primaryAgentLinkActs.linkId, link.id),
    eq(primaryAgentLinkActs.direction, direction), gte(primaryAgentLinkActs.createdAt, new Date(Date.now() - 3_600_000)),
  ));
  return row?.count ?? 0;
}

/** Settles a receipt once (and its one audit row with it): a second settlement finds nothing to change. */
async function settle(tx: Db, row: ActRow, outcome: { state: "settled" | "outcome_unknown"; status: number | null;
  projection: PrimaryAgentLinkActProjection | null; refusal: PrimaryAgentLinkActRefusal | null; answerBytes: number | null }) {
  const now = new Date();
  const stored = outcome.state === "settled"
    ? (outcome.refusal ? { refusal: outcome.refusal } : { result: outcome.projection })
    : null;
  const [updated] = await tx.update(primaryAgentLinkActs).set({
    state: outcome.state, httpStatus: outcome.status, projection: stored as Record<string, unknown> | null,
    answerBytes: outcome.answerBytes, settledAt: outcome.state === "settled" ? now : null, updatedAt: now,
  }).where(and(eq(primaryAgentLinkActs.id, row.id), sql`${primaryAgentLinkActs.state} <> 'settled'`)).returning();
  if (!updated) return null;
  const result = outcome.state === "outcome_unknown" ? "outcome_unknown" : outcome.refusal ? "refused" : "settled";
  await tx.update(primaryAgentLinkAuditEvents).set({
    result, reason: outcome.refusal?.code ?? null, httpStatus: outcome.status, sizeBytes: outcome.answerBytes,
  }).where(and(eq(primaryAgentLinkAuditEvents.companyId, row.companyId), eq(primaryAgentLinkAuditEvents.linkId, row.linkId),
    eq(primaryAgentLinkAuditEvents.actId, row.actId),
    eq(primaryAgentLinkAuditEvents.event, row.direction === "outbound" ? "act_sent" : "act_received")));
  return updated;
}

// ---- Send ----

function rolledBackContention(error: unknown) {
  const code = postgresErrorCode(error);
  return code === "40P01" || code === "40001";
}

/** Exchange refusals: nothing ran on the other server, and the code says why. Anything else is no usable answer. */
const EXCHANGE_REFUSALS = new Set<string>([
  CODES.noLink, CODES.stopped, CODES.paused, CODES.staleGeneration, CODES.statementReplayed, CODES.statementLimit,
  CODES.bodyTooLarge, CODES.assertionInvalid, ACT_CODES.conflict, ACT_CODES.rateLimited, ACT_CODES.keyNotTrusted,
  ACT_CODES.unavailable,
]);

/** What one answer from the other server means for the sender's receipt. */
function readAnswer(answer: PrimaryAgentLinkExchangeAnswer, actId: string) {
  const json = answer.json;
  const answerBytes = Buffer.byteLength(JSON.stringify(json), "utf8");
  if (answer.status === 200 && json.result === "settled" && json.actId === actId && typeof json.status === "number") {
    const refusal = json.refusal ? refusalOf({ code: asRecord(json.refusal).code, reason: asRecord(json.refusal).reason }) : null;
    const projection = json.refusal ? null : (asRecord(json.projection) as unknown as PrimaryAgentLinkActProjection);
    return { state: "settled" as const, status: json.status, projection, refusal, answerBytes };
  }
  const code = typeof json.code === "string" ? json.code : null;
  // An older build answers an unknown kind with envelope_invalid: it cannot act yet. Nothing more is claimed.
  if (answer.status === 422 && code === CODES.envelopeInvalid) {
    return { state: "settled" as const, status: 422, projection: null, refusal: { code: ACT_CODES.notSupported, reason: null }, answerBytes };
  }
  if (answer.status >= 400 && answer.status < 500 && code && EXCHANGE_REFUSALS.has(code)) {
    return { state: "settled" as const, status: answer.status, projection: null, refusal: { code, reason: null }, answerBytes };
  }
  // No answer, a server error, an answer too large or not understood, or the act still running there: unknown.
  return { state: "outcome_unknown" as const, status: null, projection: null, refusal: null, answerBytes: answer.status === 0 ? null : answerBytes };
}

/**
 * Sends one act from the calling primary agent over its person's link. The receipt and the act's audit row commit
 * first; then one attempt is made and its outcome returned. The same idempotencyKey from the same task names the
 * same act: settled, it answers from the receipt; unknown or unanswered, it is sent again with the same identity (only
 * within the repeat window), and the other server answers from its own receipt. Another request under the same key
 * is refused `act_conflict`.
 */
export async function sendPrimaryAgentLinkAct(
  db: Db,
  actor: PrimaryAgentLinkSenderActor,
  linkId: string,
  value: unknown,
): Promise<{ receipt: PrimaryAgentLinkActReceipt; created: boolean }> {
  const parsed = sendPrimaryAgentLinkActSchema.safeParse(value);
  if (!parsed.success) throw refuse(400, ACT_CODES.argumentsInvalid, "An act needs operation, arguments and idempotencyKey only.");
  const input = parsed.data;
  const scope = primaryAgentLinkStandardScope(actor);
  if (!isUuidLike(linkId)) throw refuse(404, "not_found", "Link not found.");
  // Refused before anything is read, written or sent: an operation that is not listed, or arguments that do not fit it.
  if (!isListed(input.operation)) {
    throw refuse(422, ACT_CODES.operationNotAllowed, `An act runs only ${PRIMARY_AGENT_LINK_ACT_OPERATIONS.join(", ")}.`);
  }
  const operation = input.operation;
  if (!argumentsFit(operation, input.arguments)) {
    throw refuse(422, ACT_CODES.argumentsInvalid, operation === "agent.model.update"
      ? "A model change takes model and expectedConfigurationRevision (and optionally agentId) only."
      : "This operation takes agentId only.");
  }
  const requestSha256 = primaryAgentLinkActRequestSha256(operation, input.arguments);

  const acceptOnce = () => db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const { context, person, evaluation } = await checkPrimaryAgentLinkSender(tx, actor, linkId, scope);
    await primaryAgentLinkActOrigin(tx, { context, agentId: actor.agentId, person });
    const link = evaluation.link;
    const actId = primaryAgentLinkActId(link.id, context.source.id, input.idempotencyKey);
    const [prior] = await tx.select().from(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, link.companyId), eq(primaryAgentLinkActs.linkId, link.id),
      eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId),
    )).for("update");
    const now = new Date();
    if (prior) {
      if (prior.requestSha256 !== requestSha256) {
        throw refuse(409, ACT_CODES.conflict, "This idempotencyKey was already used for another act.");
      }
      if (prior.state === "settled") return { row: prior, link, send: false, created: false };
      if (now.getTime() - prior.createdAt.getTime() > PRIMARY_AGENT_LINK_ACT_REPEAT_WINDOW_MS) {
        throw refuse(409, ACT_CODES.repeatExpired, "This act's outcome is unknown and too old to send again; read the agent to learn its state.");
      }
      // Another attempt holds it now: its answer settles it.
      if (prior.state === "in_progress" && prior.lastAttemptAt && now.getTime() - prior.lastAttemptAt.getTime() < IN_FLIGHT_STALE_MS) {
        return { row: prior, link, send: false, created: false };
      }
      if (!evaluation.usable) throw primaryAgentLinkBlockedRefusal(evaluation);
      if (!evaluation.pairConfirmed || link.stopGeneration !== prior.localGeneration || link.peerGeneration !== prior.peerGeneration) {
        // The act was accepted on other generations: it is sent again only on the ones it was accepted on.
        if (!evaluation.pairConfirmed) return { needsHello: true as const };
        throw refuse(409, CODES.linkPaused, "This link's generations moved since the act was sent; its outcome stays unknown. Read the agent to learn its state.");
      }
      const [again] = await tx.update(primaryAgentLinkActs).set({
        state: "in_progress", attempts: prior.attempts + 1, lastAttemptAt: now, updatedAt: now,
      }).where(eq(primaryAgentLinkActs.id, prior.id)).returning();
      return { row: again!, link, send: true, created: false };
    }
    if (!evaluation.usable) throw primaryAgentLinkBlockedRefusal(evaluation);
    if (!evaluation.pairConfirmed) return { needsHello: true as const };
    if (await actsInLastHour(tx, link, "outbound") >= PRIMARY_AGENT_LINK_ACTS_PER_HOUR) {
      throw refuse(429, ACT_CODES.rateLimited, "Too many acts on this link in the last hour.");
    }
    await pruneReceipts(tx, link);
    const targetAgentId = typeof input.arguments.agentId === "string" ? input.arguments.agentId : null;
    const [row] = await tx.insert(primaryAgentLinkActs).values({
      companyId: link.companyId, linkId: link.id, direction: "outbound", actId, requestSha256, operation, state: "in_progress",
      targetAgentId, agentId: actor.agentId, sourceRunId: actor.runId, sourceTaskId: context.source.id,
      localGeneration: link.stopGeneration, peerGeneration: link.peerGeneration, attempts: 1, lastAttemptAt: now,
      expiresAt: new Date(now.getTime() + PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS),
    }).returning();
    // The act's one row on this server, written before it is sent and completed when it settles.
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: link.companyId, linkId: link.id, event: "act_sent", direction: "outbound", userId: link.userId,
      primaryAgentId: actor.agentId, actId, operation, result: "in_progress", runId: actor.runId, taskId: context.source.id,
      localGeneration: link.stopGeneration, peerGeneration: link.peerGeneration, actorType: "agent", actorId: actor.agentId,
    });
    return { row: row!, link, send: true, created: true };
  });

  const accept = () => retryTransientLockContention(acceptOnce, SEND_ATTEMPTS, { shouldRetry: rolledBackContention })
    .catch((error: unknown) => {
      if (!rolledBackContention(error)) throw error;
      throw refuse(503, "act_unconfirmed", "The act could not be saved: other writes kept conflicting. Send it again with the same idempotencyKey.");
    });

  let accepted = await accept();
  if ("needsHello" in accepted) {
    // The two generations are not confirmed: say hello once, then accept against the confirmed ones or refuse.
    await announcePrimaryAgentLinkState(db, actor.companyId, linkId);
    accepted = await accept();
    if ("needsHello" in accepted) throw refuse(409, CODES.linkPaused, "The other company's server has not confirmed this link yet.");
  }
  const { row, link, send, created } = accepted;
  if (!send) return { receipt: receiptOf(row, true), created: false };

  let answer: PrimaryAgentLinkExchangeAnswer;
  try {
    answer = await sendPrimaryAgentLinkEnvelope(db, link, {
      kind: "act", generation: row.localGeneration, peerGeneration: row.peerGeneration ?? undefined,
      actId: row.actId, operation: row.operation, arguments: input.arguments,
    });
  } catch (error) {
    const code = error instanceof PrimaryAgentLinkTrustError ? error.code : "server_error";
    if (!(error instanceof PrimaryAgentLinkTrustError)) {
      logger.warn({ linkId: link.id, actId: row.actId, err: error instanceof Error ? error.name : "Error" }, "primary agent link act attempt failed");
    }
    // Signing failed here: nothing was sent, so the act settles as refused by this server.
    answer = { status: 409, json: { code: code === "needs_reissue" ? CODES.needsReissue : code } };
  }
  const read = readAnswer(answer, row.actId);
  const settled = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    // The half first, then the receipt: the order every act and every stop takes.
    await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks)
      .where(and(eq(primaryAgentLinks.companyId, row.companyId), eq(primaryAgentLinks.id, row.linkId))).for("update");
    const [current] = await tx.select().from(primaryAgentLinkActs).where(eq(primaryAgentLinkActs.id, row.id)).for("update");
    if (!current || current.state === "settled") return current ?? row;
    return (await settle(tx, current, read)) ?? current;
  });
  if (answer.status !== 0 && answer.status !== 200) await recordPrimaryAgentLinkPeerAnswer(db, link, row.localGeneration, answer);
  return { receipt: receiptOf(settled, !created), created };
}

// ---- Receive ----

/** Who an act came from, as this server names it: only from its own half (the person here, and the label the admin gave). */
async function originLabel(tx: Db, link: PrimaryAgentLinkRow) {
  const [person] = await tx.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, link.userId));
  const name = person?.name?.trim() || "This person";
  let other = link.peerCompanyLabel?.trim() || "";
  if (!other) {
    try { other = new URL(link.peerServer).host; } catch { other = "another company"; }
  }
  return `${name.slice(0, 80)}'s primary agent in ${other.slice(0, 120)} (over a link)`;
}

function exchangeRefusal(status: number, code: string, message: string, extra: Record<string, unknown> = {}): PrimaryAgentLinkExchangeAnswer {
  return { status, json: { error: message, code, ...extra } };
}

function settledAnswer(row: ActRow, replayed: boolean): PrimaryAgentLinkExchangeAnswer {
  const stored = row.projection ?? {};
  return { status: 200, json: {
    result: "settled", actId: row.actId, operation: row.operation, status: row.httpStatus,
    ...("refusal" in stored ? { refusal: stored.refusal } : { projection: stored.result ?? null }), replayed,
  } };
}

registerPrimaryAgentLinkExchangeKind("act", async ({ db, link: verified, envelope }) => {
  const actId = envelope.actId;
  const operation = envelope.operation;
  const args = envelope.arguments ?? {};
  if (!actId || !operation || typeof envelope.peerGeneration !== "number") {
    return exchangeRefusal(422, CODES.envelopeInvalid, "An act needs an id, an operation and the generations it was sent on.");
  }
  const requestSha256 = primaryAgentLinkActRequestSha256(operation, args);
  const accepted = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    // The half under its lock: every stored stop, the member, the person's current primary agent.
    const evaluation = await evaluatePrimaryAgentLink(tx, verified.companyId, verified.id, { lock: true });
    if (!evaluation) return { answer: exchangeRefusal(404, CODES.noLink, "No link matches.") };
    const link = evaluation.link;
    if (!evaluation.usable || !evaluation.primaryAgentId) {
      const stopped = evaluation.blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block));
      return { answer: exchangeRefusal(409, stopped ? CODES.stopped : CODES.paused, stopped ? "This link is stopped." : "This link is paused.") };
    }
    // Both generations are the confirmed ones the act was sent on.
    if (!evaluation.pairConfirmed || link.peerGeneration !== envelope.generation || link.stopGeneration !== envelope.peerGeneration) {
      return { answer: exchangeRefusal(409, CODES.staleGeneration, "This act was sent on generations that are no longer the confirmed ones.",
        { generation: link.stopGeneration }) };
    }
    // The operation's identity: new, a repeat (answered from the receipt) or a conflict.
    const [prior] = await tx.select().from(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, link.companyId), eq(primaryAgentLinkActs.linkId, link.id),
      eq(primaryAgentLinkActs.direction, "inbound"), eq(primaryAgentLinkActs.actId, actId),
    )).for("update");
    if (prior) {
      if (prior.requestSha256 !== requestSha256) {
        return { answer: exchangeRefusal(409, ACT_CODES.conflict, "This act id was already used for another request.") };
      }
      if (prior.state === "settled") return { answer: settledAnswer(prior, true) };
      return { answer: exchangeRefusal(409, "act_in_progress", "This act is still running here; ask again later with the same id.") };
    }
    if (await actsInLastHour(tx, link, "inbound") >= PRIMARY_AGENT_LINK_ACTS_PER_HOUR) {
      return { answer: exchangeRefusal(429, ACT_CODES.rateLimited, "Too many acts on this link in the last hour.") };
    }
    await pruneReceipts(tx, link);
    const actingAgentId = evaluation.primaryAgentId;
    const label = await originLabel(tx, link);
    const listed = isListed(operation) ? operation : null;
    const targetAgentId = typeof args.agentId === "string" && isUuidLike(args.agentId) ? args.agentId : (listed ? actingAgentId : null);
    const now = new Date();
    const [row] = await tx.insert(primaryAgentLinkActs).values({
      companyId: link.companyId, linkId: link.id, direction: "inbound", actId, requestSha256, operation: operation.slice(0, 64),
      state: "in_progress", targetAgentId, agentId: actingAgentId, localGeneration: link.stopGeneration,
      peerGeneration: envelope.generation, attempts: 1, lastAttemptAt: now,
      expiresAt: new Date(now.getTime() + PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS),
    }).returning();
    // Every access is recorded here, reads included, before it runs, with the name of where it came from.
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: link.companyId, linkId: link.id, event: "act_received", direction: "inbound", userId: link.userId,
      primaryAgentId: actingAgentId, actId, operation: operation.slice(0, 64), result: "in_progress", originLabel: label,
      localGeneration: link.stopGeneration, peerGeneration: envelope.generation, actorType: "agent", actorId: actingAgentId,
    });
    // The act's own rules, before anything runs: the list, the arguments, and the receiving primary agent's state.
    const [agent] = await tx.select({ status: agents.status, lifecycleHolds: agents.lifecycleHolds }).from(agents)
      .where(and(eq(agents.id, actingAgentId), eq(agents.companyId, link.companyId)));
    let early: ActOutcome | null = null;
    if (!listed) early = refused(422, ACT_CODES.operationNotAllowed);
    else if (!argumentsFit(listed, args)) early = refused(422, ACT_CODES.argumentsInvalid);
    else if (!agent || ["terminated", "pending_approval"].includes(agent.status) || agent.lifecycleHolds?.includes("setup")) {
      early = refused(409, ACT_CODES.agentUnavailable);
    } else if (agent.status === "paused" && !PRIMARY_AGENT_LINK_ACT_PAUSED_OPERATIONS.includes(listed)) {
      early = refused(409, ACT_CODES.agentPaused);
    }
    if (early) {
      const settledRow = await settle(tx, row!, { state: "settled", ...early, answerBytes: null });
      return { answer: settledAnswer(settledRow ?? row!, false) };
    }
    return { run: { row: row!, link, operation: listed!, actingAgentId, label } };
  });
  if (!accepted.run) return accepted.answer!;

  const { row, link, operation: listed, actingAgentId, label } = accepted.run;
  const call = dispatchers.get(db);
  let outcome: ActOutcome;
  if (!call) {
    outcome = refused(503, ACT_CODES.unavailable);
  } else {
    // As the half's current primary agent, in the half's company, for the half's person, over the link, with no run.
    const actor: Express.Request["actor"] = {
      type: "agent", agentId: actingAgentId, companyId: link.companyId, keyScope: { kind: "standard" },
      onBehalfOfUserId: link.userId,
      onBehalfOfMemberships: await loadResponsibleUserMemberships(db, { companyId: link.companyId, userId: link.userId }),
      source: "primary_agent_link",
    };
    try {
      outcome = await runWithPrimaryAgentLinkActOrigin({ linkId: link.id, actId: row.actId, agentId: actingAgentId, label },
        () => runOperation(db, call, { actor, companyId: link.companyId, operation: listed, args, actingAgentId }));
    } catch (error) {
      logger.warn({ linkId: link.id, actId: row.actId, err: error instanceof Error ? error.name : "Error" }, "primary agent link act failed to run");
      outcome = refused(500, "act_failed");
    }
  }
  const answerBytes = Buffer.byteLength(JSON.stringify(outcome.projection ?? outcome.refusal ?? {}), "utf8");
  const settledRow = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const [current] = await tx.select().from(primaryAgentLinkActs).where(eq(primaryAgentLinkActs.id, row.id)).for("update");
    if (!current) return row;
    return (await settle(tx, current, { state: "settled", ...outcome, answerBytes })) ?? current;
  });
  return settledAnswer(settledRow, false);
});
