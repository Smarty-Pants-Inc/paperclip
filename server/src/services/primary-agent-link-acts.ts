import { createHash } from "node:crypto";
import { IncomingMessage } from "node:http";
import { isDeepStrictEqual } from "node:util";
import express, { type Router } from "express";
import { inject } from "light-my-request";
import { and, desc, eq, gt, gte, isNotNull, lt, or, sql } from "drizzle-orm";
import {
  agents,
  authUsers,
  primaryAgentLinkActs,
  primaryAgentLinkAuditEvents,
  primaryAgentLinks,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_ACT_IN_PROGRESS_BOUND_MS,
  PRIMARY_AGENT_LINK_ACT_OPERATIONS,
  PRIMARY_AGENT_LINK_ACT_RECEIPT_PURGE_INTERVAL_MS,
  PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS,
  PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES as ACT_CODES,
  PRIMARY_AGENT_LINK_ACT_REPEAT_WINDOW_MS,
  PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS,
  PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_WINDOW_MS,
  PRIMARY_AGENT_LINK_ACTS_PER_HOUR,
  PRIMARY_AGENT_LINK_ASSERTION_LIFETIME_SECONDS,
  PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS,
  PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES,
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  isUuidLike,
  primaryAgentLinkActOperationArgumentSchemas,
  sendPrimaryAgentLinkActSchema,
  type PrimaryAgentLinkActOperation,
  type PrimaryAgentLinkActProjection,
  type PrimaryAgentLinkActReceipt,
  type PrimaryAgentLinkActRefusal,
  type PrimaryAgentLinkActState,
  type PrimaryAgentLinkExchangeEnvelope,
} from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { DEFAULT_JSON_BODY_LIMIT } from "../http/body-limits.js";
import { errorHandler } from "../middleware/error-handler.js";
import { loadResponsibleUserMemberships } from "../middleware/auth.js";
import { logger } from "../middleware/logger.js";
import { hasActAuditRoom, linkCompanyIds } from "./primary-agent-link-storage.js";
import { projectionFits, shownModel } from "./primary-agent-link-act-projection.js";
import { runWithPrimaryAgentLinkActOrigin } from "./primary-agent-link-act-origin.js";
import {
  blockedRefusal,
  checkPrimaryAgentLinkSender,
  assertPersonHasNotDeclined,
  assertPersonHasNotWrittenSince,
  primaryAgentLinkActOrigin,
  refusePrimaryAgentLinkSender as refuse,
  standardScope,
  type PrimaryAgentLinkSenderActor,
} from "./primary-agent-link-sender.js";
import {
  PRIMARY_AGENT_LINK_EXCHANGE_TIMEOUT_MS,
  PrimaryAgentLinkTrustError,
  primaryAgentLinkServerApproved,
  registerPrimaryAgentLinkExchangeKind,
  sendPrimaryAgentLinkEnvelope,
  type PrimaryAgentLinkExchangeAnswer,
  type PrimaryAgentLinkRow,
} from "./primary-agent-link-trust.js";
import {
  announcePrimaryAgentLinkState,
  evaluatePrimaryAgentLink,
  primaryAgentLinksEnabled,
  recordPrimaryAgentLinkAudit,
  recordPrimaryAgentLinkPeerAnswer,
  setPrimaryAgentLinkActGuardHook,
} from "./primary-agent-links.js";
import { postgresErrorCode, retryTransientLockContention } from "./transient-lock-contention.js";

/**
 * Acts over a primary agent link. A person's primary agent here asks, from a run the person's own chat message
 * started, for one listed operation to run as the same person's primary agent in the other company. The receiving
 * server runs it through its own routes, with every guard, permission decision and activity row a run's call gets,
 * and answers a projection. Each act has one identity (the link, the act id and the hash of its request), one
 * receipt on each server and one row in each server's link audit, one change and one settlement; a repeat answers
 * from the receipt and never runs again. Past the receipt's retention a read and a repeat are refused
 * `act_receipt_expired`, with the status the audit row keeps; it never runs again then either.
 *
 * The settlement used: the receiving server claims the act (receipt `in_progress` and its audit row) in one
 * transaction, runs the operation through its route stack, and settles in a second transaction. The route stack is
 * kept because it runs every route check, permission decision and activity row exactly as for a run's call; it opens
 * its own transactions, so the change and the settlement are not one transaction. What closes the gap: a receipt
 * still `in_progress` past its bound (the exchange's 15 s plus a 45 s margin) becomes `outcome_unknown` at the next
 * repeat or status query and at server start. The sender also checks after the bound if it restarted sooner.
 * An unknown act never runs again; the sender then reads the agent.
 */

const IN_FLIGHT_STALE_MS = 5 * 60_000;
const SEND_ATTEMPTS = 3;
/**
 * How long after an attempt the other server can still accept it: its statement's life, the clock allowance that server
 * adds, the allowance again because its clock may run behind, and the last whole second. A status query signed later
 * than this and accepted there shows that server's clock is past the attempt's end, so a miss is then final.
 */
const ATTEMPT_ACCEPTED_FOR_MS = (PRIMARY_AGENT_LINK_ASSERTION_LIFETIME_SECONDS + 2 * PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS + 1) * 1000;
const SAFE_CODE = /^[A-Za-z0-9_.:-]{1,100}$/;
/** What an inbound receipt and its audit row keep for an operation not on this server's list: never the sender's own text. */
const UNLISTED_OPERATION = "unlisted";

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

/**
 * The arguments as they stand fit the operation. Both servers ask this, so neither rests on the other's check. A trimmed value can
 * pass the model limit while its original is oversized, and a name that would be masked must not cross at all.
 */
function argumentsFit(operation: PrimaryAgentLinkActOperation, args: Record<string, unknown>) {
  const checked = primaryAgentLinkActOperationArgumentSchemas[operation].safeParse(args);
  return checked.success && isDeepStrictEqual(checked.data, args)
    && Buffer.byteLength(JSON.stringify(checked.data)) <= PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES
    && !("model" in checked.data && shownModel(checked.data) !== checked.data.model);
}

// ---- What each assembled server lends this layer: its own API routes, for running an act's call ----

export type PrimaryAgentLinkActCall = (
  actor: Express.Request["actor"],
  method: "GET" | "PATCH",
  path: string,
  body?: unknown,
) => Promise<{ status: number; json: unknown }>;

const SESSION_MODE: "reset" | "refuse" = "reset";
const dispatchers = new WeakMap<object, { call: PrimaryAgentLinkActCall; sessionMode: "reset" | "refuse" }>();

/** Registers how this server runs an act's call: through its own API routes, with the actor the act builds. */
export function configurePrimaryAgentLinkActDispatch(db: Db, call: PrimaryAgentLinkActCall, sessionMode: "reset" | "refuse" = SESSION_MODE) {
  dispatchers.set(db, { call, sessionMode });
}

/**
 * Runs one call through the API router in this process, as a request with the given actor: every route guard, every
 * permission decision and every activity row runs as it does for a run's call. No header, cookie or credential is
 * read, and the actor is set by the act, never by the other server.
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

// ---- The act list: one registry entry per operation ----

const asRecord = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const asString = (value: unknown) => typeof value === "string" ? value : null;
const asIso = (value: unknown) => {
  if (typeof value !== "string" && !(value instanceof Date)) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
};

/** Project again at both boundaries: a peer and a receipt from an older build can contain extra fields. */
function redactedProjection(operation: string, value: unknown): PrimaryAgentLinkActProjection | null {
  if (!value || !isListed(operation)) return null;
  const data = asRecord(value);
  const agentId = asString(data.agentId);
  const configurationRevision = asString(data.configurationRevision);
  if (!agentId || !configurationRevision) return null;
  const model = shownModel({ model: data.model });
  if (operation === "agent.model.read") {
    return { agentId, model, configurationRevision, status: asString(data.status), updatedAt: asIso(data.updatedAt) };
  }
  const flags = asRecord(data.unchanged);
  return {
    agentId, model, configurationRevision, previousModel: shownModel({ model: data.previousModel }),
    unchanged: { provider: flags.provider === true, harness: flags.harness === true, binding: flags.binding === true },
    revisionAt: asIso(data.revisionAt),
  };
}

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
const fromRoute = (answer: { status: number; json: unknown }): ActOutcome =>
  ({ status: answer.status, projection: null, refusal: refusalOf(answer.json) });
const ok = (status: number) => status >= 200 && status < 300;

type OperationInput = {
  db: Db; call: PrimaryAgentLinkActCall; actor: Express.Request["actor"]; companyId: string;
  args: Record<string, unknown>; target: string;
};

type OperationEntry = {
  /** The route the operation runs through: checked against the lists below when this module loads. */
  method: "GET" | "PATCH";
  route: string;
  /** Runs while the receiving primary agent is paused, and then only on that agent itself. */
  whilePausedOnSelf: boolean;
  run(input: OperationInput): Promise<ActOutcome>;
};

async function revisionTime(call: PrimaryAgentLinkActCall, actor: Express.Request["actor"], agentId: string, fallback: unknown) {
  const revisions = await call(actor, "GET", `/agents/${agentId}/config-revisions`);
  const newest = Array.isArray(revisions.json) ? asRecord(revisions.json[0]) : {};
  return asIso(newest.createdAt) ?? asIso(fallback);
}

/**
 * How each listed operation runs on the receiving server, and its projection (its arguments are in the shared
 * validators). A further operation is one more entry here and in the shared list. Every projection is ids, statuses,
 * model names, revision marks and times: none holds a company's content.
 */
const OPERATIONS: Record<PrimaryAgentLinkActOperation, OperationEntry> = {
  "agent.model.read": {
    method: "GET", route: "/agents/{id}/configuration", whilePausedOnSelf: false,
    async run({ db, call, actor, target, companyId }) {
      // The ordinary route loads by id before checking access. Never dispatch a target outside this half.
      const [found] = await db.select({ id: agents.id }).from(agents)
        .where(and(eq(agents.companyId, companyId), eq(agents.id, target)));
      if (!found) return refused(404, "not_found");
      const read = await call(actor, "GET", `/agents/${target}/configuration`);
      if (!ok(read.status)) return fromRoute(read);
      const agent = asRecord(read.json);
      return { status: read.status, refusal: null, projection: {
        agentId: asString(agent.id) ?? target,
        model: asString(asRecord(agent.adapterConfig).model),
        status: asString(agent.status),
        configurationRevision: asString(agent.configurationRevision) ?? "",
        updatedAt: asIso(agent.updatedAt),
      } };
    },
  },
  "agent.model.update": {
    method: "PATCH", route: "/agents/{id}", whilePausedOnSelf: true,
    async run({ db, call, actor, companyId, args, target }) {
      // The model only, on the same harness, provider and AI connection binding. The saved state the change applies
      // to is shown only after the route accepted the change with the caller's configuration revision, so it is the
      // state that revision names.
      const [before] = await db.select({ adapterConfig: agents.adapterConfig, adapterType: agents.adapterType,
        runtimeConfig: agents.runtimeConfig }).from(agents).where(and(eq(agents.id, target), eq(agents.companyId, companyId)));
      if (!before) return refused(404, "not_found");
      const priorConfig = asRecord(before.adapterConfig);
      const changed = await call(actor, "PATCH", `/agents/${target}`, {
        adapterConfig: { model: args.model },
        expectedConfigurationRevision: args.expectedConfigurationRevision,
      });
      if (!ok(changed.status)) return fromRoute(changed);
      const after = asRecord(changed.json);
      const nextConfig = asRecord(after.adapterConfig);
      return { status: changed.status, refusal: null, projection: {
        agentId: asString(after.id) ?? target,
        model: asString(nextConfig.model),
        // The value before the change, redacted as the agent routes redact it: the reply never carries it raw.
        previousModel: shownModel(priorConfig),
        unchanged: {
          provider: priorConfig.provider === nextConfig.provider,
          harness: before.adapterType === after.adapterType && priorConfig.acpxAgent === nextConfig.acpxAgent,
          binding: isDeepStrictEqual(asRecord(before.runtimeConfig).aiConnection ?? null,
            asRecord(after.runtimeConfig).aiConnection ?? null),
        },
        configurationRevision: asString(after.configurationRevision) ?? "",
        revisionAt: await revisionTime(call, actor, target, after.updatedAt),
      } };
    },
  },
};

/**
 * Not on the act list in this cut; later rows add them, each with its projection and settlement:
 * - a call that answers a card or gives an approval;
 * - a call that lists the person's pending cards and approvals;
 * - a lift of one of the four stops: Restart on his half, the company's cross-company setting, the kill switch, the
 *   guard.
 */
const NOT_IN_THIS_CUT: RegExp[] = [
  /approval/, /interaction/, /\/inbox(?:-lite\b|\/|es\/)/, /primary-agents-cross-company/,
  /primary-agent-links\/me\/[^/]+\/restart$/, /\/instance\//, /\/restart\b/,
];
/**
 * Never, whatever the list becomes:
 * - setting any stop, and the link's admin routes: make, list, audit, admin-stop, admin-restart, re-issue, and the
 *   managed mark;
 * - the direct making of a standing credential or the direct giving of consent: an agent key, a board key, an
 *   assistant connection, a sign-in flow;
 * - a call whose answer the runner's list marks sensitive;
 * - deleting a task, a project, a company or an agent (deleting an agent deletes its run records);
 * - a link route, an upload or a stream.
 */
const NEVER: RegExp[] = [
  /primary-agent-link(?!s\/me\/[^/]+\/restart$)/, /\/stop\b/, /key/, /token/, /secret/, /consent/,
  /assistant-connection/, /sign-?in/, /oauth/, /export/, /upload/, /stream/, /attachment/, /\/terminate\b/,
];
for (const [name, entry] of Object.entries(OPERATIONS)) {
  if ((entry.method as string) === "DELETE" || NEVER.some((pattern) => pattern.test(entry.route))) {
    throw new Error(`Primary agent link act "${name}" names a route an act may never run`);
  }
  if (NOT_IN_THIS_CUT.some((pattern) => pattern.test(entry.route))) {
    throw new Error(`Primary agent link act "${name}" names a route that is not on the act list in this cut`);
  }
}

// ---- Receipts and the audit ----

type ActRow = typeof primaryAgentLinkActs.$inferSelect;
type AuditRow = typeof primaryAgentLinkAuditEvents.$inferSelect;

/** One receipt by its company and link half as well as its id: a read or write never reaches another company's row. */
function receiptKey(row: Pick<ActRow, "id" | "companyId" | "linkId">) {
  return and(eq(primaryAgentLinkActs.companyId, row.companyId), eq(primaryAgentLinkActs.linkId, row.linkId),
    eq(primaryAgentLinkActs.id, row.id));
}

const omittedProjection = { result: null, projectionOmitted: true } as const;

function receiptOf(row: ActRow, replayed: boolean): PrimaryAgentLinkActReceipt {
  const projection = row.projection ?? null;
  const settled = row.state === "settled";
  return {
    linkId: row.linkId, actId: row.actId, operation: row.operation, state: row.state,
    status: settled ? row.httpStatus : null,
    result: settled && projection && "result" in projection ? redactedProjection(row.operation, projection.result) : null,
    refusal: settled && projection && "refusal" in projection ? refusalOf(projection.refusal) : null,
    projectionExpired: false,
    ...(settled && projection?.projectionOmitted === true ? omittedProjection : {}),
    replayed,
  };
}

// The sender adds its link, state and other receipt fields to the result. Measure what the agent route actually sends.
function exceedsReplyLimit(receipt: PrimaryAgentLinkActReceipt) {
  return receipt.result !== null && Buffer.byteLength(JSON.stringify(receipt), "utf8") > PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES;
}

async function agentReceipt(db: Db, row: ActRow, replayed: boolean) {
  const receipt = receiptOf(row, replayed);
  if (!exceedsReplyLimit(receipt)) return receipt;
  // An earlier sender could keep a result that fit only the exchange. Align just its projection on first access;
  // the settlement, audit, expiry and the receiving half's receipt all stand.
  await db.update(primaryAgentLinkActs).set({ projection: omittedProjection }).where(and(
    receiptKey(row), eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.state, "settled"),
  ));
  return { ...receipt, ...omittedProjection };
}

/** A receipt past its retention is expired, whether or not it was purged yet. */
function isExpired(row: ActRow, now: Date) {
  return row.expiresAt.getTime() <= now.getTime();
}

/** Where an act stands by its audit row, which outlives its receipt. */
function auditState(row: AuditRow): PrimaryAgentLinkActState {
  return row.result === "settled" || row.result === "refused" ? "settled"
    : row.result === "not_executed" ? "not_executed" : "outcome_unknown";
}

/**
 * The answer to a read or a repeat of an act whose receipt is past its retention (present or purged): refused
 * `410 act_receipt_expired`, with the act's state and status from its audit row and never its projection. It never
 * runs again.
 */
function receiptExpired(actId: string, audited: AuditRow | null, row: ActRow | null) {
  const state = audited ? auditState(audited) : row?.state ?? "outcome_unknown";
  const status = state === "settled" ? (audited ? audited.httpStatus : row?.httpStatus ?? null) : null;
  return new HttpError(410, "This act's receipt is past its retention: its projection is gone, and the act never runs again.",
    { code: ACT_CODES.receiptExpired, actId, state, status });
}

async function auditOf(tx: Db, link: Pick<PrimaryAgentLinkRow, "companyId" | "id">, actId: string, event: "act_sent" | "act_received") {
  const [row] = await tx.select().from(primaryAgentLinkAuditEvents).where(and(
    eq(primaryAgentLinkAuditEvents.companyId, link.companyId), eq(primaryAgentLinkAuditEvents.linkId, link.id),
    eq(primaryAgentLinkAuditEvents.actId, actId), eq(primaryAgentLinkAuditEvents.event, event),
  )).orderBy(desc(primaryAgentLinkAuditEvents.createdAt)).limit(1);
  return row ?? null;
}

/** Whether a call for this act would send it: it is new here, or it never ran there. Read before the half's lock. */
async function wouldSend(tx: Db, link: Pick<PrimaryAgentLinkRow, "companyId" | "id">, actId: string) {
  const [prior] = await tx.select({ state: primaryAgentLinkActs.state }).from(primaryAgentLinkActs).where(and(
    eq(primaryAgentLinkActs.companyId, link.companyId), eq(primaryAgentLinkActs.linkId, link.id),
    eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId)));
  return prior ? prior.state === "not_executed" : !await auditOf(tx, link, actId, "act_sent");
}

/**
 * Purges every receipt on this server past its retention, with its projection, at server start and every hour. The
 * act's identity and status stay in its audit row, which is never purged with it.
 */
export async function purgeExpiredPrimaryAgentLinkActReceipts(db: Db) {
  const now = new Date();
  let total = 0;
  for (const companyId of await linkCompanyIds(db)) {
    const purged = await db.delete(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, companyId), lt(primaryAgentLinkActs.expiresAt, now),
    )).returning({ id: primaryAgentLinkActs.id });
    total += purged.length;
  }
  return total;
}

/** Purges expired receipts every hour in this process, without holding it open; returns how to stop. */
export function schedulePrimaryAgentLinkActReceiptPurge(db: Db) {
  const timer = setInterval(() => {
    void purgeExpiredPrimaryAgentLinkActReceipts(db).catch((error) => {
      logger.warn({ err: error instanceof Error ? error.name : "Error" }, "primary agent link act receipt purge failed");
    });
  }, PRIMARY_AGENT_LINK_ACT_RECEIPT_PURGE_INTERVAL_MS);
  timer.unref?.();
  return () => clearInterval(timer);
}

/** Drops this half's receipts whose time is up, scoped by its company. Their audit rows stay. */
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

type Settlement = { state: "settled" | "outcome_unknown" | "not_executed"; status: number | null;
  projection: PrimaryAgentLinkActProjection | null; refusal: PrimaryAgentLinkActRefusal | null; answerBytes: number | null;
  /** A success the other server answered without its projection: the projection is too large to send. */
  projectionOmitted?: boolean };

/**
 * When the sender next asks what became of an act whose outcome is unknown here: its stored due time, or the first
 * step of the schedule from now. Written in the same statement that makes the receipt `outcome_unknown`, so a fresh
 * reader at server start finds it even when this process stopped before its own timer ran.
 */
function statusQueryDue(row: ActRow, now: Date) {
  if (row.direction !== "outbound") return null;
  const step = Math.min(row.statusQueries, PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS.length - 1);
  return row.nextStatusAt ?? new Date(now.getTime() + PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS[step]!);
}

/** Settles a receipt and its one audit row together. A settled outcome never changes again. */
async function settle(tx: Db, row: ActRow, outcome: Settlement) {
  const now = new Date();
  // No client body is kept beyond the projection, and the projection is redacted before it is written.
  let stored = outcome.state !== "settled" ? null : outcome.refusal ? { refusal: outcome.refusal }
    : outcome.projectionOmitted ? omittedProjection
    : { result: redactedProjection(row.operation, outcome.projection) };
  // Size the complete first reply (replayed: false is one byte longer) before writing the sender's result.
  if (row.direction === "outbound" && outcome.projection && exceedsReplyLimit(receiptOf({
    ...row, state: outcome.state, httpStatus: outcome.status, projection: stored,
  }, false))) stored = omittedProjection;
  const [updated] = await tx.update(primaryAgentLinkActs).set({
    state: outcome.state, httpStatus: outcome.status, projection: stored as Record<string, unknown> | null,
    answerBytes: outcome.answerBytes, settledAt: outcome.state === "settled" ? now : null, updatedAt: now,
    nextStatusAt: outcome.state === "outcome_unknown" ? statusQueryDue(row, now) : null,
  }).where(and(receiptKey(row), sql`${primaryAgentLinkActs.state} <> 'settled'`)).returning();
  if (!updated) return null;
  const result = outcome.state === "settled" ? (outcome.refusal ? "refused" : "settled") : outcome.state;
  await tx.update(primaryAgentLinkAuditEvents).set({
    result, reason: outcome.refusal?.code ?? null, httpStatus: outcome.status, sizeBytes: outcome.answerBytes,
    settledAt: outcome.state === "settled" ? now : null,
  }).where(and(eq(primaryAgentLinkAuditEvents.companyId, row.companyId), eq(primaryAgentLinkAuditEvents.linkId, row.linkId),
    eq(primaryAgentLinkAuditEvents.actId, row.actId),
    eq(primaryAgentLinkAuditEvents.event, row.direction === "outbound" ? "act_sent" : "act_received")));
  return updated;
}

const unknownSettlement: Settlement = { state: "outcome_unknown", status: null, projection: null, refusal: null, answerBytes: null };

function isStale(row: ActRow, now: Date) {
  const started = row.lastAttemptAt ?? row.createdAt;
  return now.getTime() - started.getTime() > PRIMARY_AGENT_LINK_ACT_IN_PROGRESS_BOUND_MS;
}

// ---- Send ----

function rolledBackContention(error: unknown) {
  const code = postgresErrorCode(error);
  return code === "40P01" || code === "40001";
}

/**
 * Exchange refusals: nothing ran on the other server, and the code says why. Anything else is no usable answer.
 * `statement_replayed` is not one: a copy of this attempt was accepted there, and may have run.
 */
const EXCHANGE_REFUSALS = new Set<string>([
  CODES.noLink, CODES.stopped, CODES.paused, CODES.staleGeneration, CODES.statementLimit,
  CODES.bodyTooLarge, CODES.assertionInvalid, ACT_CODES.idempotencyConflict, ACT_CODES.rateLimited, ACT_CODES.actsNeedReissue,
  ACT_CODES.unavailable, ACT_CODES.auditLimit, ACT_CODES.linkNotAdminMade,
]);

/** What one answer from the other server means for the sender's receipt. */
function readAnswer(answer: PrimaryAgentLinkExchangeAnswer, { actId, operation }: ActRow): Settlement | { state: "in_progress" } {
  const json = answer.json;
  const answerBytes = Buffer.byteLength(JSON.stringify(json), "utf8");
  if (answer.status === 200 && json.actId === actId) {
    if (json.result === "settled" && typeof json.status === "number" && json.projectionOmitted === true) {
      // A success answered without its projection. Anything else with this flag cannot be read as success or refusal.
      if (json.refusal || json.status < 200 || json.status >= 300) return { ...unknownSettlement, answerBytes };
      return { state: "settled", status: json.status, projection: null, refusal: null, answerBytes, projectionOmitted: true };
    }
    // A server error there is no proof that nothing changed. A success without its result, or a no without its refusal, is not understood.
    const success = typeof json.status === "number" && json.status >= 200 && json.status < 300;
    const readable = success ? !json.refusal && (json.projectionExpired === true || redactedProjection(operation, json.projection) !== null)
      : typeof json.status === "number" && json.status >= 400 && json.status < 500 && Boolean(json.refusal);
    if (json.result === "settled" && typeof json.status === "number" && readable) {
      const refusal = json.refusal ? refusalOf({ code: asRecord(json.refusal).code, reason: asRecord(json.refusal).reason }) : null;
      const projection = json.refusal || json.projectionExpired ? null : redactedProjection(operation, json.projection);
      return { state: "settled", status: json.status, projection, refusal, answerBytes };
    }
    if (json.result === "not_found") return { state: "not_executed", status: null, projection: null, refusal: null, answerBytes };
    if (json.result === "in_progress") return { state: "in_progress" };
  }
  const code = typeof json.code === "string" ? json.code : null;
  // An older build answers an unknown kind with envelope_invalid: it cannot act yet. Nothing more is claimed.
  if (answer.status === 422 && code === CODES.envelopeInvalid) {
    return { state: "settled", status: 422, projection: null, refusal: { code: ACT_CODES.notSupported, reason: null }, answerBytes };
  }
  if (answer.status >= 400 && answer.status < 500 && code && EXCHANGE_REFUSALS.has(code)) {
    return { state: "settled", status: answer.status, projection: null, refusal: { code, reason: null }, answerBytes };
  }
  // No answer, a server error, an answer too large or not understood, or one the other server could not settle.
  return { ...unknownSettlement, answerBytes: answer.status === 0 ? null : answerBytes };
}

async function exchange(db: Db, link: PrimaryAgentLinkRow, envelope: PrimaryAgentLinkExchangeEnvelope, signedAt: Date, signal?: AbortSignal): Promise<PrimaryAgentLinkExchangeAnswer> {
  try {
    return await sendPrimaryAgentLinkEnvelope(db, link, envelope, signedAt, signal);
  } catch (error) {
    const code = error instanceof PrimaryAgentLinkTrustError ? error.code : "server_error";
    if (!(error instanceof PrimaryAgentLinkTrustError)) {
      logger.warn({ linkId: link.id, err: error instanceof Error ? error.name : "Error" }, "primary agent link act attempt failed");
    }
    return { status: 0, json: { code } };
  }
}

/**
 * Applies one answer to the sender's receipt, under the half's lock then the receipt's, and returns the receipt. `row` is
 * the receipt as it was when the call was made, and `signedAt` the time that call was signed for.
 */
async function applyAnswer(db: Db, row: ActRow, answer: PrimaryAgentLinkExchangeAnswer, signedAt: Date) {
  let read = readAnswer(answer, row);
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks)
      .where(and(eq(primaryAgentLinks.companyId, row.companyId), eq(primaryAgentLinks.id, row.linkId))).for("update");
    const [current] = await tx.select().from(primaryAgentLinkActs).where(receiptKey(row)).for("update");
    if (!current || current.state === "settled") return current ?? row;
    // What the other server's receipt says holds for the act. A miss, a refusal or no answer is about the attempt it was
    // asked for, and says nothing about a later one.
    if (current.attempts !== row.attempts && (answer.status !== 200 || read.state === "not_executed")) return current;
    // Until that attempt can no longer be accepted there, it can still arrive and run: a miss leaves the outcome unknown.
    if (read.state === "not_executed" && current.state !== "not_executed"
      && signedAt.getTime() - (current.lastAttemptAt ?? current.createdAt).getTime() < ATTEMPT_ACCEPTED_FOR_MS) {
      read = unknownSettlement;
    }
    if (read.state === "in_progress") {
      const now = new Date();
      const [kept] = await tx.update(primaryAgentLinkActs).set({ state: "outcome_unknown", nextStatusAt: statusQueryDue(current, now), updatedAt: now })
        .where(receiptKey(current)).returning();
      return kept ?? current;
    }
    return (await settle(tx, current, read)) ?? current;
  });
}

/** The envelope of a status query: what became of this act there? It runs nothing. */
function statusEnvelope(link: PrimaryAgentLinkRow, row: ActRow): PrimaryAgentLinkExchangeEnvelope {
  return { kind: "act", attempt: "status", generation: link.stopGeneration, peerGeneration: link.peerGeneration ?? undefined,
    actId: row.actId, requestSha256: row.requestSha256 };
}

/** Null means deferred, not an unanswered status query. A manual repeat already tried its own hello. */
async function queryStatus(db: Db, row: ActRow, deadline?: number, signal?: AbortSignal): Promise<ActRow | null> {
  const evaluate = () => db.transaction((tx) => evaluatePrimaryAgentLink(tx as unknown as Db, row.companyId, row.linkId, { record: false }));
  let evaluation = await evaluate();
  // The person made this half again since the act was sent: it carries no act statement, a status query included.
  if (evaluation && evaluation.link.madeByKind !== "admin") return null;
  if (deadline !== undefined && evaluation?.usable && !evaluation.pairConfirmed && Date.now() < deadline) {
    // The switch's announcement can still be queued, or its answer may have been lost.
    await announcePrimaryAgentLinkState(db, row.companyId, row.linkId, signal);
    if (signal?.aborted) return null;
    evaluation = await evaluate();
  }
  if (!evaluation?.usable || !evaluation.pairConfirmed) return null;
  const askedAt = new Date();
  if (deadline !== undefined && askedAt.getTime() >= deadline) return null;
  if (signal?.aborted) return null;
  const answer = await exchange(db, evaluation.link, statusEnvelope(evaluation.link, row), askedAt, signal);
  if (signal?.aborted) return null;
  // A remote pause need not have reached us before the question left.
  if (answer.status === 409 && (answer.json.code === CODES.stopped || answer.json.code === CODES.paused
    || answer.json.code === CODES.staleGeneration)) {
    await recordPrimaryAgentLinkPeerAnswer(db, evaluation.link, evaluation.link.stopGeneration, answer);
    return null;
  }
  const read = readAnswer(answer, row);
  // An exchange refusal of a status query says nothing about the act itself: the outcome stays unknown.
  if (read.state === "settled" && answer.status !== 200) return row;
  const updated = await applyAnswer(db, row, answer, askedAt);
  if (answer.status !== 0 && answer.status !== 200) await recordPrimaryAgentLinkPeerAnswer(db, evaluation.link, evaluation.link.stopGeneration, answer);
  return updated;
}

// Retry only a pending, blocked question. No idle scan, and at most one hello per due slot.
const DEFERRED_STATUS_MS = 15_000;
// Allow one hello and one status exchange, plus time to commit the answer.
// A competing process must not reclaim a slow question before it can be counted.
const STATUS_CLAIM_MS = 2 * PRIMARY_AGENT_LINK_EXCHANGE_TIMEOUT_MS + 5_000;
type StatusWork = { shutdown: AbortController; timers: Map<string, ReturnType<typeof setTimeout>>; active: Set<Promise<void>> };
const statusWork = new WeakMap<Db, StatusWork>();

function cancelStatusTimers(work: StatusWork) {
  for (const timer of work.timers.values()) clearTimeout(timer);
  // Also invalidate a pending callback's permission to retry from memory.
  work.timers = new Map();
}

async function trackStatusWork(db: Db, run: () => Promise<void>) {
  const work = statusWork.get(db);
  if (!work) return;
  const pending = run();
  work.active.add(pending);
  try {
    await pending;
  } finally {
    work.active.delete(pending);
  }
}

/** Timers belong to this app lifetime, not the guard. Drain started work before closing its database. */
export function startPrimaryAgentLinkActRecovery(db: Db) {
  const work: StatusWork = { shutdown: new AbortController(), timers: new Map(), active: new Set() };
  statusWork.set(db, work);
  void recoverPrimaryAgentLinkActs(db).catch((error) => {
    logger.warn({ err: error instanceof Error ? error.name : "Error" }, "primary agent link act recovery failed");
  });
  return async () => {
    if (statusWork.get(db) === work) statusWork.delete(db);
    cancelStatusTimers(work);
    work.shutdown.abort();
    await Promise.allSettled(work.active);
  };
}

// A different server process can change the guard. Never remember "off" here, or
// use a cached setting to decide whether a newly committed receipt needs a timer.
function liveGuard(db: Db) {
  return db.transaction((tx) => primaryAgentLinksEnabled(tx as unknown as Db));
}

/**
 * After an unanswered attempt the sending server asks by itself, with backoff, for up to 10 minutes (kept in process
 * memory: one timer per act, keyed by company and receipt id; the due time is also on the receipt, so a restart resumes).
 */
function scheduleStatusQueries(db: Db, row: ActRow) {
  armStatusTimer(db, row);
}

// Another process can win this slot and shut down a moment later. Keep watching
// the durable deadline, not the one this process last saw.
async function resumeStatusTimer(db: Db, row: ActRow) {
  if (!statusWork.has(db)) return;
  const [current] = await db.select().from(primaryAgentLinkActs).where(receiptKey(row));
  if (!current || !(current.state === "in_progress" || (current.state === "outcome_unknown" && current.nextStatusAt))) return;
  scheduleStatusQueries(db, current);
}

function armStatusTimer(db: Db, row: ActRow, notBefore = 0) {
  const work = statusWork.get(db);
  if (!work) return;
  const { timers, shutdown } = work;
  const key = `${row.companyId}:${row.id}`;
  if (timers.has(key)) return;
  const step = Math.min(row.statusQueries, PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS.length - 1);
  // On a quick restart another process might still be saving the answer. Wait until strictly past the
  // bound, then recheck the attempt under lock. Never issue another run from recovery.
  const due = row.state === "in_progress"
    ? (row.lastAttemptAt ?? row.createdAt).getTime() + PRIMARY_AGENT_LINK_ACT_IN_PROGRESS_BOUND_MS + 1
    : row.nextStatusAt?.getTime() ?? Date.now() + PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS[step]!;
  const timer = setTimeout(() => {
    timers.delete(key);
    void trackStatusWork(db, async () => {
      if (!await liveGuard(db)) {
        // Links are off: ask nothing, count nothing, and look again until the act's ten minutes are over. Every process does so for
        // itself, because the one that turns links on again may stop right after it.
        const end = (row.lastAttemptAt ?? row.createdAt).getTime() + PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_WINDOW_MS;
        if (Date.now() < end && statusWork.get(db)?.timers === timers) armStatusTimer(db, row, Math.min(Date.now() + DEFERRED_STATUS_MS, end));
        return;
      }
      if (row.state === "in_progress") {
        const checked = await recheckInProgress(db, row);
        if (checked?.state === "in_progress" || (checked?.state === "outcome_unknown" && checked.nextStatusAt)) {
          scheduleStatusQueries(db, checked);
        }
        return;
      }
      const [current] = await db.select().from(primaryAgentLinkActs).where(receiptKey(row));
      if (!current || current.state !== "outcome_unknown" || !current.nextStatusAt) return;
      const now = Date.now();
      if (current.nextStatusAt.getTime() > now) return scheduleStatusQueries(db, current);
      const deadline = (current.lastAttemptAt ?? current.createdAt).getTime() + PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_WINDOW_MS;
      // Claim this due time before any network I/O. A restart or another process can
      // find the same receipt. Leave a durable retry, without spending a question.
      const [claim] = await db.update(primaryAgentLinkActs).set({
        nextStatusAt: now < deadline ? new Date(Math.min(now + STATUS_CLAIM_MS, deadline)) : null,
        updatedAt: new Date(now),
      }).where(and(receiptKey(current), eq(primaryAgentLinkActs.state, "outcome_unknown"),
        eq(primaryAgentLinkActs.attempts, current.attempts),
        // Compare at the precision of the Date that armed this timer, not PostgreSQL microseconds.
        sql`date_trunc('milliseconds', ${primaryAgentLinkActs.nextStatusAt}) = ${current.nextStatusAt.toISOString()}::timestamptz`)).returning();
      if (!claim) return resumeStatusTimer(db, current);
      if (!claim.nextStatusAt) return;
      const after = await queryStatus(db, claim, deadline, shutdown.signal);
      if (shutdown.signal.aborted) return;
      if (after && after.attempts !== claim.attempts) return resumeStatusTimer(db, current);
      if (after && after.state !== "outcome_unknown") return;
      const statusQueries = claim.statusQueries + (after ? 1 : 0);
      const next = Math.min(statusQueries, PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS.length - 1);
      const delay = after ? PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS[next]! : DEFERRED_STATUS_MS;
      const [waiting] = await db.update(primaryAgentLinkActs).set({
        statusQueries, nextStatusAt: new Date(Math.min(Date.now() + delay, deadline)), updatedAt: new Date(),
      }).where(and(receiptKey(claim), eq(primaryAgentLinkActs.state, "outcome_unknown"),
        eq(primaryAgentLinkActs.attempts, claim.attempts), eq(primaryAgentLinkActs.nextStatusAt, claim.nextStatusAt))).returning();
      if (waiting) scheduleStatusQueries(db, waiting);
      else await resumeStatusTimer(db, current);
    }).catch((error) => {
      logger.warn({ actId: row.actId, err: error instanceof Error ? error.name : "Error" }, "primary agent link act status query failed");
      // The database may still be down. Keep only a bounded wake-up from
      // memory: the callback checks the live guard and receipt before any I/O
      // with the other server. Never revive a cancelled timer set.
      const deadline = (row.lastAttemptAt ?? row.createdAt).getTime() + PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_WINDOW_MS;
      const now = Date.now();
      if (now < deadline && statusWork.get(db)?.timers === timers) {
        armStatusTimer(db, row, Math.min(now + DEFERRED_STATUS_MS, deadline));
      }
    });
  }, Math.max(0, Math.max(due, notBefore) - Date.now()));
  timer.unref?.();
  timers.set(key, timer);
}

/** A competing settlement wins. A newer, still-live attempt keeps its own bound. */
async function recheckInProgress(db: Db, row: ActRow) {
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const [current] = await tx.select().from(primaryAgentLinkActs).where(receiptKey(row)).for("update");
    if (current?.state === "in_progress" && isStale(current, new Date())) {
      return settle(tx, current, unknownSettlement);
    }
    return current;
  });
}

function recoverPrimaryAgentLinkActs(db: Db) {
  return trackStatusWork(db, async () => {
    // Purges run independently. While links are off, the timers wait (armStatusTimer) and the durable deadlines stay untouched.
    for (const companyId of await linkCompanyIds(db)) {
      if (!statusWork.has(db)) return;
      await recoverCompanyActs(db, companyId);
    }
  });
}

setPrimaryAgentLinkActGuardHook(recoverPrimaryAgentLinkActs);

/** Page by immutable receipt id: timers can settle earlier rows while the next page is being read. */
async function recoverCompanyActs(db: Db, companyId: string) {
  const acts = primaryAgentLinkActs;
  const batch = 500;
  let cursor: string | undefined;
  for (;;) {
    const rows: ActRow[] = await db.select().from(acts).where(and(
      eq(acts.companyId, companyId), cursor ? gt(acts.id, cursor) : undefined,
      gt(acts.expiresAt, new Date()),
      or(eq(acts.state, "in_progress"),
        and(eq(acts.direction, "outbound"), eq(acts.state, "outcome_unknown"), isNotNull(acts.nextStatusAt))),
    )).orderBy(acts.id).limit(batch);
    // Check once per page, not once per receipt. An act that arrived here is settled as unknown only while links are on.
    const on = rows.length > 0 && await liveGuard(db);
    for (const row of rows) {
      if (row.direction === "outbound") armStatusTimer(db, row);
      else if (on && isStale(row, new Date())) await recheckInProgress(db, row);
    }
    if (rows.length < batch) return;
    cursor = rows[rows.length - 1]!.id;
  }
}

/**
 * Sends one act from the calling primary agent over its person's link. The receipt and the act's audit row commit
 * first; then one attempt is made and its outcome returned. The same idempotencyKey from the same task names the same
 * act: settled, it answers from the receipt (past its retention, `410 act_receipt_expired`); unknown, it asks the other
 * server what became of it; not executed there, it is sent again with the same identity (only within the repeat
 * window). Another request under the same key is refused `idempotency_conflict`.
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
  const scope = standardScope(actor);
  // Whose message started the calling run decides. Its own token proves which run calls; a stored key only names one.
  if (actor.source !== "agent_jwt") {
    throw refuse(403, CODES.runNotTaskBound, "An act must come from the run itself: call with the run's own token, not with an API key.");
  }
  if (!isUuidLike(linkId)) throw refuse(404, "not_found", "Link not found.");
  // Refused before anything is read, written or sent: an operation that is not listed, or arguments that do not fit it.
  if (!isListed(input.operation)) {
    throw refuse(422, ACT_CODES.operationNotAllowed, `An act runs only ${PRIMARY_AGENT_LINK_ACT_OPERATIONS.join(" or ")}.`);
  }
  const operation = input.operation;
  // The exact bytes we will hash and send.
  if (!argumentsFit(operation, input.arguments)) {
    throw refuse(422, ACT_CODES.argumentsInvalid, operation === "agent.model.update"
      ? "A model change takes model and expectedConfigurationRevision (and optionally agentId) only."
      : "This operation takes agentId only.");
  }
  const args = input.arguments as { agentId?: string; model?: string; expectedConfigurationRevision?: string };
  const requestSha256 = primaryAgentLinkActRequestSha256(operation, args);

  type Accepted = { row: ActRow; link: PrimaryAgentLinkRow; action: "answer" | "run" | "status"; created: boolean }
    | { needsHello: true };
  const acceptOnce = () => db.transaction(async (rawTx): Promise<Accepted> => {
    const tx = rawTx as unknown as Db;
    type Turn = Awaited<ReturnType<typeof primaryAgentLinkActOrigin>>;
    type Context = Parameters<typeof primaryAgentLinkActOrigin>[1]["context"];
    let turn = null as Turn | null;
    const origin = async (context: Context, person: string) => {
      turn = await primaryAgentLinkActOrigin(tx, { context, agentId: actor.agentId, person });
    };
    const newestWord = async (context: Context, person: string) => {
      await assertPersonHasNotWrittenSince(tx, context.source, person, turn!);
      await assertPersonHasNotDeclined(tx, context, person, turn!);
    };
    // The origin is checked before the half's lock and again after it, with the other sending checks. So are the person's
    // newest word and their No on a card of the turn, but only for an act that would leave now: a repeat may just ask what became of an earlier one.
    const { context, person, evaluation } = await checkPrimaryAgentLinkSender(tx, actor, linkId, scope, {
      beforeLock: async (initial, initialPerson) => {
        await origin(initial, initialPerson);
        if (await wouldSend(tx, { companyId: actor.companyId, id: linkId }, primaryAgentLinkActId(linkId, initial.source.id, input.idempotencyKey))) {
          await newestWord(initial, initialPerson);
        }
      },
      afterLock: origin,
    });
    const { originCommentId } = turn!;
    const link = evaluation.link;
    if (link.madeByKind !== "admin") {
      throw refuse(403, ACT_CODES.linkNotAdminMade, "The person made this link themselves: it carries messages, not acts. Acts need a link that an instance admin made.");
    }
    const actId = primaryAgentLinkActId(link.id, context.source.id, input.idempotencyKey);
    const [prior] = await tx.select().from(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, link.companyId), eq(primaryAgentLinkActs.linkId, link.id),
      eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId),
    )).for("update");
    const now = new Date();
    if (!prior) {
      // A receipt that was purged: the audit row keeps the act's identity and status, and it never runs again.
      const audited = await auditOf(tx, link, actId, "act_sent");
      if (audited) {
        if (audited.requestSha256 !== requestSha256) throw refuse(409, ACT_CODES.idempotencyConflict, "This idempotencyKey was already used for another act.");
        throw receiptExpired(actId, audited, null);
      }
    }
    if (prior) {
      if (prior.requestSha256 !== requestSha256) {
        throw refuse(409, ACT_CODES.idempotencyConflict, "This idempotencyKey was already used for another act.");
      }
      // A receipt past its retention that is not purged yet: expired all the same, and it never runs again.
      if (isExpired(prior, now)) throw receiptExpired(actId, await auditOf(tx, link, actId, "act_sent"), prior);
      if (prior.state === "settled") return { row: prior, link, action: "answer", created: false };
      if (now.getTime() - prior.createdAt.getTime() > PRIMARY_AGENT_LINK_ACT_REPEAT_WINDOW_MS) {
        throw refuse(409, ACT_CODES.repeatExpired, "This act's outcome is not settled and it is too old to send again; read the agent to learn its state.");
      }
      // Another attempt holds it now: its answer settles it.
      if (prior.state === "in_progress" && prior.lastAttemptAt && now.getTime() - prior.lastAttemptAt.getTime() < IN_FLIGHT_STALE_MS) {
        return { row: prior, link, action: "answer", created: false };
      }
      if (prior.state !== "not_executed") {
        if (!evaluation.usable) throw blockedRefusal(evaluation);
        if (!evaluation.pairConfirmed) return { needsHello: true };
        return { row: prior, link, action: "status", created: false };
      }
    }
    if (!evaluation.usable) throw blockedRefusal(evaluation);
    // Taken off the list since the link was made, that server is not called: refused before anything is written.
    if (!primaryAgentLinkServerApproved(db, link.peerServer)) {
      throw refuse(409, CODES.peerServerNotApproved, "This server does not link with the other one any more. Whoever runs it names the servers it may link with.");
    }
    // From here on the act leaves, now or after a hello.
    await newestWord(context, person);
    // Only a new act needs room: one sent again updates the row it has.
    if (!prior && !await hasActAuditRoom(tx, link)) {
      throw refuse(429, ACT_CODES.auditLimit, "The lifetime act audit limit was reached.");
    }
    if (!evaluation.pairConfirmed || !(link.peerKinds ?? []).includes("act")) return { needsHello: true };
    if (prior) {
      // Never ran there: sent again with the same identity, on the generations confirmed now.
      const [again] = await tx.update(primaryAgentLinkActs).set({
        sourceRunId: actor.runId, sourceTaskId: context.source.id,
        state: "in_progress", attempts: prior.attempts + 1, lastAttemptAt: now, localGeneration: link.stopGeneration,
        peerGeneration: link.peerGeneration, statusQueries: 0, nextStatusAt: null, updatedAt: now,
      }).where(receiptKey(prior)).returning();
      await tx.update(primaryAgentLinkAuditEvents).set({
        result: "in_progress", attempt: "run", runId: actor.runId, taskId: context.source.id, originCommentId,
        localGeneration: link.stopGeneration, peerGeneration: link.peerGeneration,
        reason: null, httpStatus: null, sizeBytes: null, settledAt: null,
      }).where(and(
        eq(primaryAgentLinkAuditEvents.companyId, link.companyId), eq(primaryAgentLinkAuditEvents.linkId, link.id),
        eq(primaryAgentLinkAuditEvents.actId, actId), eq(primaryAgentLinkAuditEvents.event, "act_sent")));
      return { row: again!, link, action: "run", created: false };
    }
    if (await actsInLastHour(tx, link, "outbound") >= PRIMARY_AGENT_LINK_ACTS_PER_HOUR) {
      throw refuse(429, ACT_CODES.rateLimited, "Too many acts on this link in the last hour.");
    }
    await pruneReceipts(tx, link);
    const targetAgentId = args.agentId ?? null;
    const [row] = await tx.insert(primaryAgentLinkActs).values({
      companyId: link.companyId, linkId: link.id, direction: "outbound", actId, requestSha256, operation, state: "in_progress",
      targetAgentId, agentId: actor.agentId, sourceRunId: actor.runId, sourceTaskId: context.source.id,
      localGeneration: link.stopGeneration, peerGeneration: link.peerGeneration, attempts: 1, lastAttemptAt: now,
      expiresAt: new Date(now.getTime() + PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS),
    }).returning();
    // The act's one row on this server, written before it is sent and completed when it settles.
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: link.companyId, linkId: link.id, event: "act_sent", direction: "outbound", userId: link.userId,
      primaryAgentId: actor.agentId, actId, operation, requestSha256, attempt: "run", result: "in_progress",
      runId: actor.runId, taskId: context.source.id, originCommentId,
      localGeneration: link.stopGeneration, peerGeneration: link.peerGeneration, actorType: "agent", actorId: actor.agentId,
    });
    return { row: row!, link, action: "run", created: true };
  });

  const accept = () => retryTransientLockContention(acceptOnce, SEND_ATTEMPTS, { shouldRetry: rolledBackContention })
    .catch((error: unknown) => {
      if (!rolledBackContention(error)) throw error;
      throw refuse(503, "act_unconfirmed", "The act could not be saved: other writes kept conflicting. Send it again with the same idempotencyKey.");
    });

  let accepted = await accept();
  if ("needsHello" in accepted) {
    // Not confirmed, or the other server has not said it takes acts: say hello once, then accept or refuse.
    await announcePrimaryAgentLinkState(db, actor.companyId, linkId);
    accepted = await accept();
    if ("needsHello" in accepted) {
      const [half] = await db.select().from(primaryAgentLinks).where(and(
        eq(primaryAgentLinks.companyId, actor.companyId), eq(primaryAgentLinks.id, linkId),
      ));
      if (half && half.peerGeneration !== null && half.confirmedGeneration === half.stopGeneration) {
        throw refuse(409, ACT_CODES.peerCannotAct, "The other company's server did not say it takes acts.");
      }
      // The other half told this one it stopped or paused: refused here, and nothing is sent.
      if (half?.peerRefusal === "stopped") throw refuse(409, CODES.linkStopped, "The other company's half of this link is stopped.");
      throw refuse(409, CODES.linkPaused, "The other company's server has not confirmed this link yet.");
    }
  }
  const { row, link, action, created } = accepted;
  if (action === "answer") return { receipt: await agentReceipt(db, row, true), created: false };
  if (action === "status") {
    const settled = await queryStatus(db, row) ?? row;
    if (settled.state === "outcome_unknown") scheduleStatusQueries(db, settled);
    return { receipt: await agentReceipt(db, settled, true), created: false };
  }

  // Signed for the attempt's stored time, so the attempt ends when the receipt says it does.
  const attemptAt = row.lastAttemptAt ?? new Date();
  const answer = await exchange(db, link, {
    kind: "act", attempt: "run", generation: row.localGeneration, peerGeneration: row.peerGeneration ?? undefined,
    actId: row.actId, requestSha256: row.requestSha256, operation: row.operation, arguments: args,
  }, attemptAt);
  let settled: ActRow;
  try {
    settled = await applyAnswer(db, row, answer, attemptAt);
    if (answer.status !== 0 && answer.status !== 200) await recordPrimaryAgentLinkPeerAnswer(db, link, row.localGeneration, answer);
    if (settled.state === "outcome_unknown") scheduleStatusQueries(db, settled);
  } catch (error) {
    // The answer came and could not be saved. The receipt still says that the act is running, and only this process
    // knows better: ask what became of it past the attempt's bound. The timer reads the guard and the receipt first.
    armStatusTimer(db, row);
    throw error;
  }
  return { receipt: await agentReceipt(db, settled, !created), created };
}

/** The calling primary agent reads its own receipt of one act, with the same run, person and credential checks as the send. */
export async function readPrimaryAgentLinkAct(db: Db, actor: PrimaryAgentLinkSenderActor, linkId: string, actId: string) {
  const scope = standardScope(actor);
  if (!isUuidLike(linkId) || !isUuidLike(actId)) throw refuse(404, "not_found", "Act not found.");
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const { evaluation } = await checkPrimaryAgentLinkSender(tx, actor, linkId, scope);
    const link = evaluation.link;
    const [row] = await tx.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.companyId, link.companyId),
      eq(primaryAgentLinkActs.linkId, link.id), eq(primaryAgentLinkActs.direction, "outbound"), eq(primaryAgentLinkActs.actId, actId)));
    if (row && !isExpired(row, new Date())) return agentReceipt(tx, row, true);
    // Past its retention (purged or not), the projection is never answered again: the status stands in the audit row.
    const audited = await auditOf(tx, link, actId, "act_sent");
    if (row || audited) throw receiptExpired(actId, audited, row ?? null);
    throw refuse(404, "not_found", "Act not found.");
  });
}

// ---- Receive ----

/**
 * Who an act came from, as this server names it: only from its own half (the person here, the label the instance
 * admin gave the other company and the other server's host), in the word the product uses for a person's primary
 * agent. Written into the rows when they are written.
 */
async function originLabel(tx: Db, link: PrimaryAgentLinkRow) {
  const [person] = await tx.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, link.userId));
  const name = (person?.name?.trim() || "This person").slice(0, 80);
  let host = "another server";
  try { host = new URL(link.peerServer).host; } catch { host = "another server"; }
  const label = link.peerCompanyLabel?.trim().slice(0, 120);
  return label
    ? `${name}'s Smarty on ${label}, over the link (${host})`
    : `${name}'s Smarty on ${host} (company ${link.peerCompanyId}), over the link`;
}

function exchangeRefusal(status: number, code: string, message: string, extra: Record<string, unknown> = {}): PrimaryAgentLinkExchangeAnswer {
  return { status, json: { error: message, code, ...extra } };
}

function settledAnswer(row: ActRow, replayed: boolean): PrimaryAgentLinkExchangeAnswer {
  const { refusal, result } = receiptOf(row, replayed);
  // A receipt written before the bound may hold a result too large for the answer. The act ran: answer its own
  // status with no projection, never a refusal.
  if (result && !projectionFits(row.actId, row.operation, row.httpStatus, result)) {
    return { status: 200, json: { result: "settled", actId: row.actId, operation: row.operation, status: row.httpStatus,
      projectionOmitted: true, replayed } };
  }
  return { status: 200, json: {
    result: "settled", actId: row.actId, operation: row.operation, status: row.httpStatus,
    ...(refusal ? { refusal } : { projection: result }), replayed,
  } };
}

function stateAnswer(actId: string, result: "outcome_unknown" | "in_progress" | "not_found"): PrimaryAgentLinkExchangeAnswer {
  return { status: 200, json: { result, actId } };
}

/** An act whose receipt expired, answered from the audit row: its settled status, with no projection; it never runs again. */
function auditAnswer(row: AuditRow): PrimaryAgentLinkExchangeAnswer {
  if (row.result === "settled" || row.result === "refused") {
    return { status: 200, json: { result: "settled", actId: row.actId, operation: row.operation, status: row.httpStatus,
      projectionExpired: true, ...(row.result === "refused" ? { refusal: { code: row.reason, reason: null } } : {}), replayed: true } };
  }
  return expiredUnknown(row.actId!);
}

function expiredUnknown(actId: string): PrimaryAgentLinkExchangeAnswer {
  return { status: 200, json: { result: "outcome_unknown", actId, projectionExpired: true } };
}

registerPrimaryAgentLinkExchangeKind("act", async ({ db, link: verified, envelope, admitAct }) => {
  const actId = envelope.actId;
  const attempt = envelope.attempt ?? "run";
  const operation = envelope.operation;
  const args = envelope.arguments ?? {};
  if (!admitAct) return exchangeRefusal(503, ACT_CODES.unavailable, "Act admission is unavailable.");
  const accepted = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const rejected = await admitAct(tx);
    if (rejected) return { answer: rejected };
    const requestSha256 = envelope.requestSha256;
    if (!actId || !requestSha256 || typeof envelope.peerGeneration !== "number" || (attempt === "run" && !operation)) {
      return { answer: exchangeRefusal(422, CODES.envelopeInvalid, "An act needs an id, its request's hash, the generations it was sent on and, to run, its operation.") };
    }
    // The identity binds the request the envelope carries: a run whose hash does not match it is refused as malformed.
    if (attempt === "run" && primaryAgentLinkActRequestSha256(operation!, args) !== requestSha256) {
      return { answer: exchangeRefusal(422, CODES.envelopeInvalid, "The act's request does not match its hash.") };
    }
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
    // The receipt: new, a repeat (answered from the receipt, or from the audit row once it expired) or a conflict.
    const [prior] = await tx.select().from(primaryAgentLinkActs).where(and(
      eq(primaryAgentLinkActs.companyId, link.companyId), eq(primaryAgentLinkActs.linkId, link.id),
      eq(primaryAgentLinkActs.direction, "inbound"), eq(primaryAgentLinkActs.actId, actId),
    )).for("update");
    if (prior) {
      if (prior.requestSha256 !== requestSha256) {
        return { answer: exchangeRefusal(409, ACT_CODES.idempotencyConflict, "This act id was already used for another request.") };
      }
      // Past its retention (purged or not), a receipt answers only the status its audit row keeps, never the projection.
      if (isExpired(prior, new Date())) {
        const kept = await auditOf(tx, link, actId, "act_received");
        return { answer: kept ? auditAnswer(kept) : expiredUnknown(actId) };
      }
      if (prior.state === "settled") return { answer: settledAnswer(prior, true) };
      // Past its bound an act still in progress was left by a stopped process: its outcome is unknown, and it never runs again.
      if (prior.state === "in_progress" && isStale(prior, new Date())) {
        await settle(tx, prior, unknownSettlement);
        return { answer: stateAnswer(actId, "outcome_unknown") };
      }
      if (prior.state === "outcome_unknown") return { answer: stateAnswer(actId, "outcome_unknown") };
      return { answer: attempt === "status" ? stateAnswer(actId, "in_progress")
        : exchangeRefusal(409, ACT_CODES.inProgress, "This act is still running here; ask again later with the same id.") };
    }
    const audited = await auditOf(tx, link, actId, "act_received");
    if (audited) {
      if (audited.requestSha256 !== requestSha256) {
        return { answer: exchangeRefusal(409, ACT_CODES.idempotencyConflict, "This act id was already used for another request.") };
      }
      return { answer: auditAnswer(audited) };
    }
    // A status query stops here: it runs nothing and writes nothing.
    if (attempt === "status") return { answer: stateAnswer(actId, "not_found") };
    if (await actsInLastHour(tx, link, "inbound") >= PRIMARY_AGENT_LINK_ACTS_PER_HOUR) {
      return { answer: exchangeRefusal(429, ACT_CODES.rateLimited, "Too many acts on this link in the last hour.") };
    }
    await pruneReceipts(tx, link);
    const actingAgentId = evaluation.primaryAgentId;
    const label = await originLabel(tx, link);
    const listed = isListed(operation!) ? operation as PrimaryAgentLinkActOperation : null;
    // Only a listed name is kept; anything else the sender wrote is stored nowhere.
    const storedOperation = listed ?? UNLISTED_OPERATION;
    // Only a missing id defaults to self. Never turn an explicit UUID (including
    // one from a newer UUID version) into an operation on a different agent.
    const validArguments = listed && argumentsFit(listed, args);
    const targetAgentId = validArguments ? (args.agentId as string | undefined) ?? actingAgentId : null;
    const now = new Date();
    const [row] = await tx.insert(primaryAgentLinkActs).values({
      companyId: link.companyId, linkId: link.id, direction: "inbound", actId, requestSha256, operation: storedOperation,
      state: "in_progress", targetAgentId, agentId: actingAgentId, localGeneration: link.stopGeneration,
      peerGeneration: envelope.generation, attempts: 1, lastAttemptAt: now,
      expiresAt: new Date(now.getTime() + PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS),
    }).returning();
    // Every access is recorded here, reads included, before it runs, with the name of where it came from.
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: link.companyId, linkId: link.id, event: "act_received", direction: "inbound", userId: link.userId,
      primaryAgentId: actingAgentId, actId, operation: storedOperation, requestSha256, attempt: "run", result: "in_progress",
      originLabel: label,
      localGeneration: link.stopGeneration, peerGeneration: envelope.generation, actorType: "agent", actorId: actingAgentId,
    });
    // The act's own rules, before anything runs: the list, the request's form, and the receiving primary agent's state.
    const [agent] = await tx.select({ status: agents.status, lifecycleHolds: agents.lifecycleHolds }).from(agents)
      .where(and(eq(agents.id, actingAgentId), eq(agents.companyId, link.companyId)));
    let early: ActOutcome | null = null;
    if (!listed) early = refused(422, ACT_CODES.operationNotAllowed);
    else if (!validArguments) early = refused(422, ACT_CODES.argumentsInvalid);
    else if (targetAgentId !== actingAgentId) early = refused(403, ACT_CODES.targetNotMapped);
    else if (!agent || ["terminated", "pending_approval"].includes(agent.status) || agent.lifecycleHolds?.includes("setup")) {
      early = refused(409, ACT_CODES.receiverAgentUnavailable);
    } else if (["paused", "error"].includes(agent.status) && !(OPERATIONS[listed].whilePausedOnSelf && targetAgentId === actingAgentId)) {
      // Paused (or in error), the receiving primary agent takes only a model change of itself.
      early = refused(409, ACT_CODES.receiverAgentPaused);
    }
    if (early) {
      const settledRow = await settle(tx, row!, { state: "settled", ...early, answerBytes: null });
      return { answer: settledAnswer(settledRow ?? row!, false) };
    }
    return { run: { row: row!, link, operation: listed!, actingAgentId, label, targetAgentId: targetAgentId! } };
  });
  if (!accepted.run) return accepted.answer!;

  const { row, link, operation: listed, actingAgentId, label, targetAgentId } = accepted.run;
  const dispatcher = dispatchers.get(db);
  let outcome: ActOutcome;
  // The route commits the change before it writes its activity row, so a fault after that is no proof that nothing changed.
  const changes = OPERATIONS[listed].method !== "GET";
  if (!dispatcher) {
    outcome = refused(503, ACT_CODES.unavailable);
  } else {
    const { call, sessionMode } = dispatcher;
    // As the half's current primary agent, in the half's company, for the half's person, over the link, with no run.
    const actor: Express.Request["actor"] = {
      type: "agent", agentId: actingAgentId, companyId: link.companyId, keyScope: { kind: "standard" },
      onBehalfOfUserId: link.userId,
      onBehalfOfMemberships: await loadResponsibleUserMemberships(db, { companyId: link.companyId, userId: link.userId }),
      source: "primary_agent_link",
    };
    try {
      outcome = await runWithPrimaryAgentLinkActOrigin({ linkId: link.id, actId: row.actId, agentId: actingAgentId, label, sessionMode },
        () => OPERATIONS[listed].run({ db, call, actor, companyId: link.companyId, args, target: targetAgentId }));
    } catch (error) {
      logger.warn({ linkId: link.id, actId: row.actId, err: error instanceof Error ? error.name : "Error" }, "primary agent link act failed to run");
      outcome = refused(500, "act_failed");
    }
  }
  const mayHaveChanged = Boolean(dispatcher) && changes && outcome.status >= 500;
  if (outcome.projection && !projectionFits(row.actId, listed, outcome.status, outcome.projection)) {
    outcome = refused(422, ACT_CODES.projectionTooLarge);
  }
  const answerBytes = Buffer.byteLength(JSON.stringify(outcome.projection ?? outcome.refusal ?? {}), "utf8");
  const settledRow = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const [current] = await tx.select().from(primaryAgentLinkActs).where(receiptKey(row)).for("update");
    if (!current) return row;
    return (await settle(tx, current, mayHaveChanged ? unknownSettlement : { state: "settled", ...outcome, answerBytes })) ?? current;
  });
  return settledRow.state === "outcome_unknown" ? stateAnswer(row.actId, "outcome_unknown") : settledAnswer(settledRow, false);
});
