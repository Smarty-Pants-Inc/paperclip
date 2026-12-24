// Fork: one shared access check, decoration and serialization per live event and access class.
import { createLiveEventDelivery, sharedDeliveryRead, type LiveDeliveryEncoded, type LiveDeliveryReads, type LiveDeliveryShared } from "./live-event-delivery.js";
import { crossProcessLiveEventKey } from "./cross-process-live-events.js";
import { isCloudSupportSession } from "../services/cloud-support-session.js";
import { runsThatUsedGoogleWorkspace } from "../services/tool-access/connections/google-content-retention.js";
import { localAgentProcessBoundary } from "../middleware/local-agent-process-boundary.js";
import { localOperatorCredential } from "../middleware/local-operator-credential.js";
import { agentApiKeyAuthenticationQuery } from "../middleware/auth.js";
import {
  reloadStartupOriginConfigFile,
  trustedWebSocketUpgradeOrigin,
  type TrustProxyPolicy,
} from "../middleware/board-mutation-guard.js";
import { LOCAL_OPERATOR_SOCKET_PARAM } from "@paperclipai/shared/local-operator-credential";
import { skillAccessService } from "../services/skill-access.js";
import { createHash } from "node:crypto";
import type { IncomingMessage, Server as HttpServer } from "node:http";
import { createRequire } from "node:module";
import type { Duplex } from "node:stream";
import { and, eq, isNull, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentApiKeys,
  agents,
  companyMemberships,
  heartbeatRuns,
  instanceUserRoles,
  issues,
  projects,
} from "@paperclipai/db";
import { readCachedActiveMembership, withUncachedMembershipReads } from "../services/membership-read-cache.js";
import { preparedStatement } from "../services/prepared-statements.js";
import { issueActivityChangesTaskIdentity, type DeploymentMode, type LiveEvent } from "@paperclipai/shared";
import type { BetterAuthSessionResult } from "../auth/better-auth.js";
import { logger } from "../middleware/logger.js";
import { createActivityToastIdentity } from "./activity-toast-identity.js";
import { recentSubtaskParents } from "./recent-subtask-parents.js";
// Fork: one shared access check, decoration and serialization per live event and access class.
import { taskToastEligible } from "./task-toast-eligibility.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { trackIdleWork } from "../services/task-admission.js";
import { createLiveRunEventRedactor } from "../services/live-run-event-redaction.js";

interface WsSocket {
  readyState: number;
  ping(): void;
  bufferedAmount?: number;
  send(data: string, callback?: (error?: Error) => void): void;
  on(event: "message", listener: (data: Buffer, isBinary: boolean) => void): void;
  terminate(): void;
  close(code?: number, reason?: string): void;
  on(event: "pong", listener: () => void): void;
  on(event: "close", listener: () => void): void;
  on(event: "error", listener: (err: Error) => void): void;
}

interface WsServer {
  clients: Set<WsSocket>;
  close(): void;
  on(event: "connection", listener: (socket: WsSocket, req: IncomingMessage) => void): void;
  on(event: "close", listener: () => void): void;
  handleUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
    callback: (ws: WsSocket) => void,
  ): void;
  emit(event: "connection", ws: WsSocket, req: IncomingMessage): boolean;
}

const require = createRequire(import.meta.url);
const { WebSocket, WebSocketServer } = require("ws") as {
  WebSocket: { OPEN: number };
  WebSocketServer: new (opts: { noServer: boolean; maxPayload: number }) => WsServer;
};

import { authorizationService, issuePrivacyMode, readInstanceAdmin, type AuthorizationActor } from "../services/authorization.js";
import { withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { getHeartbeatRunReadDecisions } from "../services/heartbeat-run-privacy.js";
// Fork: combine the signed-in viewer, run and task checks in one statement.
import { readLiveSessionEvent } from "./live-session-read.js";

const LIVE_EVENT_RUN_BINDING_CACHE_MAX = 2_048;

type CachedRunBinding = {
  companyId: string;
  scopeKind: "company" | "issue" | null;
  issueId: string | null;
};

const liveEventRunBindingCaches = new WeakMap<Db, Map<string, CachedRunBinding>>();

function supportsPreparedStatements(db: Db): boolean {
  return typeof (db as { transaction?: unknown }).transaction === "function" && "_" in db;
}

const liveEventsActiveApiKeyStatement = preparedStatement((db: Db) =>
  db
    .select({ id: agentApiKeys.id })
    .from(agentApiKeys)
    .innerJoin(
      agents,
      and(eq(agents.id, agentApiKeys.agentId), eq(agents.companyId, agentApiKeys.companyId)),
    )
    .where(
      and(
        eq(agentApiKeys.id, sql.placeholder("apiKeyId")),
        isNull(agentApiKeys.revokedAt),
        sql`(${agentApiKeys.expiresAt} is null or ${agentApiKeys.expiresAt} > now())`,
        sql`coalesce(btrim(${agentApiKeys.responsibleUserId}), '') <> ''`,
        sql`${agents.status} not in ('terminated', 'pending_approval')`,
        sql`not (coalesce(${agents.lifecycleHolds}, '[]'::jsonb) @> '["setup"]'::jsonb)`,
      ),
    )
    .limit(1)
    .prepare("live_events_ws_active_api_key"),
);

function isAgentRecordAuthenticable(
  agentRecord:
    | {
        companyId: string;
        status: string;
        lifecycleHolds?: string[] | null;
      }
    | null
    | undefined,
  companyId: string,
): boolean {
  if (!agentRecord || agentRecord.companyId !== companyId) return false;
  if (agentRecord.status === "terminated" || agentRecord.status === "pending_approval") return false;
  if (Array.isArray(agentRecord.lifecycleHolds) && agentRecord.lifecycleHolds.includes("setup")) return false;
  return true;
}

const liveEventsActiveMembershipStatement = preparedStatement((db: Db) =>
  db
    .select()
    .from(companyMemberships)
    .where(
      and(
        eq(companyMemberships.companyId, sql.placeholder("companyId")),
        eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, sql.placeholder("principalId")),
        eq(companyMemberships.status, "active"),
      ),
    )
    .limit(1)
    .prepare("live_events_ws_active_membership"),
);

const liveEventsRunBindingStatement = preparedStatement((db: Db) =>
  db
    .select({
      companyId: heartbeatRuns.companyId,
      scopeKind: heartbeatRuns.scopeKind,
      issueId: heartbeatRuns.issueId,
    })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, sql.placeholder("runId")), eq(heartbeatRuns.companyId, sql.placeholder("companyId"))))
    .limit(1)
    .prepare("live_events_ws_run_binding"),
);

const liveEventsRunBindingWithParentStatement = preparedStatement((db: Db) =>
  db
    .select({
      companyId: heartbeatRuns.companyId,
      scopeKind: heartbeatRuns.scopeKind,
      issueId: heartbeatRuns.issueId,
      parentId: issues.parentId,
    })
    .from(heartbeatRuns)
    .leftJoin(issues, and(eq(issues.id, heartbeatRuns.issueId), eq(issues.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, sql.placeholder("runId")), eq(heartbeatRuns.companyId, sql.placeholder("companyId"))))
    .limit(1)
    .prepare("live_events_ws_run_binding_with_parent"),
);

function getLiveEventRunBindingCache(db: Db): Map<string, CachedRunBinding> {
  let cache = liveEventRunBindingCaches.get(db);
  if (!cache) {
    cache = new Map();
    liveEventRunBindingCaches.set(db, cache);
  }
  return cache;
}

interface UpgradeContext {
  actor: AuthorizationActor;
  apiKeyId?: string;
  companyId: string;
  actorType: "board" | "agent";
  actorId: string;
}

/** Cloud-proxied browser identity resolved from trusted x-paperclip-cloud-* headers. */
export interface CloudUpgradeActor {
  userId: string;
  /** Companies this actor may subscribe to (primary stack company + real memberships). */
  companyIds: string[];
  /** Cloud marked this as a Paperclip staff support session. */
  supportSession?: boolean;
}

interface IncomingMessageWithContext extends IncomingMessage {
  paperclipWebSocketHandled?: boolean;
  paperclipUpgradeContext?: UpgradeContext;
}

function hashToken(token: string) {
  return createHash("sha256").update(token).digest("hex");
}

function isWritableUpgradeSocket(socket: Duplex) {
  const maybeWritableState = socket as Duplex & { writable?: boolean; writableEnded?: boolean; writableDestroyed?: boolean };
  return !socket.destroyed && maybeWritableState.writable !== false && !maybeWritableState.writableEnded && !maybeWritableState.writableDestroyed;
}

function closeUpgradeSocket(socket: Duplex) {
  if (!socket.destroyed) {
    socket.destroy();
  }
}

function rejectUpgrade(socket: Duplex, statusLine: string, message: string) {
  const safe = message.replace(/[\r\n]+/g, " ").trim();
  if (!isWritableUpgradeSocket(socket)) {
    closeUpgradeSocket(socket);
    return;
  }

  try {
    socket.once("finish", () => closeUpgradeSocket(socket));
    socket.end(`HTTP/1.1 ${statusLine}\r\nConnection: close\r\nContent-Type: text/plain\r\n\r\n${safe}`);
  } catch (err) {
    logger.warn({ err }, "failed to reject live websocket upgrade");
    closeUpgradeSocket(socket);
  }
}

function parseCompanyId(pathname: string) {
  const match = pathname.match(/^\/api\/companies\/([^/]+)\/events\/ws$/);
  if (!match) return null;

  try {
    return decodeURIComponent(match[1] ?? "");
  } catch {
    return null;
  }
}

function parseBearerToken(rawAuth: string | string[] | undefined) {
  const auth = Array.isArray(rawAuth) ? rawAuth[0] : rawAuth;
  if (!auth) return null;
  if (!auth.toLowerCase().startsWith("bearer ")) return null;
  const token = auth.slice("bearer ".length).trim();
  return token.length > 0 ? token : null;
}

function headersFromIncomingMessage(req: IncomingMessage): Headers {
  const headers = new Headers();
  for (const [key, raw] of Object.entries(req.headers)) {
    if (!raw) continue;
    if (Array.isArray(raw)) {
      for (const value of raw) headers.append(key, value);
      continue;
    }
    headers.set(key, raw);
  }
  return headers;
}

export async function authorizeUpgrade(
  db: Db,
  req: IncomingMessage,
  companyId: string,
  opts: {
    deploymentMode: DeploymentMode;
    allowedHostnames?: readonly string[];
    trustProxy?: TrustProxyPolicy;
    resolveSessionFromHeaders?: (headers: Headers) => Promise<BetterAuthSessionResult | null>;
    resolveCloudActor?: (req: IncomingMessage) => Promise<CloudUpgradeActor | null>;
  },
): Promise<UpgradeContext | null> {
  const token = parseBearerToken(req.headers.authorization);

  // Browser board context has no bearer token in local_trusted and authenticated modes.
  if (!token) {
    if (opts.deploymentMode === "local_trusted") {
      const operator = localOperatorCredential();
      const socketToken = new URL(req.url ?? "/", "http://localhost").searchParams.get(LOCAL_OPERATOR_SOCKET_PARAM);
      if (operator.required && !operator.hasBrowserToken(socketToken)) return null;
      if (!(await localAgentProcessBoundary().grantsImplicitBoard(req.socket))) return null;
      return {
        companyId,
        actorType: "board",
        actorId: "board",
        actor: { type: "board", userId: "local-board", source: "local_implicit" },
      };
    }

    // Cloud-managed deployments authenticate proxied browsers with trusted
    // x-paperclip-cloud-* headers, never a local Better Auth session — the
    // session fallback below can only 403 them, which left the live-events
    // socket permanently unreachable behind the Cloud front door. A resolved
    // cloud actor is authoritative: authorize against its membership scope.
    // Absent/invalid cloud headers fall through to the session path, so
    // self-hosted behavior is unchanged.
    if (opts.resolveCloudActor) {
      const cloudActor = await opts.resolveCloudActor(req);
      if (cloudActor) {
        if (!cloudActor.companyIds.includes(companyId)) return null;
        return {
          companyId,
          actorType: "board",
          actorId: cloudActor.userId,
          actor: { type: "board", userId: cloudActor.userId, source: "cloud_tenant", companyIds: cloudActor.companyIds,
            ...(cloudActor.supportSession ? { supportSession: true } : {}) },
        };
      }
    }

    if (opts.deploymentMode !== "authenticated" || !opts.resolveSessionFromHeaders) {
      return null;
    }

    const originCheckOpts = {
      allowedHostnames: opts.allowedHostnames,
      trustProxy: opts.trustProxy,
    };
    if (
      req.headers.origin !== undefined
      && !trustedWebSocketUpgradeOrigin(req, originCheckOpts)
    ) {
      return null;
    }

    const session = await opts.resolveSessionFromHeaders(headersFromIncomingMessage(req));
    const userId = session?.user?.id;
    if (!userId) return null;

    if (!trustedWebSocketUpgradeOrigin(req, originCheckOpts)) {
      return null;
    }

    const [roleRow, memberships] = await Promise.all([
      db
        .select({ id: instanceUserRoles.id })
        .from(instanceUserRoles)
        .where(and(eq(instanceUserRoles.userId, userId), eq(instanceUserRoles.role, "instance_admin")))
        .then((rows) => rows[0] ?? null),
      db
        .select({ companyId: companyMemberships.companyId })
        .from(companyMemberships)
        .where(
          and(
            eq(companyMemberships.principalType, "user"),
            eq(companyMemberships.principalId, userId),
            eq(companyMemberships.status, "active"),
          ),
        ),
    ]);

    const hasCompanyMembership = memberships.some((row) => row.companyId === companyId);
    if (!roleRow && !hasCompanyMembership) return null;

    return {
      companyId,
      actorType: "board",
      actorId: userId,
      actor: { type: "board", userId, source: "session", companyIds: memberships.map(m => m.companyId) },
    };
  }

  const tokenHash = hashToken(token);
  const key = await agentApiKeyAuthenticationQuery(db, tokenHash)
    .then((rows) => rows[0] ?? null);

  const responsibleUserId = typeof key?.responsibleUserId === "string" ? key.responsibleUserId.trim() : "";
  if (
    !key
    || key.companyId !== companyId
    || key.scopeConfig
    || !responsibleUserId
    || (key.expiresAt && key.expiresAt.getTime() <= Date.now())
    || !isAgentRecordAuthenticable(key.agentRecord, companyId)
  ) {
    return null;
  }

  await db
    .update(agentApiKeys)
    .set({ lastUsedAt: new Date() })
    .where(eq(agentApiKeys.id, key.id));

  return {
    companyId,
    actorType: "agent",
    actorId: key.agentId,
    apiKeyId: key.id,
    actor: { type: "agent", agentId: key.agentId, companyId, source: "agent_key", onBehalfOfUserId: responsibleUserId },
  };
}

export function setupLiveEventsWebSocketServer(
  server: HttpServer,
  db: Db,
  opts: {
    deploymentMode: DeploymentMode;
    allowedHostnames?: readonly string[];
    trustProxy?: TrustProxyPolicy;
    subscribeInvalidation?: (companyId: string, resync: () => void) => () => void;
    subscribeLiveEvents?: (companyId: string, listener: (event: LiveEvent) => void, resync: () => void) => () => void;
    resolveSessionFromHeaders?: (headers: Headers) => Promise<BetterAuthSessionResult | null>;
    /**
     * Resolves a Cloud-proxied browser's identity from the trusted
     * x-paperclip-cloud-* headers on the upgrade request. Wired by managed
     * deployments; self-hosted instances leave it unset.
     */
    resolveCloudActor?: (req: IncomingMessage) => Promise<CloudUpgradeActor | null>;
  },
) {
  const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
  reloadStartupOriginConfigFile();
  const redactRunEvent = createLiveRunEventRedactor(db);
  const readActivityIdentity = createActivityToastIdentity(db);
  // Reads for one event, shared by the sockets delivering it and dropped after
  // 250 ms. A viewer's permission read is joined only by an identical authorization
  // context, and only before it is sent: it is sent on the next turn, in its own read
  // scope, so every permission input it uses is read after the last socket joined it,
  // never taken from an earlier read of the socket that opened it. A socket that asks
  // later makes its own read. A joined read is not kept for that socket's later events.
  // A failed read is not handed on either: each joining socket then makes its own read.
  const eventReads = new Map<number | string, LiveDeliveryReads>();
  // Fork: one shared access check, decoration and serialization per live event and access class.
  // One authorization, decoration and serialization result per event and
  // authorization context for sockets that receive the event in the same turn.
  // A socket that starts later makes its own fresh check; a failed shared
  // pipeline falls back to the joining socket's own check.
  const preparedByEvent = new WeakMap<LiveEvent, Map<string, { owner: boolean; pending: Promise<LiveDeliveryEncoded | null> }>>();
  const sharedPrepared: LiveDeliveryShared = {
    prepare(source, accessKey, run) {
      let entries = preparedByEvent.get(source);
      if (!entries) {
        const opened = new Map<string, { owner: boolean; pending: Promise<LiveDeliveryEncoded | null> }>();
        preparedByEvent.set(source, entries = opened);
        // Join only sockets that ask in the turn the first one opened the event, before its read is sent.
        setImmediate(() => { if (preparedByEvent.get(source) === opened) preparedByEvent.delete(source); }).unref?.();
      }
      const existing = entries.get(accessKey);
      if (existing) return { owner: false, pending: existing.pending };
      const pending = run();
      entries.set(accessKey, { owner: true, pending });
      return { owner: true, pending };
    },
  };
  const toastResults = new WeakMap<object, Map<string, Promise<boolean>>>();
  function toastEligibleFor(source: LiveEvent, visible: LiveEvent, userId: string | null) {
    const key = userId ?? "";
    let results = toastResults.get(source);
    if (!results) toastResults.set(source, results = new Map());
    let pending = results.get(key);
    if (!pending) {
      // Fork: same-viewer results are shared here; the upstream three-argument check is unchanged.
      pending = taskToastEligible(db, visible, userId);
      results.set(key, pending);
      pending.catch(() => { if (results!.get(key) === pending) results!.delete(key); });
    }
    return pending;
  }
  // The reads every socket delivering this event shares, or null for an event without a publisher mark.
  function eventSharedReads(event: LiveEvent): LiveDeliveryReads | null {
    // With cross-process live events another publisher's event can carry the same id: key by publisher and id.
    const eventKey = opts.subscribeLiveEvents ? crossProcessLiveEventKey(event) : event.id;
    if (eventKey === null) return null;
    const opened = eventReads.get(eventKey);
    if (opened) return opened;
    const shared = new Map() as LiveDeliveryReads;
    eventReads.set(eventKey, shared);
    setTimeout(() => eventReads.delete(eventKey), 250).unref();
    return shared;
  }
  // A socket's own reads for its queued events, joined with the reads every socket delivering this event shares.
  // For reads that do not depend on the viewer: a read either set holds is used, and a new read enters both.
  function socketAndEventReads(reads: LiveDeliveryReads, event: LiveEvent): LiveDeliveryReads {
    const shared = eventSharedReads(event);
    if (!shared) return reads;
    const joined = {
      get: (key: string) => reads.get(key) ?? shared.get(key),
      set: (key: string, value: Promise<unknown>) => { reads.set(key, value); shared.set(key, value); return joined; },
      delete: (key: string) => {
        const value = joined.get(key);
        if (reads.get(key) === value) reads.delete(key);
        if (shared.get(key) === value) shared.delete(key);
        return value !== undefined;
      },
    };
    return joined as unknown as LiveDeliveryReads;
  }
  function sharedEventRead<T>(reads: LiveDeliveryReads, event: LiveEvent, viewer: string | null, key: string, read: () => Promise<T>) {
    const own = reads.get(key) as Promise<T> | undefined;
    if (own) return own;
    const shared = eventSharedReads(event);
    if (!shared) return sharedDeliveryRead(reads, key, read);
    const sharedKey = viewer ? `${viewer}:${key}` : key;
    let started = false as boolean;
    const pending = sharedDeliveryRead(shared, sharedKey, () => {
      started = true;
      return sharedDeliveryRead(reads, key, viewer
        ? () => new Promise<void>(resolve => setImmediate(resolve)).then(() => { shared.delete(sharedKey); return withFreshAuthorizationReads(read); })
        : read);
    });
    return started ? pending : pending.catch(() => sharedDeliveryRead(reads, key, read));
  }
  const cleanupByClient = new Map<WsSocket, () => void>();
  const aliveByClient = new Map<WsSocket, boolean>();

  const pingInterval = setInterval(() => {
    for (const socket of wss.clients) {
      if (!aliveByClient.get(socket)) {
        socket.terminate();
        continue;
      }
      aliveByClient.set(socket, false);
      socket.ping();
    }
  }, 30000);

  wss.on("connection", (socket: WsSocket, req: IncomingMessage) => {
    const context = (req as IncomingMessageWithContext).paperclipUpgradeContext;
    if (!context) {
      socket.close(1008, "missing context");
      return;
    }

    const access = authorizationService(db);
    const viewer = JSON.stringify([context.actor, context.apiKeyId, context.companyId]);
    // Signed-in pages share event reads. Cloud pages and agent keys share only run events;
    // other notifications keep their per-socket principal check.
    const sharesEventReads = (event: LiveEvent) => (context.actor.source === "session" ||
      (context.actor.source !== "local_implicit" && event.type.startsWith("heartbeat.run."))) && issuePrivacyMode() !== "shadow";
    const eventRead = <T,>(reads: LiveDeliveryReads, event: LiveEvent, sharedAs: string | null, key: string, read: () => Promise<T>) =>
      sharesEventReads(event)
        ? sharedEventRead(reads, event, sharedAs, key, read)
        : sharedDeliveryRead(reads, key, read);
    const canReadCompany = async (companyId: string) => (await access.decide({
      actor: context.actor, action: "company_scope:read", resource: { type: "company", companyId },
    })).allowed;
    function visibleEvent(event: LiveEvent, reads: LiveDeliveryReads): Promise<LiveEvent | null> {
      const useSessionReads = context!.actor.source === "session" && issuePrivacyMode() !== "shadow";
      // Fork: use the socket's existing read set for already queued events.
      // A new set must see any revocation committed before it opened.
      return useSessionReads
        ? withUncachedMembershipReads(() => withFreshAuthorizationReads(() => authorizeVisibleEvent(event, reads, useSessionReads)))
        : authorizeVisibleEvent(event, reads, useSessionReads);
    }
    async function authorizeVisibleEvent(event: LiveEvent, reads: LiveDeliveryReads, useSessionReads: boolean): Promise<LiveEvent | null> {
      // Fork: one shared access check, decoration and serialization per live event and access class.
      const navigationReads = socketAndEventReads(reads, event);
      // Issue-scoped notices carry only the task ID; the page reads the content itself.
      const issueIdOnlyNotice = event.type === "issue.queued_comments.updated" || event.type === "email.thread.updated"
        || event.type === "browser.task.updated";
      if (issueIdOnlyNotice && (typeof event.payload.issueId !== "string" || !event.payload.issueId)) return null;
      if (event.payload.entityType === "case") return null;
      if (event.type === "activity.logged" && String(event.payload.action ?? "").startsWith("recent_tasks.")) {
        // Recents receipts are personal: only the owner's connections receive
        // them, with no details, so the owner's other clients refetch the list.
        const details = event.payload.details && typeof event.payload.details === "object" && !Array.isArray(event.payload.details)
          ? event.payload.details as Record<string, unknown> : {};
        const viewerId = context!.actor.type === "board" ? context!.actor.userId : null;
        if (!viewerId || details.userId !== viewerId) return null;
        return { ...event, payload: {
          action: event.payload.action, entityType: event.payload.entityType, entityId: event.payload.entityId,
          ...(typeof details.clientMutationId === "string" ? { clientMutationId: details.clientMutationId } : {}),
        } };
      }
      if (context!.actor.source === "local_implicit" && !issueIdOnlyNotice) {
        if (event.type === "activity.logged" && event.payload.entityType === "issue") {
          const identity = await readActivityIdentity(event);
          const details = event.payload.details && typeof event.payload.details === "object" && !Array.isArray(event.payload.details)
            ? event.payload.details as Record<string, unknown> : {};
          return { ...event, payload: { ...event.payload,
            ...(event.payload.action === "issue.comment_added" ? { details: { ...details,
              changes: undefined,
              issueTitle: "issueTitle" in identity ? identity.issueTitle : undefined,
              bodySnippet: "notificationDetails" in identity ? identity.notificationDetails?.bodySnippet : undefined } } : {}),
            taskIdentityChanged: issueActivityChangesTaskIdentity(event.payload.action, event.payload.details),
            ...identity,
            // Fork: one shared access check, decoration and serialization per live event and access class.
            ...await recentSubtaskParents(db, context!.actor, event.companyId, event.payload, navigationReads, undefined, viewer) } };
        }
        if (event.type === "heartbeat.run.status" || event.type === "heartbeat.run.queued") {
          return { ...event, payload: { ...event.payload,
            // Fork: one shared access check, decoration and serialization per live event and access class.
            ...await recentSubtaskParents(db, context!.actor, event.companyId, event.payload, navigationReads, undefined, viewer) } };
        }
        return event;
      }
      const usePrepared = supportsPreparedStatements(db);
      const isStreamingRunEvent = event.type === "heartbeat.run.event"
        || event.type === "heartbeat.run.log"
        || event.type === "heartbeat.run.tool_progress";
      const payload = event.payload;
      const detailsRecord =
        payload.details && typeof payload.details === "object" && !Array.isArray(payload.details)
          ? (payload.details as Record<string, unknown>)
          : null;
      const recordSourceIssueId =
        event.type === "activity.logged" &&
        payload.entityType === "record" &&
        typeof detailsRecord?.sourceIssueId === "string"
          ? detailsRecord.sourceIssueId
          : null;
      const issueId = typeof payload.issueId === "string" ? payload.issueId
        : payload.entityType === "issue" && typeof payload.entityId === "string" ? payload.entityId
        : recordSourceIssueId;
      const runId = typeof payload.runId === "string" ? payload.runId
        : payload.entityType === "heartbeat_run" && typeof payload.entityId === "string" ? payload.entityId : null;
      // A signed-in page reads the company check, run binding and task decision of a task or run event in one
      // shared read, made after the last page joined it, rather than its own company check and run binding first.
      const folded = useSessionReads && Boolean(issueId || runId);
      const principalActive = folded || await eventRead(reads, event, viewer, "principal", async () => {
        if (useSessionReads || context!.actor.source === "local_implicit") return canReadCompany(event.companyId);
        if (context!.apiKeyId) {
          if (usePrepared) {
            const active = await liveEventsActiveApiKeyStatement(db).execute({ apiKeyId: context!.apiKeyId });
            return active.length > 0;
          }
          const [activeKey] = await db
            .select({
              id: agentApiKeys.id,
              agentId: agentApiKeys.agentId,
              companyId: agentApiKeys.companyId,
              responsibleUserId: agentApiKeys.responsibleUserId,
              expiresAt: agentApiKeys.expiresAt,
            })
            .from(agentApiKeys)
            .where(and(eq(agentApiKeys.id, context!.apiKeyId), isNull(agentApiKeys.revokedAt)))
            .limit(1);
          if (
            !activeKey
            || !activeKey.responsibleUserId?.trim()
            || (activeKey.expiresAt && activeKey.expiresAt.getTime() <= Date.now())
          ) {
            return false;
          }
          const [activeAgent] = await db
            .select({
              companyId: agents.companyId,
              status: agents.status,
              lifecycleHolds: agents.lifecycleHolds,
            })
            .from(agents)
            .where(eq(agents.id, activeKey.agentId))
            .limit(1);
          return isAgentRecordAuthenticable(activeAgent, activeKey.companyId);
        }
        const membership = await readCachedActiveMembership(
          db,
          { companyId: context!.companyId, principalType: "user", principalId: context!.actorId },
          () => (usePrepared
            ? liveEventsActiveMembershipStatement(db).execute({
              companyId: context!.companyId,
              principalId: context!.actorId,
            })
            : db.select().from(companyMemberships)
              .where(and(eq(companyMemberships.companyId, context!.companyId), eq(companyMemberships.principalType, "user"),
                eq(companyMemberships.principalId, context!.actorId), eq(companyMemberships.status, "active"))).limit(1)
          ).then((rows) => rows[0] ?? null),
        );
        if (membership) return true;
        return context!.actor.source !== "cloud_tenant" && await readInstanceAdmin(db, context!.actorId);
      });
      if (!principalActive) return null;
      let verifiedCompanyScopeRead = false;
      if (!useSessionReads && isStreamingRunEvent) {
        const allowed = await eventRead(reads, event, viewer, "transcript-scope", () => canReadCompany(event.companyId));
        if (!allowed) return null;
        verifiedCompanyScopeRead = true;
        if (isCloudSupportSession(context!.actor)) {
          if (!runId) return null;
          const usedGoogle = await eventRead(reads, event, viewer, `support-google:${runId}`, async () =>
            (await runsThatUsedGoogleWorkspace(db, event.companyId, [runId])).has(runId));
          if (usedGoogle) return null;
        }
      }
      const readBindings: Parameters<typeof getHeartbeatRunReadDecisions>[3][number][] = [];
      let navigationTask: { id: string; parentId: string | null } | undefined;
      if (issueId) {
        readBindings.push({ companyId: event.companyId, scopeKind: "issue", issueId });
      }
      // Fork: a signed-in page's folded decision reads this binding fresh, inside the shared decision.
      const readRunBinding = async (id: string) => (usePrepared
        ? await liveEventsRunBindingWithParentStatement(db).execute({ runId: id, companyId: event.companyId })
        : await db.select({
          companyId: heartbeatRuns.companyId,
          scopeKind: heartbeatRuns.scopeKind,
          issueId: heartbeatRuns.issueId,
          // Reuse this narrow binding for navigation hints after authorization.
          parentId: issues.parentId,
        }).from(heartbeatRuns).leftJoin(issues, and(eq(issues.id, heartbeatRuns.issueId), eq(issues.companyId, heartbeatRuns.companyId)))
          .where(and(eq(heartbeatRuns.id, id), eq(heartbeatRuns.companyId, event.companyId))))[0];
      if (runId && !folded) {
        const needsParentId = event.type === "heartbeat.run.status" || event.type === "heartbeat.run.queued";
        if (needsParentId) {
          const run = await eventRead(reads, event, viewer, `run:${runId}:parent`, () => readRunBinding(runId));
          if (!run) return null;
          readBindings.push(run);
          if (run.issueId) navigationTask = { id: run.issueId, parentId: run.parentId };
        } else {
          const runCacheKey = `${event.companyId}:${runId}`;
          const runCache = getLiveEventRunBindingCache(db);
          let run = runCache.get(runCacheKey);
          if (run) {
            runCache.delete(runCacheKey);
            runCache.set(runCacheKey, run);
          } else {
            run = await eventRead(reads, event, viewer, `run:${runId}`, async () => (usePrepared
              ? await liveEventsRunBindingStatement(db).execute({ runId, companyId: event.companyId })
              : await db.select({
                companyId: heartbeatRuns.companyId,
                scopeKind: heartbeatRuns.scopeKind,
                issueId: heartbeatRuns.issueId,
              }).from(heartbeatRuns)
                .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, event.companyId))).limit(1))[0]);
            if (run) {
              runCache.set(runCacheKey, run);
              while (runCache.size > LIVE_EVENT_RUN_BINDING_CACHE_MAX) {
                const oldest = runCache.keys().next().value;
                if (oldest === undefined) break;
                runCache.delete(oldest);
              }
            }
          }
          if (!run) return null;
          readBindings.push(run);
        }
      }
      const decision = await eventRead(reads, event, viewer, `read:${issueId ?? ""}:${runId ?? ""}`, async () => {
        let bindings = readBindings;
        let run: Awaited<ReturnType<typeof readRunBinding>> | undefined;
        if (folded) {
          // Fork: only ordinary signed-in boards use the combined read. Keep
          // delegated checks and shadow auditing on their full policy path.
          const actor = context!.actor;
          const mode = issuePrivacyMode();
          if (usePrepared && mode !== "shadow" && actor.type === "board" && actor.source === "session"
            && actor.userId && !actor.ignoreInstanceAdmin && !actor.authorizingUserId) {
            return readLiveSessionEvent(db, mode, {
              userId: actor.userId, companyId: event.companyId, runId: runId || null, issueId: issueId || null,
            });
          }
          if (!(await canReadCompany(event.companyId))) return null;
          run = runId ? await readRunBinding(runId) : undefined;
          if (runId && !run) return null;
          if (run) bindings = [...readBindings, run];
        }
        return (await getHeartbeatRunReadDecisions(db, access, context!.actor, bindings,
          useSessionReads || verifiedCompanyScopeRead ? { verifiedCompanyScopeReadId: event.companyId } : undefined)).every(Boolean) ? { run } : null;
      });
      if (!decision) return null;
      if (decision.run?.issueId) navigationTask = { id: decision.run.issueId, parentId: decision.run.parentId };
      if (["company_skill", "company_skill_source"].includes(String(payload.entityType)) && typeof payload.entityId === "string") {
        try {
          const skills = skillAccessService(db, context!.actor);
          if (payload.entityType === "company_skill") await skills.assertSkill(event.companyId, payload.entityId);
          else await skills.assertSource(event.companyId, payload.entityId);
        } catch { return null; }
      }
      if (payload.entityType === "project" && typeof payload.entityId === "string") {
        const [project] = await db.select({ id: projects.id }).from(projects)
          .where(and(eq(projects.id, payload.entityId), eq(projects.companyId, event.companyId))).limit(1);
        if (!project || !(await access.decide({ actor: context!.actor, action: "project:read",
          resource: { type: "project", companyId: event.companyId, projectId: project.id } })).allowed) return null;
      }
      if (event.type.startsWith("heartbeat.run.")) {
        if (!runId) return null;
        return event.type === "heartbeat.run.status" || event.type === "heartbeat.run.queued"
          // Fork: one shared access check, decoration and serialization per live event and access class.
          ? { ...event, payload: { ...event.payload, ...await recentSubtaskParents(db, context!.actor, event.companyId, payload, navigationReads, navigationTask, viewer) } }
          : event;
      }
      if (issueIdOnlyNotice) return issueId ? { ...event, payload: { issueId } } : null;
      if (event.type === "agent.session.goal.changed") return issueId ? event : null;
      if (event.type === "activity.logged") return { ...event, payload: {
        action: payload.action, entityType: payload.entityType, entityId: payload.entityId,
        // A closed boolean derived from details, so task pickers can tell a
        // created, deleted, hidden or renamed task from routine progress.
        ...(payload.entityType === "issue"
          ? { taskIdentityChanged: issueActivityChangesTaskIdentity(payload.action, payload.details) }
          : {}),
        // Expose only the authorized sourceIssueId for record events so signed-in
        // task chat threads invalidate live without sending restricted record details.
        ...(recordSourceIssueId ? { sourceIssueId: recordSourceIssueId } : {}),
        ...(issueId && payload.entityType !== "record" ? await readActivityIdentity(event) : {}),
        // Fork: one shared access check, decoration and serialization per live event and access class.
        ...await recentSubtaskParents(db, context!.actor, event.companyId, payload, navigationReads, undefined, viewer),
      } };
      if (event.type === "agent.status") return { ...event, payload: { agentId: payload.agentId, status: payload.status } };
      if (event.type === "agent.runtime_state.updated") return { ...event, payload: { agentId: payload.agentId } };
      if (event.type === "external_object.updated") return { ...event, payload: { externalObjectId: payload.externalObjectId } };
      // Only the id: reading the checklist itself goes through the board-only API.
      if (event.type === "agent_setup_progress.updated") return { ...event, payload: { progressId: payload.progressId } };
      // Safe, content-free gate status notification (no private issue titles/ids);
      // the browser refetches `/api/companies/:companyId/cloud-inference/status`.
      if (event.type === "cloud_trial.status.updated") {
        return {
          ...event,
          payload: {
            ...(typeof payload.status === "string" ? { status: payload.status } : {}),
            ...(payload.gateReason === null || typeof payload.gateReason === "string"
              ? { gateReason: payload.gateReason }
              : {}),
            ...(typeof payload.llmBlocked === "boolean" ? { llmBlocked: payload.llmBlocked } : {}),
            ...(typeof payload.heldIssueCount === "number" ? { heldIssueCount: payload.heldIssueCount } : {}),
            ...(typeof payload.migratedCount === "number" ? { migratedCount: payload.migratedCount } : {}),
          },
        };
      }
      if (event.type.startsWith("plugin.")) return event;
      return null;
    }
    // Fork: one shared access check, decoration and serialization per live event and access class.
    const delivery = createLiveEventDelivery({ socket, companyId: context.companyId, accessKey: viewer, shared: sharedPrepared, authorize: async (event, reads) => {
      const visible = await visibleEvent(event, reads);
      if (!visible || visible.type !== "heartbeat.run.event") return visible;
      const payload = visible.payload.payload;
      if (!payload || typeof payload !== "object" || Array.isArray(payload) || !("prpEvent" in payload)) return visible;
      // The run's redactions do not depend on the viewer: every socket delivering this event shares them.
      return redactRunEvent(visible, socketAndEventReads(reads, event));
    },
      // Fork: one shared access check, decoration and serialization per live event and access class.
      decorate: async (visible, source) => {
        let toastEligible = false;
        try {
          // Fork: one shared access check, decoration and serialization per live event and access class.
          toastEligible = await toastEligibleFor(source ?? visible, visible,
            context.actor.type === "board" ? context.actor.userId ?? null : null);
        } catch (err) { logger.warn({ err, companyId: context.companyId }, "task toast eligibility failed"); }
        return { ...visible, toastEligible };
      },
      onError: err => logger.warn({ err, companyId: context.companyId }, "live event authorization failed"),
    });
    const unsubscribe = opts.subscribeLiveEvents
      ? opts.subscribeLiveEvents(context.companyId, delivery.enqueue, delivery.requestResync)
      : subscribeCompanyLiveEvents(context.companyId, delivery.enqueue);
    const unsubscribeInvalidation = opts.subscribeInvalidation?.(context.companyId, delivery.requestResync);
    socket.on("message", (data, isBinary) => {
      if (isBinary) { socket.close(1003, "text messages required"); return; }
      delivery.receive(data.toString());
    });
    cleanupByClient.set(socket, () => { unsubscribe(); unsubscribeInvalidation?.(); delivery.dispose(); });
    aliveByClient.set(socket, true);

    socket.on("pong", () => {
      aliveByClient.set(socket, true);
    });

    socket.on("close", () => {
      const cleanup = cleanupByClient.get(socket);
      if (cleanup) cleanup();
      cleanupByClient.delete(socket);
      aliveByClient.delete(socket);
    });

    socket.on("error", (err: Error) => {
      logger.warn({ err, companyId: context.companyId }, "live websocket client error");
    });
  });

  wss.on("close", () => {
    clearInterval(pingInterval);
  });

  server.on("upgrade", (req, socket, head) => {
    if ((req as IncomingMessageWithContext).paperclipWebSocketHandled) {
      return;
    }

    const logPath = req.url?.split("?")[0];
    const onRawSocketError = (err: Error) => {
      logger.warn({ err, path: logPath }, "live websocket upgrade socket error");
    };
    const cleanupRawSocketListeners = () => {
      socket.off("error", onRawSocketError);
      socket.off("close", cleanupRawSocketListeners);
    };

    socket.on("error", onRawSocketError);
    socket.once("close", cleanupRawSocketListeners);

    if (!req.url) {
      rejectUpgrade(socket, "400 Bad Request", "missing url");
      return;
    }

    const url = new URL(req.url, "http://localhost");
    const companyId = parseCompanyId(url.pathname);
    if (!companyId) {
      closeUpgradeSocket(socket);
      return;
    }

    if (url.searchParams.has("token")) {
      rejectUpgrade(socket, "400 Bad Request", "credentials are not accepted in the URL");
      return;
    }

    // Upgrade admission precedes this async authentication. An idle hold or
    // socket close must not make its accepted database writes disappear.
    void trackIdleWork(authorizeUpgrade(db, req, companyId, {
      deploymentMode: opts.deploymentMode,
      allowedHostnames: opts.allowedHostnames,
      trustProxy: opts.trustProxy,
      resolveSessionFromHeaders: opts.resolveSessionFromHeaders,
      resolveCloudActor: opts.resolveCloudActor,
    })
      .then((context) => {
        if (!context) {
          rejectUpgrade(socket, "403 Forbidden", "forbidden");
          return;
        }

        if (!isWritableUpgradeSocket(socket)) {
          cleanupRawSocketListeners();
          return;
        }

        const reqWithContext = req as IncomingMessageWithContext;
        reqWithContext.paperclipUpgradeContext = context;

        cleanupRawSocketListeners();
        wss.handleUpgrade(req, socket, head, (ws: WsSocket) => {
          wss.emit("connection", ws, reqWithContext);
        });
      })
      .catch((err) => {
        logger.error({ err, path: logPath }, "failed websocket upgrade authorization");
        rejectUpgrade(socket, "500 Internal Server Error", "upgrade failed");
      }));
  });

  return wss;
}
