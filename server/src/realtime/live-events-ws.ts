import { createLiveEventDelivery, sharedDeliveryRead, type LiveDeliveryReads } from "./live-event-delivery.js";
import { localAgentProcessBoundary } from "../middleware/local-agent-process-boundary.js";
import { skillAccessService } from "../services/skill-access.js";
import { createHash } from "node:crypto";
import type { IncomingMessage, Server as HttpServer } from "node:http";
import { createRequire } from "node:module";
import type { Duplex } from "node:stream";
import { and, eq, isNull } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agentApiKeys, companyMemberships, instanceUserRoles, heartbeatRuns, issues, projects } from "@paperclipai/db";
import { issueActivityChangesTaskIdentity, type DeploymentMode, type LiveEvent } from "@paperclipai/shared";
import type { BetterAuthSessionResult } from "../auth/better-auth.js";
import { logger } from "../middleware/logger.js";
import { createActivityToastIdentity } from "./activity-toast-identity.js";
import { recentSubtaskParents } from "./recent-subtask-parents.js";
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

import { authorizationService, issuePrivacyMode, type AuthorizationActor } from "../services/authorization.js";
import { withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { getHeartbeatRunReadDecisions } from "../services/heartbeat-run-privacy.js";
import { canActorReadCase } from "../services/case-access.js";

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

async function authorizeUpgrade(
  db: Db,
  req: IncomingMessage,
  companyId: string,
  url: URL,
  opts: {
    deploymentMode: DeploymentMode;
    resolveSessionFromHeaders?: (headers: Headers) => Promise<BetterAuthSessionResult | null>;
    resolveCloudActor?: (req: IncomingMessage) => Promise<CloudUpgradeActor | null>;
  },
): Promise<UpgradeContext | null> {
  const queryToken = url.searchParams.get("token")?.trim() ?? "";
  const authToken = parseBearerToken(req.headers.authorization);
  const token = authToken ?? (queryToken.length > 0 ? queryToken : null);

  // Browser board context has no bearer token in local_trusted and authenticated modes.
  if (!token) {
    if (opts.deploymentMode === "local_trusted") {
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
          actor: { type: "board", userId: cloudActor.userId, source: "cloud_tenant", companyIds: cloudActor.companyIds },
        };
      }
    }

    if (opts.deploymentMode !== "authenticated" || !opts.resolveSessionFromHeaders) {
      return null;
    }

    const session = await opts.resolveSessionFromHeaders(headersFromIncomingMessage(req));
    const userId = session?.user?.id;
    if (!userId) return null;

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
  const key = await db
    .select()
    .from(agentApiKeys)
    .where(and(eq(agentApiKeys.keyHash, tokenHash), isNull(agentApiKeys.revokedAt)))
    .then((rows) => rows[0] ?? null);

  if (!key || key.companyId !== companyId || key.scopeConfig) {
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
    actor: { type: "agent", agentId: key.agentId, companyId, source: "agent_key", onBehalfOfUserId: key.responsibleUserId },
  };
}

// How long after a page began authorizing an event it relies only on another of the
// person's pages for an in-flight permission read. After that it also makes its own read.
// The bound counts the time the page already spent on that event's earlier reads.
const JOINED_READ_HEDGE_MS = 100;

export function setupLiveEventsWebSocketServer(
  server: HttpServer,
  db: Db,
  opts: {
    deploymentMode: DeploymentMode;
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
  const redactRunEvent = createLiveRunEventRedactor(db);
  const readActivityIdentity = createActivityToastIdentity(db);
  // Reads for one event, shared by the sockets delivering it and dropped after
  // 250 ms. A viewer's permission read is joined only while in flight, by an
  // identical authorization context: a completed allow is never handed to
  // another socket, and a joined read is not kept for that socket's later events.
  // A socket that joins a read in flight also makes its own read: at once for a run
  // binding, which other people's pages share, and for a permission read once
  // JOINED_READ_HEDGE_MS has passed since it began authorizing the event. The first
  // read to succeed is used, and the socket keeps its own read for later events only
  // if that read won. A failed read never grants: if the shared read fails, the
  // socket's own read decides. So a stalled shared read holds another page back by
  // at most JOINED_READ_HEDGE_MS for a permission read, and not at all for a binding.
  const eventReads = new Map<number, LiveDeliveryReads>();
  const finishedBindings = new WeakSet<Promise<unknown>>();
  function sharedEventRead<T>(reads: LiveDeliveryReads, event: LiveEvent, viewer: string | null, key: string,
    read: () => Promise<T>, authorizingSince: number) {
    const own = reads.get(key) as Promise<T> | undefined;
    if (own) return own;
    const opened = eventReads.get(event.id);
    const shared = opened ?? new Map() as LiveDeliveryReads;
    if (!opened) {
      eventReads.set(event.id, shared);
      setTimeout(() => eventReads.delete(event.id), 250).unref();
    }
    const sharedKey = viewer ? `${viewer}:${key}` : key;
    let started = false as boolean;
    const pending = sharedDeliveryRead(shared, sharedKey, () => {
      started = true;
      const ownRead = sharedDeliveryRead(reads, key, read);
      if (viewer) return ownRead.finally(() => shared.delete(sharedKey));
      ownRead.then(() => finishedBindings.add(ownRead), () => undefined);
      return ownRead;
    });
    // A finished run binding is used as it is; no page waits on it.
    if (started || finishedBindings.has(pending)) return pending;
    return new Promise<T>((resolve, reject) => {
      let settled = false, ownStarted = false, sharedFailed = false;
      let ownFailure: { error: unknown } | undefined;
      let hedge: ReturnType<typeof setTimeout> | undefined;
      const succeed = (value: T) => {
        if (settled) return;
        settled = true;
        clearTimeout(hedge);
        resolve(value);
      };
      // The socket keeps its own read for later events only if that read wins:
      // a losing read may still be pending and is never reused.
      const readOwn = () => {
        if (ownStarted) return;
        ownStarted = true;
        clearTimeout(hedge);
        const ownRead = sharedDeliveryRead(undefined, key, read);
        ownRead.then(value => {
          if (settled) return;
          if (!reads.has(key)) reads.set(key, ownRead);
          succeed(value);
        }, error => {
          ownFailure = { error };
          if (sharedFailed && !settled) { settled = true; reject(error); }
        });
      };
      pending.then(succeed, () => {
        sharedFailed = true;
        if (settled) return;
        if (ownFailure) { settled = true; reject(ownFailure.error); }
        else readOwn();
      });
      const delay = viewer ? authorizingSince + JOINED_READ_HEDGE_MS - Date.now() : 0;
      if (delay <= 0) readOwn();
      else {
        hedge = setTimeout(readOwn, delay);
        hedge.unref?.();
      }
    });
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
    // Only a signed-in page outside privacy shadow mode shares reads with the
    // person's other pages. Agent-key, delegated, cloud-header and shadow-mode
    // sockets keep their own reads. Reads are shared only for events this process
    // published itself: with cross-process live events, another publisher's event
    // can carry the same id, so every socket then keeps its own reads.
    const sharesEventReads = !opts.subscribeLiveEvents && context.actor.source === "session";
    // Delivery authorizes one event at a time per socket; this is when it began the current one.
    let authorizingSince = Date.now();
    const eventRead = <T,>(reads: LiveDeliveryReads, event: LiveEvent, sharedAs: string | null, key: string, read: () => Promise<T>) =>
      sharesEventReads && issuePrivacyMode() !== "shadow"
        ? sharedEventRead(reads, event, sharedAs, key, read, authorizingSince)
        : sharedDeliveryRead(reads, key, read);
    const canReadCompany = async (companyId: string) => (await access.decide({
      actor: context.actor, action: "company_scope:read", resource: { type: "company", companyId },
    })).allowed;
    function visibleEvent(event: LiveEvent, reads: LiveDeliveryReads): Promise<LiveEvent | null> {
      const useSessionReads = context!.actor.source === "session" && issuePrivacyMode() !== "shadow";
      return useSessionReads
        ? withFreshAuthorizationReads(() => authorizeVisibleEvent(event, reads, useSessionReads))
        : authorizeVisibleEvent(event, reads, useSessionReads);
    }
    async function authorizeVisibleEvent(event: LiveEvent, reads: LiveDeliveryReads, useSessionReads: boolean): Promise<LiveEvent | null> {
      if (event.payload.entityType === "case" && (typeof event.payload.entityId !== "string"
        || !(await canActorReadCase(db, context!.actor, { id: event.payload.entityId, companyId: event.companyId })))) return null;
      if (event.type === "activity.logged" && String(event.payload.action ?? "").startsWith("recent_tasks.")) {
        // Recents receipts are personal: only the owner's connections receive
        // them, with no details, so the owner's other clients refetch the list.
        const details = event.payload.details && typeof event.payload.details === "object" && !Array.isArray(event.payload.details)
          ? event.payload.details as Record<string, unknown> : {};
        const viewerId = context!.actor.type === "board" ? context!.actor.userId : null;
        if (!viewerId || details.userId !== viewerId) return null;
        return { ...event, payload: {
          action: event.payload.action, entityType: event.payload.entityType, entityId: event.payload.entityId,
        } };
      }
      if (context!.actor.source === "local_implicit") {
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
            ...await recentSubtaskParents(db, context!.actor, event.companyId, event.payload, reads) } };
        }
        if (event.type === "heartbeat.run.status" || event.type === "heartbeat.run.queued") {
          return { ...event, payload: { ...event.payload,
            ...await recentSubtaskParents(db, context!.actor, event.companyId, event.payload, reads) } };
        }
        return event;
      }
      const principalActive = await eventRead(reads, event, viewer, "principal", async () => {
        if (useSessionReads) return canReadCompany(event.companyId);
        if (context!.apiKeyId) {
          const active = await db.select({ id: agentApiKeys.id }).from(agentApiKeys)
            .where(and(eq(agentApiKeys.id, context!.apiKeyId), isNull(agentApiKeys.revokedAt))).limit(1);
          return active.length > 0;
        }
        const membership = await db.select({ id: companyMemberships.id }).from(companyMemberships)
          .where(and(eq(companyMemberships.companyId, context!.companyId), eq(companyMemberships.principalType, "user"),
            eq(companyMemberships.principalId, context!.actorId), eq(companyMemberships.status, "active"))).limit(1);
        const admin = context!.actor.source !== "cloud_tenant" && await db.select({ id: instanceUserRoles.id }).from(instanceUserRoles)
          .where(and(eq(instanceUserRoles.userId, context!.actorId), eq(instanceUserRoles.role, "instance_admin"))).limit(1).then(rows => rows.length > 0);
        return membership.length > 0 || admin;
      });
      if (!principalActive) return null;
      const payload = event.payload;
      const issueId = typeof payload.issueId === "string" ? payload.issueId
        : payload.entityType === "issue" && typeof payload.entityId === "string" ? payload.entityId : null;
      const runId = typeof payload.runId === "string" ? payload.runId
        : payload.entityType === "heartbeat_run" && typeof payload.entityId === "string" ? payload.entityId : null;
      if (!useSessionReads && (event.type === "heartbeat.run.event" || event.type === "heartbeat.run.log" || event.type === "heartbeat.run.tool_progress")) {
        const allowed = await eventRead(reads, event, viewer, "transcript-scope", () => canReadCompany(event.companyId));
        if (!allowed) return null;
      }
      const readBindings: Parameters<typeof getHeartbeatRunReadDecisions>[3][number][] = [];
      let navigationTask: { id: string; parentId: string | null } | undefined;
      if (issueId) {
        readBindings.push({ companyId: event.companyId, scopeKind: "issue", issueId });
      }
      if (runId) {
        const run = await eventRead(reads, event, null, `run:${runId}`, async () => (await db.select({
          companyId: heartbeatRuns.companyId,
          scopeKind: heartbeatRuns.scopeKind,
          issueId: heartbeatRuns.issueId,
          // Reuse this narrow binding for navigation hints after authorization.
          parentId: issues.parentId,
        }).from(heartbeatRuns).leftJoin(issues, and(eq(issues.id, heartbeatRuns.issueId), eq(issues.companyId, heartbeatRuns.companyId)))
          .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, event.companyId))))[0]);
        if (!run) return null;
        readBindings.push(run);
        if (run.issueId) navigationTask = { id: run.issueId, parentId: run.parentId };
      }
      if (!(await eventRead(reads, event, viewer, `read:${issueId ?? ""}:${runId ?? ""}`, async () =>
        (await getHeartbeatRunReadDecisions(db, access, context!.actor, readBindings,
          useSessionReads ? { verifiedCompanyScopeReadId: event.companyId } : undefined)).every(Boolean)))) return null;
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
          ? { ...event, payload: { ...event.payload, ...await recentSubtaskParents(db, context!.actor, event.companyId, payload, reads, navigationTask) } }
          : event;
      }
      if (event.type === "agent.session.goal.changed") return issueId ? event : null;
      if (event.type === "activity.logged") return { ...event, payload: {
        action: payload.action, entityType: payload.entityType, entityId: payload.entityId,
        // A handoff can attach the first case to a task. Its already-authorized
        // task identity lets an empty cases panel refresh without exposing content.
        ...(payload.entityType === "case" && String(payload.action).startsWith("case.handoff_") && issueId ? { issueId } : {}),
        // A closed boolean derived from details, so task pickers can tell a
        // created, deleted, hidden or renamed task from routine progress.
        ...(payload.entityType === "issue"
          ? { taskIdentityChanged: issueActivityChangesTaskIdentity(payload.action, payload.details) }
          : {}),
        ...(issueId ? await readActivityIdentity(event) : {}),
        ...await recentSubtaskParents(db, context!.actor, event.companyId, payload, reads),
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
    const delivery = createLiveEventDelivery({ socket, authorize: async (event, reads) => {
      authorizingSince = Date.now();
      const visible = await visibleEvent(event, reads);
      if (!visible || visible.type !== "heartbeat.run.event") return visible;
      const payload = visible.payload.payload;
      if (!payload || typeof payload !== "object" || Array.isArray(payload) || !("prpEvent" in payload)) return visible;
      return redactRunEvent(visible, reads);
    },
      decorate: async visible => {
        let toastEligible = false;
        try {
          toastEligible = await taskToastEligible(db, visible,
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

    const onRawSocketError = (err: Error) => {
      logger.warn({ err, path: req.url }, "live websocket upgrade socket error");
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

    // Upgrade admission precedes this async authentication. An idle hold or
    // socket close must not make its accepted database writes disappear.
    void trackIdleWork(authorizeUpgrade(db, req, companyId, url, {
      deploymentMode: opts.deploymentMode,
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
        logger.error({ err, path: req.url }, "failed websocket upgrade authorization");
        rejectUpgrade(socket, "500 Internal Server Error", "upgrade failed");
      }));
  });

  return wss;
}
