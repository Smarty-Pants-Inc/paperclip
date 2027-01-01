import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals,
  chatIdentityLinks, chatMessageLinks, heartbeatRuns, issueComments, toolApplications, toolConnections, type Db } from "@paperclipai/db";
import { issueRoutes } from "../../routes/issues.js";
import { agentRoutes } from "../../routes/agents.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { credentialFingerprint } from "../../services/chat-channels/credential-fingerprint.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { issueService } from "../../services/issues.js";
import { createPluginEventBus } from "../../services/plugin-event-bus.js";
import { buildHostServices } from "../../services/plugin-host-services.js";
import { withPluginInteractionOrigin } from "../../services/plugin-interaction-context.js";

export function capWakeRoutes(db: Db, companyId: string, agentId: string, userId: string) {
  const heartbeat = heartbeatService(db);
  const pluginId = randomUUID();
  const plugin = buildHostServices(db, pluginId, "paperclip.gateway", createPluginEventBus(), undefined, { heartbeatRuntimeEnv: {} });
  const relay = async (issueId: string, body: string) => (await plugin.issues.createComment({ companyId, issueId, actorUserId: userId, body })).id;
  const peer = async () => {
    const [author] = await db.insert(agents).values({ companyId, name: `Peer ${agentId}`, status: "active", adapterType: "process" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: author!.id, status: "running", contextSnapshot: {} }).returning();
    return { companyId, agentId: author!.id, runId: run!.id };
  };
  const client = (origin?: Awaited<ReturnType<typeof peer>>) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = origin ? { type: "agent", source: "agent_jwt", ...origin } : { type: "board", source: "session", userId,
        companyIds: [companyId], isInstanceAdmin: false, memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use(errorHandler);
    return request(app);
  };
  const wakeByKey = async (taskKey: string, runId: string) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", source: "agent_jwt", companyId, agentId, runId, onBehalfOfUserId: userId,
        onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const reply = await request(app).post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand",
      reason: "request_followup", idempotencyKey: randomUUID(), payload: { taskKey } });
    expect(reply.status, JSON.stringify(reply.body)).toBe(202);
    return reply.body.id as string;
  };
  const boardRetry = async (issueId: string, observedRunId: string, idempotencyKey: string) => {
    const response = await client().post(`/api/issues/${issueId}/retry`).send({ observedRunId, idempotencyKey });
    expect(response.status, JSON.stringify(response.body)).toBe(202);
    expect(response.body).toMatchObject({ accepted: true, requestId: expect.any(String) });
    return response.body.requestId as string;
  };
  const boardInput = async (issueId: string, method: string) => {
    const body = `Continue with the ${method} request.`;
    if (method === "POST") return post(issueId, body);
    const response = await client().patch(`/api/issues/${issueId}`).send({ comment: body });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const [comment] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, body)));
    return comment!.id;
  };
  const post = async (issueId: string, body: string, origin?: Awaited<ReturnType<typeof peer>>) => {
    const response = await client(origin).post(`/api/issues/${issueId}/comments`).send({ body });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    return response.body.id as string;
  };

  // Hold the finalizer at insertion of its status decision, with the task
  // locked. The POST sees no committed retry and waits at its comment write.
  async function boardRace(issueId: string, commit: () => Promise<void>) {
    const key = `cap_${issueId.replaceAll("-", "")}`;
    let posted: Promise<string> | undefined;
    let finishing: Promise<void> | undefined;
    await db.execute(sql.raw(`create function ${key}() returns trigger language plpgsql as $$begin
      perform pg_advisory_xact_lock(hashtextextended('${key}', 0)); return NEW; end $$`));
    try {
      await db.execute(sql.raw(`create trigger ${key} before insert on status_decisions for each row
        when (NEW.issue_id = '${issueId}') execute function ${key}()`));
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
        finishing = commit();
        let writer = 0;
        await expect.poll(async () => {
          const [row] = await tx.execute<{ pid: number }>(sql`select pending.pid from pg_locks pending join pg_locks holder
            using (locktype, database, classid, objid, objsubid) where holder.pid = pg_backend_pid() and holder.granted
            and not pending.granted and pending.locktype = 'advisory'`);
          writer = row?.pid ?? 0;
          return writer;
        }, { timeout: 10_000 }).toBeGreaterThan(0);
        posted = post(issueId, "Please include the checklist.");
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted and ${writer} = any(pg_blocking_pids(pid))`)).length, { timeout: 10_000 }).toBeGreaterThan(0);
      });
      await finishing;
      return await posted!;
    } finally {
      await db.execute(sql.raw(`drop trigger if exists ${key} on status_decisions`));
      await db.execute(sql.raw(`drop function if exists ${key}()`));
    }
  }

  async function agentComment(issueId: string, viaPlugin: boolean) {
    const author = await peer();
    const body = "Please include the checklist.";
    if (!viaPlugin) return post(issueId, body, author);
    const prior = process.env.PAPERCLIP_CONVERSATION_INPUT_PLUGIN_IDS;
    try {
      process.env.PAPERCLIP_CONVERSATION_INPUT_PLUGIN_IDS = pluginId;
      const comment = await withPluginInteractionOrigin(author, () => plugin.issues.createComment({ companyId, issueId, actorUserId: userId, body }));
      expect(comment).toMatchObject({ authorUserId: null, authorAgentId: author.agentId, createdByRunId: author.runId });
      return comment.id;
    } finally {
      if (prior === undefined) delete process.env.PAPERCLIP_CONVERSATION_INPUT_PLUGIN_IDS;
      else process.env.PAPERCLIP_CONVERSATION_INPUT_PLUGIN_IDS = prior;
    }
  }

  let chat: ReturnType<typeof chatChannelService> | undefined;
  async function channel(issueId: string, mail: boolean) {
    const provider = mail ? "agentmail" : "telegram";
    const [app] = await db.insert(toolApplications).values({ companyId, name: agentId, type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id, uid: randomUUID(),
      name: provider, transport: "rest_api", enabled: true, status: "active" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider, publicId: randomUUID(),
      providerAccountId: agentId, status: "active", assignedAgentId: agentId, allowDirectMessages: true,
      ...(mail ? { externalExecutionPolicy: "agent" as const, publicationMode: "explicit" as const } : {}) }).returning();
    const endpointId = endpoint!.id;
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider, providerAccountId: agentId,
      externalId: "42", kind: "user" }).returning();
    const principalId = principal!.id;
    if (!mail) await db.insert(chatIdentityLinks).values({ companyId, endpointId, principalId, paperclipUserId: userId, status: "linked" });
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId, issueId, externalConversationId: "42",
      externalThreadId: "42", externalLabel: provider, isDirectMessage: true, state: "active" }).returning();
    const conversationId = conversation!.id;
    const commentId = (await issueService(db).addComment(issueId, "The channel request", mail ? {} : { userId },
      { authorType: mail ? "system" : "user" })).id;
    const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId, conversationId, principalId,
      providerEventId: randomUUID(), deduplicationKey: randomUUID(), eventKind: "message", state: "processed", processedAt: new Date(),
      normalizedEvent: { runtimeContext: { generation: 0, credentialFingerprint: credentialFingerprint([]) },
        conversation: { externalThreadId: "42" }, message: { id: "1" } } }).returning();
    const deliveryId = delivery!.id;
    await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, deliveryId, commentId, providerMessageId: "1", direction: "inbound" });
    if (mail) {
      // The accepted AgentMail delivery enters heartbeat at email-channels.ts:1519. No provider transport in this test.
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "callback", reason: "email_received",
        idempotencyKey: `email:${deliveryId}`, requestedByActorType: "system", requestedByActorId: "agentmail",
        payload: { issueId, commentId }, contextSnapshot: { issueId, wakeCommentId: commentId, emailEndpointId: endpointId },
        issueStateGuard: { statuses: ["todo", "in_progress", "blocked", "in_review"], assigneeAgentId: agentId }, allowRunCoalescing: false });
    } else {
      await db.insert(chatActions).values({ companyId, endpointId, conversationId, deliveryId, principalId, kind: "inbound_wakeup",
        providerActionId: `inbound_wakeup:${deliveryId}`, status: "issued", updatedAt: new Date(),
        payload: { version: 1, agentId, issueId, commentId, sessionGeneration: conversation!.sessionGeneration,
          requestedByActorType: "user", requestedByActorId: userId } });
      chat = chatChannelService(db, { heartbeat });
      await chat.processPendingDeliveries(1, deliveryId, false);
    }
    const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.idempotencyKey} like ${mail ? "email:%" : "chat-inbound:%"}`));
    expect(receipt).toMatchObject({ idempotencyKey: expect.stringMatching(mail ? /^email:/ : /^chat-inbound:/) });
    return { commentId, receipt: receipt! };
  }
  return { heartbeat, boardRace, boardInput, boardRetry, agentComment, relay, channel, wakeByKey, close: async () => chat?.shutdown() };
}
