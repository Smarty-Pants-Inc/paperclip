// Fork suite: an answer that a person gives in a call. The call names only the person's id and no sign-in, so the answer ends what
// the earlier messages in that task's chat could do for the person. Through the server's own routes on a real database: the
// person starts the call on the task, and the call's tools come in as signed callbacks. Only Speko, the outside service that
// carries the call, is played.
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents,
  chatEndpoints,
  chatPublications,
  chatVoiceSessions,
  companyMemberships,
  companySecretBindings,
  issueComments,
  issues,
  issueThreadInteractions,
  toolApplications,
  toolConnections,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { voiceSessionRoutes, voiceWebhookRoutes } from "../routes/voice-sessions.js";
import { chatChannelService } from "../services/chat-channels.js";
import { heartbeatService } from "../services/heartbeat.js";
import { secretService } from "../services/secrets.js";
import type { SpekoToolEnvelope } from "../services/voice/speko-protocol.js";
import { voiceSessionStore } from "../services/voice/voice-session-store.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("an answer in a call and the chat's earlier messages (fork)", () => {
  const ctx = useEmbeddedPostgres("voice-answer-marks-");
  const masterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  beforeAll(() => { process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("base64"); });
  afterAll(() => {
    if (masterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = masterKey;
  });

  it("ends the marks of the person's messages when the person answers a question in a call", async () => {
    const { db } = ctx;
    const { companyId } = await seedCompanyWithBoardAccess(db, "VM");
    const [caller, endpointId, agentId, applicationId, connectionId, issueId, question] = Array.from({ length: 7 }, () => randomUUID()) as [
      string, string, string, string, string, string, string];
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: caller, status: "active", membershipRole: "member" });
    // The agent doesn't accept on-demand wakes: no background process outlives the test database.
    await db.insert(agents).values({ id: agentId, companyId, name: "Call agent", role: "operator", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Pick a color", assigneeAgentId: agentId, status: "in_progress" });
    await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: `chat:speko:${endpointId}`, name: "Calls", type: "chat", status: "active" });
    // The connection's credentials lie in the company's secrets, as the connection's set-up leaves them.
    const credentials = { apiKey: `key-${randomUUID()}`, agentId: "voice-agent", signingSecret: `whsec_${randomBytes(32).toString("base64")}` };
    const secrets = secretService(db);
    const credentialSecretRefs = [];
    for (const [key, value] of Object.entries(credentials)) {
      const secret = await secrets.create(companyId, { name: `chat.speko.${key}`, key: `CHAT_SPEKO_${key}`.toUpperCase(), provider: "local_encrypted",
        managedMode: "paperclip_managed", value });
      credentialSecretRefs.push({ secretId: secret.id, versionSelector: "latest" as const, configPath: `credentials.${key}`, required: true, label: key,
        projectionClass: "unclassified" as const });
    }
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Calls", uid: endpointId, connectionPurpose: "channel",
      transport: "voice", config: { provider: "speko" }, status: "active", enabled: true, credentialSecretRefs });
    await db.insert(companySecretBindings).values(credentialSecretRefs.map(ref => ({ companyId, secretId: ref.secretId, targetType: "tool_connection" as const,
      targetId: connectionId, configPath: ref.configPath, versionSelector: "latest", required: true, label: ref.label })));
    const publicId = randomUUID();
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "speko", publicId, assignedAgentId: agentId,
      status: "active", setup: { step: "complete", runtimeGeneration: 1 } as never });

    // Speko: it takes a new call and keeps the token that the call's tools carry.
    const providerSessionId = `call-${randomUUID()}`;
    let toolToken = "";
    const speko: typeof fetch = async (url, init) => {
      expect([String(url), init?.method, new Headers(init?.headers).get("authorization")])
        .toEqual(["https://api.speko.dev/v1/sessions", "POST", `Bearer ${credentials.apiKey}`]);
      toolToken = (JSON.parse(String(init!.body)) as { toolSecrets: { paperclip_session_token: string } }).toolSecrets.paperclip_session_token;
      return Response.json({ sessionId: providerSessionId, transportToken: "media-token", transportUrl: "wss://media.speko.example" });
    };
    const chatChannels = chatChannelService(db, { heartbeat: heartbeatService(db), publicBaseUrl: "https://paperclip.example", fetch: speko });
    const app = express();
    app.use(express.json({ verify: (req, _res, body) => { (req as unknown as { rawBody: Buffer }).rawBody = body; } }));
    app.use(voiceWebhookRoutes(db, chatChannels.voice));
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: caller, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "member", status: "active" }] };
      next();
    });
    app.use("/api", voiceSessionRoutes(db, chatChannels.voice));
    app.use(errorHandler);
    try {
      const started = await request(app).post(`/api/companies/${companyId}/voice-sessions`).send({ endpointId, issueId, idempotencyKey: randomUUID() });
      expect(started.status, started.text).toBe(201);
      expect(started.body.session).toMatchObject({ issueId, assignedAgentId: agentId, state: "connecting", callerAuthority: "member" });
      const tool = async (name: SpekoToolEnvelope["tool"], args: SpekoToolEnvelope["args"]) => {
        const toolId = randomUUID(), webhookId = `msg_${toolId}`, timestamp = String(Math.floor(Date.now() / 1000));
        const body = JSON.stringify({ session_id: providerSessionId, tool_call_id: toolId, idempotency_key: `${providerSessionId}:${toolId}`, tool: name, args });
        const signature = createHmac("sha256", Buffer.from(credentials.signingSecret.slice(6), "base64")).update(`${webhookId}.${timestamp}.${body}`).digest("base64");
        const res = await request(app).post(`/api/voice-webhooks/${publicId}/tools`).set({ "content-type": "application/json", authorization: `Bearer ${toolToken}`,
          "webhook-id": webhookId, "webhook-timestamp": timestamp, "webhook-signature": `v1,${signature}` }).send(body);
        expect(res.status, res.text).toBe(200);
        return res.body as unknown;
      };
      // The call's conversation on the task, as starting the call bound it.
      const [call] = await db.select({ issueId: chatVoiceSessions.issueId, conversationId: chatVoiceSessions.conversationId }).from(chatVoiceSessions)
        .where(eq(chatVoiceSessions.id, started.body.session.id));
      expect(call!.issueId).toBe(issueId);
      await db.insert(issueThreadInteractions).values({ id: question, companyId, issueId, kind: "ask_user_questions", createdByAgentId: agentId,
        addresseeUserId: caller, effectiveResolverPolicy: "human_only", payload: { version: 1, questions: [{ id: "color", prompt: "Which color?",
          selectionMode: "single", required: true, allowOther: false, options: [{ id: "cobalt", label: "Cobalt" }] }] } });
      const [publication] = await db.insert(chatPublications).values({ companyId, endpointId, conversationId: call!.conversationId, issueId, idempotencyKey: randomUUID(),
        state: "published", publishedAt: new Date(), payload: { text: "Which color?", interactionId: question, progressState: "waiting_for_input" } }).returning();
      await voiceSessionStore(db, { allowLocalBoard: false }).enqueuePublication(companyId, publication!.id);
      const [said] = await db.insert(issueComments).values({ companyId, issueId, body: "Which colors are there?", authorUserId: caller, authorType: "user",
        senderCredential: "session" }).returning();
      const mark = async () => (await db.select({ mark: issueComments.senderCredential }).from(issueComments).where(eq(issueComments.id, said!.id)))[0]!.mark;

      expect(await tool("get_updates", { cursor: 0 })).toMatchObject({ updates: [{ question: { interactionId: question } }] });
      expect(await mark()).toBe("session");
      expect(await tool("answer_question", { interactionId: question, answers: [{ questionId: "color", optionIds: ["cobalt"] }] })).toMatchObject({ status: "answered" });
      expect(await mark()).toBe("session:changed");
    } finally {
      await chatChannels.shutdown();
    }
  }, 60_000);
});
