import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  applyPendingMigrations,
  authUsers,
  chatConversations,
  companies,
  companyMemberships,
  createDb,
  emailSends,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { emailSendSchema } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { emailChannelService, type EmailChannelService } from "../services/email-channels.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { agentmailMessageSchema, type AgentmailMessage } from "../services/agentmail-api.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_EMAIL_TEST_DATABASE_URL");

// An agent's email holds none of its run's registered values. When they cannot be read, a new email is refused with a
// retryable error and nothing is queued; the same request sent again after recovery goes out once, masked. Fixture: the
// AgentMail pipeline suite's inbox (email-channels.integration.test.ts), reduced to a webhook inbox and its sends.
describe("an agent's email masked by its run's registry", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const folder = mkdtempSync(path.join(os.tmpdir(), "paperclip-email-mask-"));
  const previous = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const services: EmailChannelService[] = [];
  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(folder, "master.key");
    if (!externalTestDatabaseUrl) database = await startEmbeddedPostgresTestDatabase("paperclip-email-mask-");
    else await applyPendingMigrations(externalTestDatabaseUrl);
    db = createDb(externalTestDatabaseUrl ?? database!.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableChatConnectors: false });
    await db.insert(authUsers).values({ id: "email-mask-board", name: "Email Board", email: "mask-board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => {
    for (const service of services.splice(0)) await service.shutdown();
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (previous === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previous;
    rmSync(folder, { recursive: true, force: true });
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), endpointId = randomUUID();
    const address = `${endpointId}@agentmail.to`;
    await db.insert(companies).values({ id: companyId, name: "Email mask test", issuePrefix: `M${companyId.slice(0, 7).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalId: "email-mask-board", principalType: "user", status: "active",
      membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Email agent", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const messages = new Map<string, AgentmailMessage>();
    const sends: { key: string; body: { text?: string } }[] = [];
    const message = (id: string = randomUUID(), thread: string = randomUUID(), extra: Partial<AgentmailMessage> = {}) =>
      agentmailMessageSchema.parse({ inbox_id: address, message_id: id, thread_id: thread, from: "sender@example.test", to: [address],
        subject: "Same subject", text: "Hello", timestamp: new Date(Date.now() + 1000).toISOString(), labels: ["received"], ...extra });
    const fetcher = vi.fn(async (url: string | URL, init: RequestInit & { headers: Record<string, string> }) => {
      const pathname = decodeURIComponent(new URL(String(url)).pathname);
      const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
      if (pathname === "/v0/auth/me") return json({ scope_type: "inbox", organization_id: "organization", inbox_id: address });
      if (pathname === `/v0/inboxes/${address}`) return json({ inbox_id: address });
      if (pathname.endsWith("/webhooks")) {
        return json({ webhook_id: "owned-webhook", secret: `whsec_${Buffer.from("test-webhook-secret").toString("base64")}` });
      }
      if (init.method === "POST" && (pathname.endsWith("/messages/send") || pathname.endsWith("/reply"))) {
        const body = JSON.parse(String(init.body)), key = init.headers["Idempotency-Key"]!;
        sends.push({ key, body });
        const sent = message(`sent-${key}`, "outbound-thread", { from: address, labels: ["sent"], text: body.text, to: ["sender@example.test"] });
        messages.set(sent.message_id, sent);
        return json({ message_id: sent.message_id, thread_id: sent.thread_id });
      }
      if (pathname.includes("/threads/")) {
        return json({ messages: [...messages.values()].filter(item => item.thread_id === pathname.split("/threads/")[1]) });
      }
      if (pathname.endsWith("/messages")) return json({ messages: [...messages.values()].map(item => ({ message_id: item.message_id })) });
      if (pathname.includes("/messages/")) {
        const found = messages.get(pathname.split("/messages/")[1]!);
        return json(found ?? {}, found ? 200 : 404);
      }
      if (init.method === "DELETE") return new Response(null, { status: 204 });
      throw new Error(`Unexpected test request: ${pathname}`);
    }) as unknown as typeof fetch;
    const service = emailChannelService(db, { heartbeat: { wakeup: vi.fn().mockResolvedValue(null) }, fetch: fetcher,
      publicBaseUrl: "https://paperclip.example.test" });
    services.push(service);
    await service.setup(companyId, { assignedAgentId: agentId, apiKey: "test-key", inboxId: address, receiveMode: "webhook",
      idempotencyKey: endpointId }, { userId: "email-mask-board" });
    const receive = async (received: AgentmailMessage) => {
      messages.set(received.message_id, received);
      await service.admit(await service.getEndpoint(endpointId), { event_type: "message.received", message: received });
      await service.tick();
    };
    return { companyId, agentId, endpointId, service, messages, sends, message, receive };
  }

  it("refuses an agent's email while its run's secrets cannot be read, then sends it once masked", async () => {
    const value = "synthetic-granted-secret-e3a1";
    const f = await fixture();
    await f.receive(f.message());
    const [conversation] = await db.select().from(chatConversations).where(eq(chatConversations.companyId, f.companyId));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running", runtimeMode: "native",
      nativeIssueId: conversation!.issueId, contextSnapshot: { issueId: conversation!.issueId, paperclipSecretRedactions: [
        { fingerprintSha256: "0".repeat(64), material: { scheme: "unreadable" } }] } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, conversation!.issueId!));
    const request = emailSendSchema.parse({ endpointId: f.endpointId, conversationId: conversation!.id,
      replyToMessageId: [...f.messages.keys()][0], text: `The key is ${value}.`, idempotencyKey: randomUUID() });
    const actor = { agentId: f.agentId, runId };
    await expect(f.service.queueSend(f.companyId, request, actor)).rejects.toMatchObject({ status: 503,
      details: { code: "outbound_secrets_unreadable" } });
    expect(await db.select().from(emailSends).where(eq(emailSends.publicationId, request.idempotencyKey))).toEqual([]);
    await f.service.tick();
    expect(f.sends).toHaveLength(0);

    // Recovery: the run's values can be read again, the value among them.
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: conversation!.issueId } }).where(eq(heartbeatRuns.id, runId));
    await createRunSecretRedactionRegistry(db).register(f.companyId, runId, value);
    const queued = await f.service.queueSend(f.companyId, request, actor);
    expect(queued.outcome).toBe("queued");
    expect(await f.service.queueSend(f.companyId, request, actor)).toEqual(queued);
    await f.service.tick();
    await f.service.tick();
    expect(f.sends).toHaveLength(1);
    const sent = JSON.stringify(f.sends[0]!.body);
    expect(sent).not.toContain(value);
    expect(sent).toContain("The key is ***REDACTED***.");
  }, 60_000);
});
