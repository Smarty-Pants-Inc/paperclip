import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb } from "@paperclipai/db";
import { emailSendSchema } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { emailRoutes } from "../routes/email.js";
import { emailChannelService, type EmailChannelService } from "../services/email-channels.js";
import { issueService } from "../services/issues.js";

const support = await getEmbeddedPostgresTestSupport();

// Fork. A caller that got no answer sends the same mail again with the same key. The server may have been updated in between: the mail that
// the earlier version accepted is still the same mail. Real PostgreSQL, route and service; only AgentMail is a stand-in.
describe.skipIf(!support.supported)("a mail that is sent again with the same key after an update", () => {
  const PERSON = "mail-person", folder = mkdtempSync(join(tmpdir(), "mail-repeat-"));
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let service: EmailChannelService | undefined;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(folder, "master.key"));
    database = await startEmbeddedPostgresTestDatabase("paperclip-mail-repeat-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@example.test", emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => {
    await service?.shutdown();
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    vi.unstubAllEnvs();
    rmSync(folder, { recursive: true, force: true });
  });

  async function inbox() {
    const companyId = randomUUID(), agentId = randomUUID(), endpointId = randomUUID(), address = `${endpointId}@agentmail.to`;
    await db.insert(companies).values({ id: companyId, name: "Mail", issuePrefix: `M${companyId.slice(0, 7).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Mail agent", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const sent: string[] = [], messages = new Map<string, unknown>();
    const agentmail = vi.fn(async (url: unknown, init: { method?: string; body: string; headers: Record<string, string> }) => {
      const path = decodeURIComponent(new URL(String(url)).pathname);
      const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
      if (path === "/v0/auth/me") return json({ scope_type: "inbox", organization_id: "organization", inbox_id: address });
      if (path === `/v0/inboxes/${address}`) return json({ inbox_id: address });
      if (path.endsWith("/webhooks")) return json({ webhook_id: "webhook", secret: `whsec_${Buffer.from("test-webhook-secret").toString("base64")}` });
      if (init.method === "POST" && path.endsWith("/messages/send")) {
        const key = init.headers["Idempotency-Key"]!, body = JSON.parse(init.body);
        sent.push(key);
        messages.set(`sent-${key}`, { inbox_id: address, message_id: `sent-${key}`, thread_id: `thread-${key}`, from: address, to: body.to, subject: body.subject,
          text: body.text, headers: body.headers, timestamp: new Date().toISOString(), labels: ["sent"] });
        return json({ message_id: `sent-${key}`, thread_id: `thread-${key}` });
      }
      if (path.includes("/threads/")) return json({ messages: [...messages.values()] });
      if (path.endsWith("/messages")) return json({ messages: [] });
      const message = messages.get(path.split("/messages/")[1] ?? "");
      return json(message ?? {}, message ? 200 : 404);
    });
    service = emailChannelService(db, { heartbeat: { wakeup: vi.fn().mockResolvedValue(null) }, fetch: agentmail as unknown as typeof fetch, publicBaseUrl: "https://paperclip.example.test" });
    await service.setup(companyId, { assignedAgentId: agentId, apiKey: "test-key", inboxId: address, receiveMode: "webhook", idempotencyKey: endpointId }, { userId: PERSON, requester: null });
    const parent = await issueService(db).create(companyId, { title: "Parent", status: "todo", assigneeAgentId: agentId });
    const mail = () => emailSendSchema.parse({ endpointId, parentIssueId: parent.id, to: ["recipient@example.test"], subject: "Hello", text: "Please answer.", idempotencyKey: randomUUID() });
    return { companyId, service, sent, mail };
  }

  it.each([
    ["a member who is no server administrator", { source: "session", isInstanceAdmin: false }],
    ["a limited board key", { source: "board_key", isInstanceAdmin: false, ignoreInstanceAdmin: true }],
  ] as const)("is answered as the mail that was accepted before, and goes out once: %s", async (_who, now) => {
    const { companyId, service, sent, mail } = await inbox();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", userId: PERSON, companyIds: [companyId], ...now } as Express.Request["actor"]; next(); });
    app.use("/api", emailRoutes(db, service));
    app.use(errorHandler);
    const send = (body: object) => request(app).post(`/api/companies/${companyId}/email/send`).send(body);
    // All that the earlier version's route said of a person, whatever their rights on the server.
    const before = { userId: PERSON, localImplicit: false };

    const mine = mail(), accepted = await service.queueSend(companyId, mine, before);
    await service.tick();
    expect(sent).toEqual([mine.idempotencyKey]);
    const again = await send(mine);
    expect([again.status, again.body.id, again.body.issueId], JSON.stringify(again.body)).toEqual([202, accepted.id, accepted.issueId]);
    expect((await send({ ...mine, text: "Something else." })).status, "another mail with the same key").toBe(409);

    // The other way round, while a server of the earlier version still runs beside this one.
    const next = mail(), taken = await send(next);
    expect(taken.status, JSON.stringify(taken.body)).toBe(202);
    expect((await service.queueSend(companyId, next, before)).id).toBe(taken.body.id);
    await service.tick();
    await service.tick();
    expect(sent).toEqual([mine.idempotencyKey, next.idempotencyKey]);
  }, 60_000);
});
