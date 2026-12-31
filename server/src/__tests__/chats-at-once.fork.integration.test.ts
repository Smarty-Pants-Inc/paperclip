import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, dedicatedDbConnectionStats, issueComments, issues, withDedicatedDbConnection } from "@paperclipai/db";
import { postgresErrorCode } from "../services/transient-lock-contention.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deliverConversationComments } from "../services/agent-conversations.js";

// Fork: a chat message asks for the start of a run while a lock keeps the chat's messages in order. If that lock holds a
// connection of the pool that the start needs, as many chats at once as the pool has connections stand still for good.
const support = await getEmbeddedPostgresTestSupport();
const POOL = 3;

describe.skipIf(!support.supported)("chats that get a message at the same time", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let outside: ReturnType<typeof createDb>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-chats-at-once-");
    outside = createDb(database.connectionString, { maxConnections: 2 });
    db = createDb(database.connectionString, { maxConnections: POOL, applicationName: "chats-at-once" });
  }, 90_000);
  afterAll(async () => {
    await outside.execute(sql`select pg_terminate_backend(pid) from pg_stat_activity
      where application_name = 'chats-at-once' and state = 'idle in transaction'`);
    await db?.$client.end({ timeout: 1 });
    await outside?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function chatWithMessage() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const issuePrefix = `C${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;
    await outside.insert(companies).values({ id: companyId, name: "Made up", issuePrefix, requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: "made-up-person" });
    await outside.insert(agents).values({ id: agentId, companyId, name: "Made up", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const [issue] = await outside.insert(issues).values({ id: issueId, companyId, title: "Made up chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "made-up-person", conversationState: "active",
      issueNumber: 1, identifier: `${issuePrefix}-1` }).returning();
    await outside.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "made-up-person", body: "Hello",
      clientRequestId: randomUUID() });
    return issue!;
  }

  it("keeps the chat lock and starts each run on the open pool when PostgreSQL refuses every new connection", async () => {
    const chats = [await chatWithMessage(), await chatWithMessage()];
    // Fill only this disposable login's slots, never the test server's. Each wake needs the other slot.
    const url = new URL(database.connectionString);
    const role = `chat_${randomUUID().replaceAll("-", "")}`;
    const password = randomUUID();
    url.username = role;
    url.password = password;
    await outside.execute(sql.raw(`create role ${role} login password '${password}' connection limit 2`));
    const limited = createDb(url.toString(), { maxConnections: 2 });
    try {
      await outside.execute(sql.raw(`grant usage on schema public to ${role}`));
      await outside.execute(sql.raw(`grant select on all tables in schema public to ${role}`));
      const first = await limited.$client.reserve();
      try {
        await first`select 1`;
        await limited.execute(sql`select 1`);
      } finally { first.release(); }
      const refusal = await withDedicatedDbConnection(limited, conn => conn.transaction(async () => true))
        .then(() => null, postgresErrorCode);
      expect(refusal).toBe("53300");

      const started: string[] = [];
      const sending = Promise.all(chats.map(chat => deliverConversationComments(limited, chat, async (agentId, wake) => {
        // Let both dedicated attempts finish before the first wake asks for a pool connection.
        await expect.poll(() => dedicatedDbConnectionStats(limited)?.inUse, { timeout: 3_000 }).toBe(0);
        const [probe] = await outside.execute<{ free: boolean }>(sql`select pg_try_advisory_xact_lock(
          hashtextextended(${"conversation-delivery:" + chat.id}, 0)) as free`);
        expect(probe?.free).toBe(false);
        expect(wake.idempotencyKey).toBe(`conversation-comment:${wake.payload.commentId}`);
        await limited.transaction(async tx => { await tx.select({ id: agents.id }).from(agents); });
        started.push(agentId);
      })));
      let done = false;
      sending.then(() => { done = true; }, () => { done = true; });
      await expect.poll(() => done, { timeout: 5_000 }).toBe(true);
      expect(await sending).toEqual(["delivered", "delivered"]);
      expect(started.sort()).toEqual(chats.map(chat => chat.assigneeAgentId).sort());
    } finally {
      await limited.$client.end({ timeout: 1 });
      await outside.execute(sql.raw(`drop owned by ${role}`));
      await outside.execute(sql.raw(`drop role ${role}`));
    }
  }, 20_000);

  it("does not replay a wake that itself reports too many connections", async () => {
    const chat = await chatWithMessage();
    const failure = Object.assign(new Error("wake lost its connection slot"), { code: "53300" });
    let attempts = 0;
    await expect(deliverConversationComments(db, chat, async () => {
      attempts++;
      throw failure;
    })).rejects.toBe(failure);
    expect(attempts).toBe(1);
  });

  it("starts a run for every chat when as many get a message as the pool has connections", async () => {
    const chats = [];
    for (let index = 0; index < POOL; index++) chats.push(await chatWithMessage());
    // A stand-in for the start of a run: it needs a connection too. Each waits until all chats hold their lock.
    let asked = 0;
    let all!: () => void;
    const together = new Promise<void>(resolve => { all = resolve; });
    const started: string[] = [];
    const wake: Parameters<typeof deliverConversationComments>[2] = async (agentId) => {
      if (++asked === POOL) all();
      await together;
      await db.transaction(async tx => { await tx.select({ id: agents.id }).from(agents); });
      started.push(agentId);
    };
    let done = false;
    const sending = Promise.all(chats.map(chat => deliverConversationComments(db, chat, wake)));
    sending.then(() => { done = true; }, () => { done = true; });
    try { await expect.poll(() => done, { timeout: 20_000 }).toBe(true); }
    catch {
      const [{ n }] = await outside.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where application_name = 'chats-at-once' and state = 'idle in transaction'`);
      throw new Error(`The server stands still: ${n} of ${POOL} connections wait inside a transaction`);
    }
    expect(await sending).toEqual(chats.map(() => "delivered"));
    expect(started.sort()).toEqual(chats.map(chat => chat.assigneeAgentId).sort());
  }, 60_000);
});
