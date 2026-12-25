import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issueComments, issues } from "@paperclipai/db";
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
