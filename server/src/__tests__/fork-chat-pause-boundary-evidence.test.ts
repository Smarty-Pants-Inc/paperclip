// test-budget:allow-standalone-db: fork-only; the upstream chat-pause suite must stay unchanged
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";

// Every run a chat creates now carries the chat session generation it was created in (stamped under the issue lock, so a held
// answer can be fenced by session). That is direct evidence for a Pause before the run started: a run of the chat's current
// generation is handed back whether or not the chat's boundary comment can be read. The upstream case with an unreadable boundary
// assumed the run carried no generation, so it fails by design; this file keeps both halves of the rule: a run that carries no
// generation (a run created before the stamp existed) still needs the boundary comment to show the session is not newer.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a chat paused before its first message's run started: the evidence for its session", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("chat-pause-queued-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [chat] = await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId }).returning();
    // ORIGINAL through the chat route's own delivery: the agent is idle, so its run is admitted and stays queued.
    const [original] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "reply with ORIGINAL", clientRequestId: randomUUID() }).returning();
    expect(await deliverConversationComments(db, chat!, heartbeat.wakeup)).toBe("delivered");
    return { companyId, agentId, issueId, userId, chat: chat!, originalId: original!.id };
  }
  type Chat = Awaited<ReturnType<typeof seed>>;

  /** The Pause route: the agent becomes paused, then the route's own stop of its runs. */
  async function pause(f: Chat) {
    await db.update(agents).set({ status: "paused", pausedAt: new Date() }).where(eq(agents.id, f.agentId));
    await heartbeat.cancelActiveForAgent(f.agentId);
  }

  const handbacks = async (f: Chat) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
    sql`${agentWakeupRequests.idempotencyKey} like 'continuous-unanswered:%'`));

  it("hands ORIGINAL back after a Pause when its run carries the chat's current session generation, though the boundary comment cannot be read", async () => {
    const f = await seed();
    const [run] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    expect((run!.context as { conversationSessionGeneration?: unknown }).conversationSessionGeneration).toBe(0);
    await db.update(issues).set({ conversationBoundaryCommentId: randomUUID() }).where(eq(issues.id, f.issueId));
    await pause(f);
    expect(await handbacks(f)).toHaveLength(1);
  }, 60_000);

  it("does not hand ORIGINAL back when its run carries no session generation and the boundary comment cannot be read", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'conversationSessionGeneration'` })
      .where(eq(heartbeatRuns.companyId, f.companyId));
    await db.update(issues).set({ conversationBoundaryCommentId: randomUUID() }).where(eq(issues.id, f.issueId));
    await pause(f);
    expect(await handbacks(f)).toEqual([]);
  }, 60_000);

  it("does not hand ORIGINAL back when the chat's session generation moved on after its run was created", async () => {
    const f = await seed();
    await db.update(issues).set({ conversationSessionGeneration: 1, conversationBoundaryCommentId: randomUUID() }).where(eq(issues.id, f.issueId));
    await pause(f);
    expect(await handbacks(f)).toEqual([]);
  }, 60_000);
});
