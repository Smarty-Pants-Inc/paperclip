// Ours (fork-only): a person's explicit delivery choice for one chat message (Steer or Queue, chosen at Send) must
// survive the daily-limit deferral of that message. The deferral happens before the message's wake exists, and the
// recovery retry delivered it without the choice, so an explicit Steer arrived under the agent's default instead.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { deliverConversationComments, undeliveredConversationComments } from "../services/agent-conversations.js";
import { wakeCarriesExplicitSteer } from "../services/agent-chat-delivery.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { recoveryService } from "../services/recovery/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("explicit chat delivery through a daily-limit deferral", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("conversation-explicit-deferral-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A chat whose agent's reply (the run the message was sent into) is live, and whose daily limit is reached. */
  async function heldChat(intent?: { mode: "queue"; runId: string | null }) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Delivery", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { maxDailyRuns: 1 } } });
    const startedAt = new Date();
    const [live] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt }).returning();
    const [chat] = await db.insert(issues).values({ companyId, title: "Standing chat", status: "in_review",
      conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "waiting", assigneeAgentId: agentId }).returning();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: chat.id, authorUserId: "local-board",
      body: "Use the new numbers.", clientRequestId: randomUUID(),
      ...(intent ? { chatDeliveryIntent: { ...intent, runId: intent.runId ?? live.id, revision: randomUUID(), state: "pending" as const } } : {}),
    }).returning();
    // The limit resets: the live run's day is over for the counter, so the next delivery is admitted.
    const reset = () => db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 86_400_000) })
      .where(eq(heartbeatRuns.id, live.id));
    return { companyId, agentId, chat, comment, live, reset };
  }

  // Queue persistence only: these tests never start an agent or provider.
  const enqueue = () => vi.fn<Parameters<typeof recoveryService>[1]["enqueueWakeup"]>(async (agentId, options) => {
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    await db.insert(agentWakeupRequests).values({ companyId: agent.companyId, agentId,
      source: options?.source ?? "on_demand", status: "queued", idempotencyKey: options?.idempotencyKey,
      payload: options?.payload, requestedByActorType: options?.requestedByActorType,
      requestedByActorId: options?.requestedByActorId });
    return null;
  });
  const wakeFor = async (f: { companyId: string; comment: { id: string } }) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${f.comment.id}`))))[0];

  it("keeps a person's explicit Steer on the message's wake when the daily limit deferred it", async () => {
    const f = await heldChat();
    const send = enqueue();
    // The Send: the person chose Steer for the live reply, but the agent's daily limit holds the message.
    expect(await deliverConversationComments(db, f.chat, send, { explicitSteer: { commentId: f.comment.id, runId: f.live.id } }))
      .toBe("deferred");
    expect(send).not.toHaveBeenCalled();
    expect((await undeliveredConversationComments(db, f.companyId, f.chat.id)).map(row => row.id)).toEqual([f.comment.id]);
    await f.reset();
    // The recovery retry delivers the owed message.
    const retry = enqueue();
    await recoveryService(db, { enqueueWakeup: retry }).reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.chat.id });
    expect(retry).toHaveBeenCalledTimes(1);
    const wake = await wakeFor(f);
    expect({ delivered: Boolean(wake), steersTheLiveReply: wakeCarriesExplicitSteer(wake?.payload, f.live.id) })
      .toEqual({ delivered: true, steersTheLiveReply: true });
  });

  it("keeps a person's explicit Queue when the daily limit deferred the message", async () => {
    const f = await heldChat({ mode: "queue", runId: null });
    const send = enqueue();
    expect(await deliverConversationComments(db, f.chat, send)).toBe("deferred");
    await f.reset();
    const retry = enqueue();
    await recoveryService(db, { enqueueWakeup: retry }).reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.chat.id });
    expect(retry).toHaveBeenCalledTimes(1);
    const wake = await wakeFor(f);
    const [saved] = await db.select({ intent: issueComments.chatDeliveryIntent }).from(issueComments).where(eq(issueComments.id, f.comment.id));
    // The choice is the comment's own durable intent: still a pending Queue for the live reply, and no Steer on its wake.
    expect({ delivered: Boolean(wake), intent: saved?.intent, steers: wakeCarriesExplicitSteer(wake?.payload, f.live.id) })
      .toEqual({ delivered: true, intent: expect.objectContaining({ mode: "queue", runId: f.live.id, state: "pending" }), steers: false });
  });
});
