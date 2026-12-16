// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream chat-channel suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { chatPublications, heartbeatRuns } from "@paperclipai/db";
import type { Message } from "chat";
import { enqueueChatRunMilestones } from "../../services/chat-run-publications.js";
import { type TestDb, describeEmbeddedPostgres, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";

/**
 * A run a person stopped while it waited for its owner is ended by Paperclip, not by the agent. Outside, it is told exactly what an ordinary Stop is
 * told, at the same time, on every connection that publishes automatically (a legacy GitHub connection posts or edits what is staged here). Staging
 * is provider-agnostic, so the case runs on the harness's Discord connection.
 */
describeEmbeddedPostgres("chat channels: a stopped owner-wait run and automatic publication", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const { seedCompany, chatWakeContext, configuredDiscordEndpoint, deliverMessage } = h;

  async function connectedConversation() {
    const fixture = await seedCompany();
    const { callbacks, endpoint, runtime, service } = await configuredDiscordEndpoint(fixture);
    const guildId = "1457808928258658549", channelId = "333333333333333399", rootMessageId = "555555555555555699";
    const threadId = `discord:${guildId}:${channelId}:${rootMessageId}`;
    const thread = makeThread({ channelId, id: threadId, name: "discord-stopped-wait" });
    await deliverMessage({ callbacks, endpointId: endpoint.id, provider: "discord", thread: thread.thread,
      message: { ...makeMessage({ id: rootMessageId, text: "@maya please continue", mentioned: true, userId: "444444444444444499" }), threadId } as Message });
    const [conversation] = await service.listConversations(endpoint.id);
    if (!conversation) throw new Error("Expected a conversation");
    return { fixture, endpoint, runtime, service, conversation, rootMessageId };
  }

  async function endedRun(c: Awaited<ReturnType<typeof connectedConversation>>, resultJson: Record<string, unknown>) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: c.fixture.companyId, agentId: c.fixture.assignedAgentId, status: "cancelled",
      errorCode: "cancelled", resultJson, finishedAt: new Date(),
      contextSnapshot: await chatWakeContext({ endpointId: c.endpoint.id, issueId: c.conversation.issueId, provider: "discord", providerMessageId: c.rootMessageId }) });
    return runId;
  }
  const publications = (runId: string, endpointId: string) => db.select().from(chatPublications)
    .where(eq(chatPublications.idempotencyKey, `run:${runId}:failed:${endpointId}`));

  it("tells the outside exactly what an ordinary Stop tells it, at the same time", async () => {
    const c = await connectedConversation();
    const stopped = { personStop: { requestedAt: new Date().toISOString() } };
    const ordinary = await endedRun(c, stopped);
    const afterWait = await endedRun(c, { ...stopped, stoppedWhileWaitingForOwner: new Date().toISOString() });
    await enqueueChatRunMilestones(db);
    await c.service.processPendingPublications(1_000);
    const [a] = await publications(ordinary, c.endpoint.id), [b] = await publications(afterWait, c.endpoint.id);
    expect(a).toBeDefined();
    expect(b).toBeDefined();
    // The same words, and a stopped run's notice is not a failure notice.
    expect((b!.payload as { text: string }).text).toBe((a!.payload as { text: string }).text);
    expect((b!.payload as { text: string }).text).toContain("stopped before completing this turn");
  }, 120_000);

  // A person's Stop that meets a controller restart settles a FAILED run the same way: the outside hears the Stop's words, not a failure notice.
  it("a failed run a restart settled for a person's Stop is told with the Stop words", async () => {
    const c = await connectedConversation();
    const stopped = { personStop: { requestedAt: new Date().toISOString() } };
    const ordinary = await endedRun(c, stopped);
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: c.fixture.companyId, agentId: c.fixture.assignedAgentId, status: "failed",
      errorCode: "native_session_interrupted", resultJson: { ...stopped, stoppedWhileWaitingForOwner: new Date().toISOString() }, finishedAt: new Date(),
      contextSnapshot: await chatWakeContext({ endpointId: c.endpoint.id, issueId: c.conversation.issueId, provider: "discord", providerMessageId: c.rootMessageId }) });
    await enqueueChatRunMilestones(db);
    await c.service.processPendingPublications(1_000);
    const [a] = await publications(ordinary, c.endpoint.id), [b] = await publications(runId, c.endpoint.id);
    expect(b).toBeDefined();
    expect((b!.payload as { text: string }).text).toBe((a!.payload as { text: string }).text);
    expect((b!.payload as { text: string }).text).toContain("stopped before completing this turn");
  }, 120_000);

  it("a run a person stopped in the ordinary way is still told at once (unchanged)", async () => {
    const c = await connectedConversation();
    const runId = await endedRun(c, { personStop: { requestedAt: new Date().toISOString() } });
    await enqueueChatRunMilestones(db);
    expect(await publications(runId, c.endpoint.id)).toHaveLength(1);
  }, 120_000);
});
