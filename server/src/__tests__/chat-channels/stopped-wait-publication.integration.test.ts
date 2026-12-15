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
 * A run a person stopped while it waited for its owner is ended by Paperclip, not by the agent. Nothing is told to the outside until the half-hour
 * wait that the upgraded GitHub response keeps has passed, on every connection that publishes automatically (a legacy GitHub connection posts or
 * edits what is staged here, directly). Staging is provider-agnostic, so the case runs on the harness's Discord connection.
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

  it("tells the outside nothing while the wait lasts, and tells it once the wait has passed", async () => {
    const c = await connectedConversation();
    const runId = await endedRun(c, { personStop: { requestedAt: new Date().toISOString() }, stoppedWhileWaitingForOwner: new Date().toISOString() });
    await enqueueChatRunMilestones(db);
    await c.service.processPendingPublications(1_000);
    expect(await publications(runId, c.endpoint.id)).toHaveLength(0);
    expect(c.runtime.endpoints.get(c.endpoint.id)!.posts.filter(post => post.text.includes("stopped before completing"))).toHaveLength(0);

    // The wait ends: the run was last updated more than half an hour ago.
    await db.update(heartbeatRuns).set({ updatedAt: sql`now() - interval '31 minutes'` }).where(eq(heartbeatRuns.id, runId));
    await enqueueChatRunMilestones(db);
    await c.service.processPendingPublications(1_000);
    expect(await publications(runId, c.endpoint.id)).toHaveLength(1);
  }, 120_000);

  it("a run a person stopped in the ordinary way is still told at once (unchanged)", async () => {
    const c = await connectedConversation();
    const runId = await endedRun(c, { personStop: { requestedAt: new Date().toISOString() } });
    await enqueueChatRunMilestones(db);
    expect(await publications(runId, c.endpoint.id)).toHaveLength(1);
  }, 120_000);
});
