import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { authUsers, chatExternalPrincipals, chatPublications, companyMemberships, heartbeatRuns, issueThreadInteractions } from "@paperclipai/db";
import { issueThreadInteractionService } from "../../services/issue-thread-interactions.js";
import { telegramChatSdkCallbackData } from "../../services/chat-interaction-publications.js";
import { createRunSecretRedactionRegistry } from "../../services/run-secret-redaction.js";
import { type TestDb, describeEmbeddedPostgres, FakeChatSdkRuntime, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";

const VALUE = "synthetic-granted-secret-7c2e";

// An agent's question is masked with its run's registered values. When a person answers it with a button, the card is
// edited to its answered form: that edit holds none of the values either, and the answer keeps the selected option id.
describeEmbeddedPostgres("chat channels: a Telegram card answered by button, masked by the run's registry", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const { seedCompany, configuredTelegramEndpoint, deliverMessage, qualifySetupRoundTrip, readChatConversationsByEndpointId } = h;

  let chats = 0;
  async function linkedTelegramChat() {
    const fixture = await seedCompany();
    const { callbacks, endpoint, service } = await configuredTelegramEndpoint(fixture);
    const externalUserId = String(771_239_900 + ++chats);
    const channel = makeThread({ channelId: externalUserId, id: `telegram:${externalUserId}`, isDM: true, name: "Answer DM" });
    await deliverMessage({ callbacks, endpointId: endpoint.id, provider: "telegram", thread: channel.thread,
      message: makeMessage({ id: `tg-answer-mask-${externalUserId}`, text: "Help me choose", userId: externalUserId }), trigger: "direct_message" });
    await qualifySetupRoundTrip(service, endpoint.id);
    await service.test(endpoint.id);
    const [conversation] = await readChatConversationsByEndpointId(endpoint.id);

    // The person who answers: a linked board member.
    const linkedUserId = `telegram-answer-mask-${randomUUID()}`;
    await db.insert(authUsers).values({ id: linkedUserId, name: "Answer User", email: `${linkedUserId}@example.com`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: fixture.companyId, principalType: "user", principalId: linkedUserId,
      status: "active", membershipRole: "operator" });
    const [principal] = await db.select().from(chatExternalPrincipals).where(eq(chatExternalPrincipals.externalId, externalUserId));
    const intent = await service.createLinkIntent(endpoint.id, principal!.id, 1_800);
    await service.confirmIdentityLink(new URL(intent.confirmationUrl).searchParams.get("token")!, linkedUserId);

    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: fixture.companyId, agentId: fixture.assignedAgentId, status: "running",
      contextSnapshot: { issueId: conversation.issueId } });
    await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, VALUE);
    const press = async (actionId: string, messageId: string) => callbacks.onAction!({
      endpointId: endpoint.id, provider: "telegram" as const,
      event: { actionId, adapter: {} as never, messageId, openModal: async () => undefined,
        raw: { id: `callback-${randomUUID()}`, data: telegramChatSdkCallbackData(actionId),
          from: { id: Number(externalUserId), first_name: "Answer User" } },
        thread: channel.thread, threadId: channel.thread.id,
        user: { userId: externalUserId, userName: "answer-user", fullName: "Answer User", isBot: false, isMe: false, isSystem: false },
        value: undefined },
    });
    const published = async (interactionId: string, prefix: string) => {
      await service.processPendingPublications(1_000);
      let row: typeof chatPublications.$inferSelect | undefined;
      await vi.waitFor(async () => {
        row = (await db.select().from(chatPublications).where(eq(chatPublications.endpointId, endpoint.id)))
          .find(candidate => candidate.payload.interactionId === interactionId && candidate.idempotencyKey.startsWith(prefix));
        expect(row).toMatchObject({ state: "published", providerMessageId: expect.any(String) });
      });
      return row!;
    };
    const edits = (messageId: string) => ((service.runtime as unknown as FakeChatSdkRuntime).endpoints.get(endpoint.id)?.edits ?? [])
      .filter(edit => edit.messageId === messageId);
    return { fixture, conversation, runId, press, published, edits };
  }

  it("edits the answered card with no registered value and keeps the selected option", async () => {
    const { fixture, conversation, runId, press, published, edits } = await linkedTelegramChat();
    // The agent's run read a secret (registered for the run), then asked a question that repeats it.
    const interaction = await issueThreadInteractionService(db).create(
      { id: conversation.issueId, companyId: fixture.companyId },
      { kind: "ask_user_questions", continuationPolicy: "wake_assignee", title: "Pick a key", sourceRunId: runId,
        payload: { version: 1, title: "Pick a key", questions: [{ id: "key", prompt: `Which key, ${VALUE} or the old one?`,
          selectionMode: "single", required: true, allowOther: false,
          options: [{ id: "new", label: `Use ${VALUE}` }, { id: "old", label: "Keep the old one" }] }] } },
      { agentId: fixture.assignedAgentId, runId },
    );
    expect(interaction.sourceRunId).toBe(runId);
    const card = await published(interaction.id, "interaction:");
    expect(JSON.stringify(card.payload)).not.toContain(VALUE);
    const button = card.payload.card?.actions?.find(action => action.type === "callback" && action.label === "Use ***REDACTED***");
    if (!button || button.type !== "callback") throw new Error("the masked option's button was not projected");

    // The person presses the button.
    await press(button.actionId, card.providerMessageId!);
    const [answered] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction.id));
    expect(answered).toMatchObject({ status: "answered", result: { answers: [{ questionId: "key", optionIds: ["new"] }] } });

    // The answered card, as stored and as the provider's edited message.
    const resolution = await published(interaction.id, "interaction-resolution:");
    expect(JSON.stringify(resolution.payload)).not.toContain(VALUE);
    expect(resolution.payload.card?.body).toBe("Answered: Use ***REDACTED***.");
    const edited = edits(card.providerMessageId!);
    expect(edited.length).toBeGreaterThan(0);
    for (const edit of edited) expect(edit.text).not.toContain(VALUE);
    expect(edited.at(-1)!.text).toContain("***REDACTED***");
  }, 60_000);

  // A confirmation pressed in the chat is settled by its resolution card, which repeats the agent's title.
  it("edits a confirmation accepted by button with no registered value", async () => {
    const { fixture, conversation, runId, press, published, edits } = await linkedTelegramChat();
    const interaction = await issueThreadInteractionService(db).create(
      { id: conversation.issueId, companyId: fixture.companyId },
      { kind: "request_confirmation", continuationPolicy: "wake_assignee", title: `Rotate ${VALUE}?`, sourceRunId: runId,
        payload: { version: 1, prompt: `Rotate ${VALUE} now?` } },
      { agentId: fixture.assignedAgentId, runId },
    );
    const card = await published(interaction.id, "interaction:");
    expect(JSON.stringify(card.payload)).not.toContain(VALUE);
    const accept = card.payload.card?.actions?.find(action => action.type === "callback" && action.label === "Accept");
    if (!accept || accept.type !== "callback") throw new Error("the Accept button was not projected");
    await press(accept.actionId, card.providerMessageId!);
    const [accepted] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction.id));
    expect(accepted?.status).toBe("accepted");
    const resolution = await published(interaction.id, "interaction-resolution:");
    expect(JSON.stringify(resolution.payload)).not.toContain(VALUE);
    for (const edit of edits(card.providerMessageId!)) expect(edit.text).not.toContain(VALUE);
  }, 60_000);
});
