import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { authUsers, chatActions, chatExternalPrincipals, chatPublications, companyMemberships, heartbeatRuns, issueThreadInteractions } from "@paperclipai/db";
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

  it("edits the answered card with no registered value and keeps the selected option", async () => {
    const fixture = await seedCompany();
    const { callbacks, endpoint, service } = await configuredTelegramEndpoint(fixture);
    const externalUserId = "771239901";
    const channel = makeThread({ channelId: externalUserId, id: `telegram:${externalUserId}`, isDM: true, name: "Answer DM" });
    await deliverMessage({ callbacks, endpointId: endpoint.id, provider: "telegram", thread: channel.thread,
      message: makeMessage({ id: "tg-answer-mask-1", text: "Help me choose", userId: externalUserId }), trigger: "direct_message" });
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

    // The agent's run read a secret (registered for the run), then asked a question that repeats it.
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: fixture.companyId, agentId: fixture.assignedAgentId, status: "running",
      contextSnapshot: { issueId: conversation.issueId } });
    await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, VALUE);
    const interaction = await issueThreadInteractionService(db).create(
      { id: conversation.issueId, companyId: fixture.companyId },
      { kind: "ask_user_questions", continuationPolicy: "wake_assignee", title: "Pick a key", sourceRunId: runId,
        payload: { version: 1, title: "Pick a key", questions: [{ id: "key", prompt: `Which key, ${VALUE} or the old one?`,
          selectionMode: "single", required: true, allowOther: false,
          options: [{ id: "new", label: `Use ${VALUE}` }, { id: "old", label: "Keep the old one" }] }] } },
      { agentId: fixture.assignedAgentId, runId },
    );
    expect(interaction.sourceRunId).toBe(runId);
    await service.processPendingPublications(1_000);
    let card: typeof chatPublications.$inferSelect | undefined;
    await vi.waitFor(async () => {
      card = (await db.select().from(chatPublications).where(eq(chatPublications.endpointId, endpoint.id)))
        .find(row => row.payload.interactionId === interaction.id && row.idempotencyKey.startsWith("interaction:"));
      expect(card).toMatchObject({ state: "published", providerMessageId: expect.any(String) });
    });
    expect(JSON.stringify(card!.payload)).not.toContain(VALUE);
    const button = card!.payload.card?.actions?.find(action => action.type === "callback" && action.label === "Use ***REDACTED***");
    if (!button || button.type !== "callback") throw new Error("the masked option's button was not projected");
    const [token] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, endpoint.id),
      eq(chatActions.providerActionId, button.actionId)));
    expect(token).toBeDefined();

    // The person presses the button.
    await callbacks.onAction!({
      endpointId: endpoint.id, provider: "telegram" as const,
      event: { actionId: button.actionId, adapter: {} as never, messageId: card!.providerMessageId!, openModal: async () => undefined,
        raw: { id: `callback-${randomUUID()}`, data: telegramChatSdkCallbackData(button.actionId),
          from: { id: Number(externalUserId), first_name: "Answer User" } },
        thread: channel.thread, threadId: channel.thread.id,
        user: { userId: externalUserId, userName: "answer-user", fullName: "Answer User", isBot: false, isMe: false, isSystem: false },
        value: undefined },
    });
    const [answered] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction.id));
    expect(answered).toMatchObject({ status: "answered", result: { answers: [{ questionId: "key", optionIds: ["new"] }] } });

    // The answered card, as stored and as the provider's edited message.
    await service.processPendingPublications(1_000);
    let resolution: typeof chatPublications.$inferSelect | undefined;
    await vi.waitFor(async () => {
      [resolution] = await db.select().from(chatPublications).where(and(eq(chatPublications.endpointId, endpoint.id),
        eq(chatPublications.idempotencyKey, `interaction-resolution:${interaction.id}:${endpoint.id}`)));
      expect(resolution?.state).toBe("published");
    });
    expect(resolution!.payload.interactionId).toBe(interaction.id);
    expect(JSON.stringify(resolution!.payload)).not.toContain(VALUE);
    expect(resolution!.payload.card?.body).toBe("Answered: Use ***REDACTED***.");
    const edits = (service.runtime as unknown as FakeChatSdkRuntime).endpoints.get(endpoint.id)?.edits ?? [];
    const edited = edits.filter(edit => edit.messageId === card!.providerMessageId);
    expect(edited.length).toBeGreaterThan(0);
    for (const edit of edited) expect(edit.text).not.toContain(VALUE);
    expect(edited.at(-1)!.text).toContain("***REDACTED***");
  }, 60_000);
});
