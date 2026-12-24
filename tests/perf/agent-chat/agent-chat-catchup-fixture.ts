import { randomUUID } from "node:crypto";
import { expect, type APIRequestContext } from "@playwright/test";
import { longChatFixture, type ChatFixture } from "./agent-chat-fixture";

export const CATCHUP_MESSAGE_COUNT = 260;
export const CATCHUP_ANSWERED_CARDS = 16;

/**
 * A made-up 260-message agent chat with 16 answered question cards and 1
 * pending question card. Reuses the late-reply spec's retained message seeding
 * and adds question cards to the same conversation.
 */
export async function agentChatCatchupFixture(request: APIRequestContext, suffix = "catchup"): Promise<ChatFixture> {
  const previousCount = process.env.PAPERCLIP_CHAT_PERF_MESSAGES;
  process.env.PAPERCLIP_CHAT_PERF_MESSAGES = String(CATCHUP_MESSAGE_COUNT);
  let fixture: ChatFixture;
  try {
    fixture = await longChatFixture(request, suffix);
  } finally {
    if (previousCount === undefined) delete process.env.PAPERCLIP_CHAT_PERF_MESSAGES;
    else process.env.PAPERCLIP_CHAT_PERF_MESSAGES = previousCount;
  }
  const { issue, agent } = fixture;
  const existing = await request.get(`/api/issues/${issue.id}/interactions`);
  expect(existing.ok(), await existing.text()).toBeTruthy();
  const current = await existing.json();
  if (current.length >= CATCHUP_ANSWERED_CARDS + 1) return fixture;

  const databaseUrl = process.env.PAPERCLIP_CHAT_PERF_DATABASE_URL;
  if (!databaseUrl) throw new Error("The catch-up fixture needs the disposable chat fixture database");
  const { createDb, issueThreadInteractions } = await import("../../../packages/db/src/index");
  const db = createDb(databaseUrl);
  const base = Date.now() - 30 * 24 * 3600_000;
  const cards = Array.from({ length: CATCHUP_ANSWERED_CARDS + 1 }, (_, index) => {
    const pending = index === CATCHUP_ANSWERED_CARDS;
    const id = randomUUID();
    const createdAt = new Date(base + (index * 15 + 7) * 60_000 + (pending ? 30_000 : 0));
    const questionId = `approach-${index}`;
    return {
      id,
      companyId: fixture.company.id,
      issueId: issue.id,
      kind: "ask_user_questions",
      status: pending ? "pending" : "answered",
      continuationPolicy: "none",
      createdByAgentId: agent.id,
      addresseeUserId: issue.conversationUserId,
      title: `Choose the approach for step ${index + 1}`,
      payload: {
        version: 1,
        title: `Choose the approach for step ${index + 1}`,
        submitLabel: "Send answers",
        questions: [{
          id: questionId,
          prompt: `Which approach should step ${index + 1} take?`,
          selectionMode: "single",
          required: true,
          options: [
            { id: "a", label: "Keep the saved approach" },
            { id: "b", label: "Try the smaller change" },
          ],
        }],
      },
      result: pending ? null : {
        version: 1,
        answers: [{ questionId, optionIds: ["a"] }],
      },
      resolvedByUserId: pending ? null : issue.conversationUserId,
      resolvedAt: pending ? null : createdAt,
      createdAt,
      updatedAt: createdAt,
    };
  });
  try {
    await db.transaction(async (tx) => {
      await tx.insert(issueThreadInteractions).values(cards);
    });
  } finally {
    await db.$client.end();
  }
  return fixture;
}
