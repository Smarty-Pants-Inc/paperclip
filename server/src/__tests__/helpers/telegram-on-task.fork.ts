// Fork: a task that persons write to from Telegram. The real chat service takes the messages in, starts the agent's turns and sends the
// answers. Only Telegram itself is a stand-in, at the edge of its library: what is posted there is what a person reads in the chat.
import { eq } from "drizzle-orm";
import { chatConversations, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, type Db } from "@paperclipai/db";
import { FakeChatSdkRuntime, fakeTelegramFetch, makeMessage, makeThread } from "../chat-channels/providers.js";
import { chatChannelService } from "../../services/chat-channels.js";
import type { ChatSdkRuntime } from "../../services/chat-sdk-runtime.js";
import type { heartbeatService } from "../../services/heartbeat.js";

type Task = { db: Db; companyId: string; agentId: string; issueId: string; heartbeat: Pick<ReturnType<typeof heartbeatService>, "wakeup" | "cancelRun"> };

export async function telegramOn({ db, companyId, agentId, issueId, heartbeat }: Task) {
  const runtime = new FakeChatSdkRuntime(), starter = `starter-${agentId}`;
  const service = chatChannelService(db, { fetch: fakeTelegramFetch() as typeof globalThis.fetch, publicBaseUrl: "https://paperclip.example",
    heartbeat: { wakeup: heartbeat.wakeup, cancelRun: heartbeat.cancelRun }, runtime: runtime as unknown as ChatSdkRuntime });
  const { id: endpointId } = await service.create(companyId, { provider: "telegram", assignedAgentId: agentId, name: "Worker in Telegram" }, starter);
  await service.configure(endpointId, { action: "configure", credentials: { botToken: "123456:telegram-test" } }, starter);
  const [endpoint] = await db.update(chatEndpoints).set({ status: "active", allowDirectMessages: true }).where(eq(chatEndpoints.id, endpointId)).returning();
  const { callbacks } = runtime.configurations.get(endpointId)!;
  let chats = 0, messages = 100;
  return {
    /** This person's own chat with the agent, connected to this task or to another one. */
    async chatOf(person: string, task = issueId) {
      const chatId = `${7_000_000 + ++chats}`, threadId = `telegram:${chatId}`;
      const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "telegram", providerAccountId: endpoint!.providerAccountId!,
        externalId: chatId, kind: "user" }).returning();
      await db.insert(chatIdentityLinks).values({ companyId, endpointId, principalId: principal!.id, paperclipUserId: person, status: "linked", confirmedAt: new Date() });
      await db.insert(chatConversations).values({ companyId, endpointId, issueId: task, externalConversationId: chatId, externalThreadId: threadId, externalLabel: "Direct message",
        isDirectMessage: true, state: "active" });
      const { thread } = makeThread({ id: threadId, channelId: chatId, isDM: true });
      return {
        async say(text: string) {
          const id = ++messages;
          await callbacks.onMessage({ endpointId, provider: "telegram", thread, trigger: "direct_message", message: makeMessage({ id: `${chatId}:${id}`, raw: { message_id: id }, text, userId: chatId }) });
        },
        /** What the agent wrote in this chat. The service can write an answer over its own "is queued". */
        reads() {
          const telegram = runtime.endpoints.get(endpointId);
          return [...telegram?.posts ?? [], ...telegram?.edits ?? []].filter(post => post.threadId === threadId).map(post => post.text);
        },
      };
    },
    /** What the chat service does by itself: it takes in what came, and sends what is due. */
    async passes() {
      await service.processPendingDeliveries();
      await service.processPendingPublications();
    },
    shutdown: () => service.shutdown(),
  };
}
