// Fork: the task of sandbox-conversation.fork.ts in a Telegram chat. The chat service is the real one; Telegram is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { chatConversations, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, type Db } from "@paperclipai/db";
import type { ChatChannelServiceOptions } from "../../services/chat-channels.js";
import type { ChatSdkRuntime, CreateChatSdkEndpointRuntimeOptions } from "../../services/chat-sdk-runtime.js";

type Heartbeat = ChatChannelServiceOptions["heartbeat"];
const CHAT = "77113091";

const telegram = (bot: number) => async (input: string | URL | Request) => {
  const method = String(input instanceof Request ? input.url : input).split("/").at(-1);
  return Response.json({ ok: true, result: method === "getMe" ? { id: bot, username: `paperclip_${bot}_bot`, first_name: "Paperclip" }
    : method === "getWebhookInfo" ? { url: "" } : true });
};

/** `sender`: the account here of whoever writes in the chat. Without one the chat knows only a sender in Telegram. */
export async function sandboxChat(db: Db, heartbeat: Heartbeat, ids: { companyId: string; agentId: string; issueId: string; owner: string }, sender: string | null) {
  const { companyId, agentId, issueId, owner } = ids;
  const bot = Number.parseInt(issueId.slice(0, 8), 16);
  const { chatChannelService } = await import("../../services/chat-channels.js");
  let options: CreateChatSdkEndpointRuntimeOptions | undefined, sent = 100;
  const post = async () => ({ id: randomUUID(), threadId: `telegram:${CHAT}` });
  const endpointRuntime = new Proxy({ provider: "telegram" } as Record<string, unknown>, {
    get: (own, name) => name === "then" ? undefined : name in own ? own[name as string] : post });
  const service = chatChannelService(db, { fetch: telegram(bot) as typeof fetch, heartbeat, publicBaseUrl: "https://paperclip.example",
    runtime: { get: () => options ? endpointRuntime : null, hasUnsettledLifecycle: () => false,
      replaceEndpoint: async (next: CreateChatSdkEndpointRuntimeOptions) => { options = next; return endpointRuntime; },
      removeEndpoint: async () => true, shutdown: async () => undefined } as unknown as ChatSdkRuntime });
  const created = await service.create(companyId, { provider: "telegram", assignedAgentId: agentId, name: "Worker in Telegram" }, owner);
  await service.configure(created.id, { action: "configure", credentials: { botToken: `${bot}:test` } }, owner);
  const endpoint = await service.get(created.id);
  const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "telegram", kind: "user", isBot: false,
    providerAccountId: endpoint.providerAccountId!, externalId: CHAT }).returning();
  if (sender) await db.insert(chatIdentityLinks).values({ companyId, endpointId: endpoint.id, principalId: principal!.id, paperclipUserId: sender,
    status: "linked", confirmedAt: new Date() });
  else await db.update(chatEndpoints).set({ allowUnlinkedPeople: true }).where(and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.id, endpoint.id)));
  await db.insert(chatConversations).values({ companyId, endpointId: endpoint.id, issueId, state: "active", isDirectMessage: true,
    externalConversationId: CHAT, externalThreadId: `telegram:${CHAT}`, externalLabel: "Owner" });
  return {
    service,
    /** The person writes in the chat. */
    async write(text: string) {
      const id = `${CHAT}:${++sent}`, thread = { id: `telegram:${CHAT}`, channelId: CHAT, isDM: true, channel: { id: CHAT, name: "Owner" },
        adapter: { addReaction: post }, startTyping: post, subscribe: post, post, postEphemeral: post };
      await options!.callbacks.onMessage({ endpointId: endpoint.id, provider: "telegram", thread, trigger: "direct_message",
        message: { id, text, isMention: false, attachments: [], metadata: { dateSent: new Date(), edited: false },
          author: { userId: CHAT, userName: "owner", fullName: "Owner", isBot: false, isMe: false, isSystem: false } } } as never);
    },
  };
}
