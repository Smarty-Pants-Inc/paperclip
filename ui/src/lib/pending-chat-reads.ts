import type { QueryClient } from "@tanstack/react-query";

// Read receipts this page has sent and has no answer to yet. The server's live notice of a receipt can arrive
// ahead of the answer. The answer updates the chat list, so the notice need not read the list. Until then the
// list holds only what the server has confirmed.
const pending = new WeakMap<object, Map<string, { noticeLeft: boolean }>>();

// By cache, not by client: live events are handled with a stand-in client that batches their invalidations.
const cacheOf = (client: QueryClient): object => client.getQueryCache?.() ?? client;

const keyOf = (companyId: string, userId: string | null, issueId: string) => `${companyId}:${userId}:${issueId}`;

/** Marks a receipt as out. Call the result when it is answered or fails: true if a live notice was left to it. */
export function holdChatRead(client: QueryClient, companyId: string, userId: string | null, issueId: string) {
  let reads = pending.get(cacheOf(client));
  if (!reads) pending.set(cacheOf(client), (reads = new Map()));
  const key = keyOf(companyId, userId, issueId);
  const read = { noticeLeft: false };
  reads.set(key, read);
  return () => {
    if (reads.get(key) === read) reads.delete(key);
    return read.noticeLeft;
  };
}

/** True if a receipt for this chat is out. The caller then leaves the chat list to its answer. */
export function leaveChatListToRead(client: QueryClient, companyId: string, userId: string, issueId: string) {
  const read = pending.get(cacheOf(client))?.get(keyOf(companyId, userId, issueId));
  if (read) read.noticeLeft = true;
  return Boolean(read);
}
