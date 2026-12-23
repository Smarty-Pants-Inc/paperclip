// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { IssueComment } from "@paperclipai/shared";
import { useIssueHistoryWindow } from "./useIssueHistoryWindow";
import { queryKeys } from "@/lib/queryKeys";

// Fork. An open chat holds its newest messages only. Messages that wait for the running reply can be withdrawn, and their
// rows are then gone. The page must find its place again without reading the chat from its first message.
const WINDOW = 20, HISTORY = 160;
const message = (n: number) => ({ id: `message-${n}`, createdAt: new Date(n * 1_000).toISOString(), body: `Message ${n}` } as unknown as IssueComment);
let stored: IssueComment[];
let listed: string[];
let root: Root;
let client: QueryClient;
let current: ReturnType<typeof useIssueHistoryWindow>;

/** The two comment routes of the server, over the stored rows. */
function serve(input: string) {
  const url = new URL(input, "http://page.test");
  if (url.pathname.endsWith("/recent-comments")) {
    const comments = stored.slice(-WINDOW);
    return { comments, latestCommentId: comments.at(-1)?.id ?? null, oldestCommentId: comments[0]?.id ?? null, hasMore: stored.length > WINDOW };
  }
  listed.push(url.search);
  const after = url.searchParams.get("after"), limit = Number(url.searchParams.get("limit"));
  const from = after ? stored.findIndex(row => row.id === after) + 1 : 0;
  return after && !from ? [] : stored.slice(from, from + limit);
}

beforeEach(async () => {
  stored = Array.from({ length: HISTORY }, (_, n) => message(n + 1));
  listed = [];
  vi.stubGlobal("fetch", async (input: string) => new Response(JSON.stringify(serve(input)), { headers: { "Content-Type": "application/json" } }));
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  root = createRoot(document.createElement("div"));
  function Probe() { current = useIssueHistoryWindow("chat", false, undefined, true); return null; }
  await act(async () => root.render(<QueryClientProvider client={client}><Probe /></QueryClientProvider>));
  await vi.waitFor(() => expect(current.recent.data?.comments).toHaveLength(WINDOW));
});
afterEach(async () => { await act(async () => root.unmount()); client.clear(); vi.unstubAllGlobals(); });

const changed = () => act(async () => { await client.invalidateQueries({ queryKey: queryKeys.issues.comments("chat") }); });
const shown = () => current.recent.data!.comments.map(row => row.id);

it.each([1, 2, 5])("keeps its window when the newest %i waiting messages are withdrawn", async withdrawn => {
  const waiting = Array.from({ length: withdrawn }, (_, n) => message(HISTORY + 1 + n));
  stored.push(...waiting);
  await changed();
  await vi.waitFor(() => expect(shown()).toContain(waiting.at(-1)!.id));
  listed = [];
  stored = stored.filter(row => !waiting.includes(row));
  await changed();
  await vi.waitFor(() => expect(current.recent.data?.latestCommentId).toBe(`message-${HISTORY}`));
  expect(listed.filter(query => !query.includes("after=")), "reads from the first message").toEqual([]);
  expect(shown()).not.toContain("message-1");
  expect(current.recent.data?.hasMore).toBe(true);
  // A reply that follows is on the page, once.
  stored.push(message(HISTORY + 20));
  await changed();
  await vi.waitFor(() => expect(shown().filter(id => id === `message-${HISTORY + 20}`)).toHaveLength(1));
  expect(shown()).not.toContain("message-1");
});

it("reads every message of a long burst that follows withdrawn ones", async () => {
  const waiting = [message(HISTORY + 1), message(HISTORY + 2)];
  stored.push(...waiting);
  await changed();
  await vi.waitFor(() => expect(shown()).toContain(waiting[1]!.id));
  stored = stored.filter(row => !waiting.includes(row));
  const burst = Array.from({ length: 70 }, (_, n) => message(HISTORY + 10 + n));
  stored.push(...burst);
  await changed();
  await vi.waitFor(() => expect(shown()).toContain(burst.at(-1)!.id));
  expect(burst.filter(row => !shown().includes(row.id))).toEqual([]);
  expect(shown()).not.toContain("message-1");
});
