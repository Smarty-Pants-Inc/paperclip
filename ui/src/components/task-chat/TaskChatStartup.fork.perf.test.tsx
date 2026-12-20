// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "@/context/ThemeContext";
import { useIssuePlanDocument } from "@/hooks/useIssuePlanDocument";
import { queryKeys } from "@/lib/queryKeys";
import { answeredAskUserQuestionsInteraction as answered } from "@/fixtures/issueThreadInteractionFixtures";
import { MarkdownBody } from "@/components/MarkdownBody";
import { TaskChatMessageBody } from "./TaskChatBubble";

const receipts = Array.from({ length: 16 }, (_, index) => ({
  ...answered, id: `answered-${index}`,
}));

function SavedAnswers({ items = receipts }: { items?: typeof receipts }) {
  return items.map(receipt => <TaskChatMessageBody key={receipt.id} item={{
    id: receipt.id, kind: "message", author: "human", text: "", questionReceipt: receipt,
  }} />);
}

it("parses each saved prompt and selected choice once as the parent chat updates", () => {
  const host = document.body.appendChild(document.createElement("div"));
  const root = createRoot(host);
  // Count actual renders inside React.memo, not the number of elements the parent creates.
  const renders = vi.spyOn(MarkdownBody as typeof MarkdownBody & { type: typeof MarkdownBody }, "type");
  try {
    for (let turn = 0; turn < 4; turn++) {
      act(() => root.render(<ThemeProvider><SavedAnswers /></ThemeProvider>));
    }
    // Each receipt has two prompts and four selected choices.
    expect(host.querySelectorAll("dl .paperclip-markdown")).toHaveLength(receipts.length * 6);
    expect(renders).toHaveBeenCalledTimes(receipts.length * 6);

    const changed = structuredClone(receipts[0]!);
    changed.payload.questions[0]!.options[0]!.label = "**Updated choice**";
    act(() => root.render(<ThemeProvider><SavedAnswers items={[changed, ...receipts.slice(1)]} /></ThemeProvider>));
    expect(host.querySelector("dd strong")?.textContent).toBe("Updated choice");
    expect(renders).toHaveBeenCalledTimes(receipts.length * 6 + 1);
  } finally {
    renders.mockRestore();
    act(() => root.unmount());
    host.remove();
  }
});

it("does not recheck plan metadata on unrelated cache events after a confirmed absence", () => {
  const id = "88888888-8888-4888-8888-888888888888";
  const client = new QueryClient();
  const docs = queryKeys.issues.documents(id);
  client.setQueryData([...docs, "plan"], null);
  function Plan() {
    return useIssuePlanDocument(id).data === null ? "No plan" : "Unknown";
  }
  const host = document.body.appendChild(document.createElement("div"));
  const root = createRoot(host);
  const reads = vi.spyOn(client, "getQueryState");
  try {
    act(() => root.render(<QueryClientProvider client={client}><Plan /></QueryClientProvider>));
    expect(host.textContent).toBe("No plan");
    reads.mockClear();
    for (let i = 0; i < 100; i++) client.setQueryData(["unrelated", i], i);
    // Every metadata check reads the document list, even if the list isn't cached.
    expect(reads.mock.calls.filter(([key]) => key.length === docs.length && docs.every((v, i) => key[i] === v))).toHaveLength(0);
  } finally {
    reads.mockRestore();
    act(() => root.unmount());
    client.clear();
    host.remove();
  }
});
