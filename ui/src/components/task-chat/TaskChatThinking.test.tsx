// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { ThemeProvider } from "@/context/ThemeContext";
import type { TaskChatThinkingItem } from "./task-chat-model";
import { TaskChatThinking } from "./TaskChatThinking";

// Seen in a real chat: with a Claude-family model, the reply drew the model's
// first-person reasoning as italic paragraphs between the tool rows and the answer.
const CLAUDE_REASONING = [
  "The person wants a file created and listed, which does not need anything from long-term memory.",
  "",
  "I'm deciding whether to keep the note in this conversation only, and I'll hold off on saving it.",
].join("\n");

const thinking = (id: string, text: string, extra: Partial<TaskChatThinkingItem> = {}): TaskChatThinkingItem => ({
  id, kind: "thinking", lines: text.split("\n"), ...extra,
});

describe("TaskChatThinking inline reasoning", () => {
  let container: HTMLDivElement;
  let root: Root;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });
  const render = (item: TaskChatThinkingItem, active = false) =>
    act(() => root.render(
      <QueryClientProvider client={new QueryClient()}>
        <ThemeProvider><TaskChatThinking item={item} inline active={active} /></ThemeProvider>
      </QueryClientProvider>,
    ));
  const toggle = () => container.querySelector<HTMLButtonElement>('[data-testid="task-chat-thinking"] > button')!;

  it("draws Claude prose reasoning as one Thinking line whose disclosure opens the full text", () => {
    render(thinking("claude", CLAUDE_REASONING));
    expect(container.textContent).not.toContain("I'm deciding whether");
    expect(container.querySelector(".italic")).toBeNull();
    expect(toggle().getAttribute("aria-expanded")).toBe("false");
    expect(toggle().textContent).toBe("Thinking");

    act(() => toggle().click());
    expect(toggle().getAttribute("aria-expanded")).toBe("true");
    const opened = container.querySelector('[data-testid="task-chat-thinking-inline"]')!;
    expect(opened.textContent).toContain("I'm deciding whether to keep the note in this conversation only");
    expect(document.getElementById(toggle().getAttribute("aria-controls")!)?.contains(opened)).toBe(true);

    act(() => toggle().click());
    expect(container.textContent).not.toContain("I'm deciding whether");
  });

  it("labels the line with the model's own headline when it wrote one", () => {
    render(thinking("codex", "**Checking test layout**\n\nI'll look at the test folder before editing."));
    expect(toggle().textContent).toBe("Checking test layout");
    expect(container.textContent).not.toContain("I'll look at the test folder");
  });

  it("keeps headline-only reasoning (GPT progress headings) as it was", () => {
    render(thinking("gpt", "**Reading task documents**\n\n**Checking page metadata**"));
    expect(container.querySelector('[data-testid="task-chat-thinking"] > button')).toBeNull();
    const inline = container.querySelector('[data-testid="task-chat-thinking-inline"]')!;
    expect(inline.textContent).toContain("Reading task documents");
    expect(inline.textContent).toContain("Checking page metadata");
  });

  it("keeps streaming prose behind the same collapsed line", () => {
    render(thinking("live", CLAUDE_REASONING, { streaming: true }), true);
    expect(toggle().textContent).toBe("Thinking");
    expect(container.textContent).not.toContain("I'm deciding whether");
  });
});
