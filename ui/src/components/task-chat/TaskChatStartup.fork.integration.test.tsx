// @vitest-environment jsdom
import { act, useRef } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { ThemeProvider } from "@/context/ThemeContext";
import { answeredAskUserQuestionsInteraction as answered } from "@/fixtures/issueThreadInteractionFixtures";
import { TaskChatMessageBody } from "./TaskChatBubble";
import { useTakeoverScrollScrub } from "./useTakeoverScrollScrub";

const receipts = Array.from({ length: 16 }, (_, index) => ({
  ...answered, id: `answered-${index}`,
}));

function SavedAnswers() {
  return receipts.map(receipt => <TaskChatMessageBody key={receipt.id} item={{
    id: receipt.id, kind: "message", author: "human", text: "", questionReceipt: receipt,
  }} />);
}

function PendingDock() {
  const takeoverRef = useRef<HTMLElement>(null);
  const headerRef = useRef<HTMLDivElement>(null);
  const bodyRef = useRef<HTMLDivElement>(null);
  useTakeoverScrollScrub({
    active: true, takeoverKey: "pending", mobile: false, reducedMotion: false,
    manualCollapsed: false, takeoverRef, headerRef, bodyRef,
  });
  return <div data-testid="task-chat-composer-dock">
    <section ref={takeoverRef}>
      <div ref={headerRef}>Review question</div>
      <div ref={bodyRef}><button>Submit answers</button></div>
    </section>
  </div>;
}

it("mounts a pending dock over a long chat without synchronously measuring the thread", () => {
  const host = document.body.appendChild(document.createElement("div"));
  const root = createRoot(host);
  const render = (pending: boolean) => <ThemeProvider>
    <div data-testid="task-chat-thread">
      <div data-testid="task-chat-scroller" inert><SavedAnswers /></div>
      {pending && <PendingDock />}
    </div>
  </ThemeProvider>;
  try {
    act(() => root.render(render(false)));
    expect(host.querySelectorAll('[data-testid="question-answer-receipt"]')).toHaveLength(receipts.length);
    const style = vi.spyOn(window, "getComputedStyle");
    const rect = vi.spyOn(Element.prototype, "getBoundingClientRect");
    const height = vi.spyOn(Element.prototype, "scrollHeight", "get");
    act(() => root.render(render(true)));
    expect(host.querySelector('[data-takeover-scroll-scrub="true"] button')).not.toBeNull();
    expect([style.mock.calls.length, rect.mock.calls.length, height.mock.calls.length]).toEqual([0, 0, 0]);
  } finally {
    vi.restoreAllMocks();
    act(() => root.unmount());
    host.remove();
  }
});
