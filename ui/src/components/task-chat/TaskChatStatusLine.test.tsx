// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TaskChatStatusLine } from "./TaskChatStatusLine";

// Render the real shared avatar: this catches using an icon name or a different
// agent identity instead of the header's appearance contract.
describe("TaskChatStatusLine avatar", () => {
  let container: HTMLDivElement;
  let root: Root;
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-11-27T22:00:00Z"));
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
    vi.useRealTimers();
  });
  const render = (id = "running-agent", working = true) => act(() => root.render(
    <TaskChatStatusLine clockKey="run:turn" startedAtMs={Date.now() - 218_000}
      agent={{ id, name: "Runner" }} agentName="Runner"
      state={{ label: working ? "Reading a file" : "Waiting for your answer", working }} />,
  ));

  it("puts the shared 16px agent avatar before the unchanged shimmering label and clock", () => {
    render();
    const line = container.querySelector('[data-testid="task-chat-status-line"]')!;
    const avatar = line.querySelector('[data-slot="agent-avatar"]')!;
    expect(line.firstElementChild?.contains(avatar)).toBe(true);
    const img = avatar.querySelector("img")!;
    expect(img.getAttribute("width")).toBe("16");
    expect(img.getAttribute("height")).toBe("16");
    expect(avatar.classList.contains("size-4")).toBe(true);
    expect(avatar.getAttribute("aria-label")).toBe("Runner");
    expect(line.querySelector('[role="status"]')?.textContent).toBe("Reading a file");
    expect(line.querySelector(".task-chat-status-shimmer")?.textContent).toBe("Reading a file");
    // 218 s in, the live clock trails the browser by one second (answer-clock.ts).
    expect(line.querySelector(".task-chat-status-clock")?.textContent).toBe("3m 37s");
    act(() => vi.advanceTimersByTime(1_000));
    expect(line.querySelector(".task-chat-status-clock")?.textContent).toBe("3m 38s");
  });

  it("uses the supplied running agent and updates its appearance without changing wording", () => {
    render();
    const firstSrc = container.querySelector("img")?.getAttribute("src");
    render("other-agent", false);
    expect(container.querySelector("img")?.getAttribute("src")).not.toBe(firstSrc);
    expect(container.querySelector('[role="status"]')?.textContent).toBe("Waiting for your answer");
    expect(container.querySelector(".task-chat-status-shimmer")).toBeNull();
  });

  it("keeps the existing label and unavailable-duration behavior without identity props", () => {
    act(() => root.render(<TaskChatStatusLine clockKey="unknown" startedAtMs={null}
      state={{ label: "Starting", working: true }} />));
    expect(container.querySelector('[role="status"]')?.textContent).toBe("Starting");
    expect(container.querySelector(".task-chat-status-clock")).toBeNull();
    expect(container.querySelector('[data-slot="agent-avatar"]')).toBeNull();
  });
});
