// @vitest-environment jsdom
import { act, useRef } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, expect, it, vi } from "vitest";
import { useTakeoverScrollScrub } from "./useTakeoverScrollScrub";

vi.mock("@/lib/ui-refresh", () => ({ uiRefresh: false }));

function PhoneQuestion({ actions = false }: { actions?: boolean }) {
  const takeoverRef = useRef<HTMLElement>(null);
  const headerRef = useRef<HTMLDivElement>(null);
  const bodyRef = useRef<HTMLDivElement>(null);
  const { shortQuestion, expandFromScrub } = useTakeoverScrollScrub({
    active: true, mobile: true, fitQuestion: true, manualCollapsed: false, reducedMotion: true,
    takeoverKey: "colour", takeoverRef, headerRef, bodyRef,
  });
  return <div data-testid="task-chat-thread">
    <div data-testid="task-chat-scroller" />
    <div data-testid="task-chat-composer-dock">
      <section ref={takeoverRef} style={{ flexDirection: "column" }}>
        <div ref={headerRef}><button onClick={expandFromScrub}>{shortQuestion ? "See more" : "See less"}</button></div>
        <div ref={bodyRef} hidden={shortQuestion}><input /></div>
        {actions && <div data-testid="actions" />}
      </section>
    </div>
  </div>;
}

afterEach(() => { vi.unstubAllGlobals(); });

it("gives the space a send borrowed back to chat and tucks the question only while room is short", () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  let measure!: () => void;
  vi.stubGlobal("ResizeObserver", class {
    constructor(callback: () => void) { measure = callback; }
    observe() {}
    disconnect() {}
  });
  const host = document.createElement("div");
  document.body.append(host);
  const root = createRoot(host);
  try {
    act(() => root.render(<PhoneQuestion />));
    const thread = host.firstElementChild as HTMLElement;
    const scroll = thread.firstElementChild as HTMLElement;
    const dock = thread.lastElementChild as HTMLElement;
    const card = host.querySelector("section")!;
    const button = host.querySelector("button")!;
    const resize = (windowHeight: number, dockHeight: number, cardHeight: number) => {
      Object.defineProperty(scroll, "clientHeight", { configurable: true, value: windowHeight });
      dock.getBoundingClientRect = () => ({ height: dockHeight }) as DOMRect;
      card.getBoundingClientRect = () => ({ height: cardHeight }) as DOMRect;
      act(measure);
    };
    const spacer = () => thread.style.getPropertyValue("--task-takeover-resting-dock-height");
    const choices = card.lastElementChild as HTMLElement;
    Object.defineProperties(choices, { clientHeight: { value: 90 }, scrollHeight: { value: 240 } });
    resize(472, 310, 162);
    expect(spacer()).toBe("310px");
    expect(choices.hasAttribute("data-overflow-bottom")).toBe(true);
    choices.scrollTop = 150;
    choices.dispatchEvent(new Event("scroll"));
    expect(choices.hasAttribute("data-overflow-bottom")).toBe(false);
    resize(472, 270, 202);
    expect(spacer()).toBe("270px");
    expect(card.style.getPropertyValue("--tc-takeover-room")).toBe("404px");
    resize(247, 286, 186);
    expect(button.textContent).toBe("See more");
    resize(247, 154, 54);
    expect(spacer()).toBe("154px");
    act(() => button.click());
    resize(247, 247, 147);
    expect(button.textContent).toBe("See less");
    // On a sideways phone the two control rows alone can fill the card.
    resize(156, 156, 88);
    expect(card.hasAttribute("data-tight-question")).toBe(true);
    expect(button.textContent).toBe("See less");
    resize(472, 270, 202);
    expect(card.hasAttribute("data-tight-question")).toBe(false);
    resize(247, 286, 186);
    expect(button.textContent).toBe("See more");
    resize(472, 270, 202);
    expect(button.textContent).toBe("See less");
    host.querySelector("input")!.focus();
    resize(247, 286, 186);
    expect(button.textContent).toBe("See less");
  } finally {
    act(() => root.unmount());
    host.remove();
  }
});

it("scrolls the whole question when its header and actions leave no room for two choices", () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  let measure!: () => void;
  vi.stubGlobal("ResizeObserver", class {
    constructor(callback: () => void) { measure = callback; }
    observe() {}
    disconnect() {}
  });
  const host = document.createElement("div");
  document.body.append(host);
  const root = createRoot(host);
  try {
    act(() => root.render(<PhoneQuestion actions />));
    const card = host.querySelector("section")!;
    const show = (rem: number, windowHeight: number, header: number, actions: number) => {
      document.documentElement.style.fontSize = `${rem}px`;
      const height = (element: Element, value: number) => Object.defineProperty(element, "offsetHeight", { configurable: true, value });
      Object.defineProperty(host.querySelector('[data-testid="task-chat-scroller"]')!, "clientHeight", { configurable: true, value: windowHeight });
      height(card.firstElementChild!, header);
      height(card.querySelector('[data-testid="actions"]')!, actions);
      act(measure);
    };
    show(16, 430, 44, 44);
    expect(card.hasAttribute("data-question-scrolls-whole")).toBe(false);
    // The browser's text at 200%: the same card, twice as high.
    show(32, 430, 88, 156);
    expect(card.hasAttribute("data-question-scrolls-whole")).toBe(true);
    show(16, 430, 44, 44);
    expect(card.hasAttribute("data-question-scrolls-whole")).toBe(false);
    // Beside a keyboard the card may use the whole window, and still has no room for both.
    show(16, 150, 44, 44);
    expect(card.hasAttribute("data-short-question")).toBe(true);
    expect(card.hasAttribute("data-question-scrolls-whole")).toBe(true);
    // A phone held sideways puts the header and the actions beside the choices, unless a long button takes their width.
    card.style.flexDirection = "row";
    const choices = card.children[1]!;
    Object.defineProperty(choices, "offsetWidth", { configurable: true, value: 309 });
    act(measure);
    expect(card.hasAttribute("data-question-scrolls-whole")).toBe(false);
    Object.defineProperty(choices, "offsetWidth", { configurable: true, value: 20 });
    act(measure);
    expect(card.hasAttribute("data-question-scrolls-whole")).toBe(true);
  } finally {
    document.documentElement.style.fontSize = "";
    act(() => root.unmount());
    host.remove();
  }
});
