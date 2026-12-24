// @vitest-environment jsdom
import { act, lazy, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createChunkLoadRecovery, RELOAD_ABANDONED_MS, RELOAD_DELAYS_MS, SERVER_ASK_MS } from "@/lib/chunk-load-recovery";
import { AppErrorBoundary } from "./AppErrorBoundary";
import { DeferredOverlay } from "./DeferredOverlay";
import { RouteErrorBoundary } from "./RouteErrorBoundary";
import { SERVER_AWAY_AFTER_MS, SERVER_AWAY_LONG_MS, SERVER_AWAY_TEXT, ServerAwayNotice } from "./ServerAwayNotice";

// Fork. What stands where a part of the app is missing while the server is away: on the whole page, and beside the menu.
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
vi.mock("@/lib/router", () => ({ useLocation: () => ({ pathname: "/co/agents/new", search: "" }), useNavigate: () => () => {} }));
const reported = vi.hoisted(() => vi.fn());
vi.mock("@/lib/sentry", () => ({ captureBrowserException: reported }));
const recovery = vi.hoisted(() => ({ current: null as null | ReturnType<typeof import("@/lib/chunk-load-recovery").createChunkLoadRecovery> }));
vi.mock("@/lib/chunk-load-recovery", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/lib/chunk-load-recovery")>(),
  reloadForChunkLoadError: (error: unknown) => recovery.current!.reloadForChunkLoadError(error),
  onChunkLoadReloadAbandoned: (listener: () => void) => recovery.current!.onChunkLoadReloadAbandoned(listener),
  cancelPendingChunkLoadReload: (error?: unknown) => recovery.current!.cancelPendingChunkLoadReload(error),
}));

let container: HTMLDivElement, up: boolean, reload: ReturnType<typeof vi.fn<() => void>>, stop: () => void;
beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(console, "error").mockImplementation(() => {});
  window.sessionStorage.clear();
  reported.mockClear();
  up = false; reload = vi.fn<() => void>(); container = document.createElement("div");
  recovery.current = createChunkLoadRecovery({ reload, navigationEvents: null, unloadEvents: null, serverAnswers: async () => up });
  stop = recovery.current.startChunkLoadRecovery(new EventTarget() as unknown as Window);
});
afterEach(() => { stop(); vi.restoreAllMocks(); vi.useRealTimers(); });
const pass = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
const words = (second: string) => SERVER_AWAY_TEXT.title + second + SERVER_AWAY_TEXT.saved;

it("says nothing of being away in the moment a new version takes, then says it, and says so when it takes long", async () => {
  const root = createRoot(container);
  act(() => { root.render(<ServerAwayNotice first={<div>Loading…</div>} />); });
  await pass(SERVER_AWAY_AFTER_MS - 1);
  expect(container.textContent).toBe("Loading…");
  await pass(1);
  expect(container.textContent).toBe(words(SERVER_AWAY_TEXT.soon));
  await pass(SERVER_AWAY_LONG_MS - SERVER_AWAY_AFTER_MS);
  expect(container.textContent).toBe(words(SERVER_AWAY_TEXT.long));
  act(() => { root.unmount(); });
});

const boundaries: [string, (children: ReactNode) => ReactNode][] = [
  ["the whole page", children => <AppErrorBoundary>{children}</AppErrorBoundary>],
  ["the part beside the menu", children => <RouteErrorBoundary>{children}</RouteErrorBoundary>],
];
const missing = () => lazy(async (): Promise<{ default: () => ReactNode }> => { throw new TypeError("Failed to fetch dynamically imported module: https://app.example.test/assets/Part-Ab12Cd34.js"); });
it.each(boundaries)("%s says it while the server is away, reloads once it answers, and shows the error when that does not help", async (_name, around) => {
  const Missing = missing();
  const root = createRoot(container);
  await act(async () => { root.render(around(<Missing />)); });
  expect(container.querySelector('[role="status"]')?.textContent).toContain("Loading");
  expect(container.textContent).not.toContain("Paperclip");
  await pass(5 * 60_000);
  expect(container.textContent).toBe(words(SERVER_AWAY_TEXT.long));
  expect(reload).not.toHaveBeenCalled();
  up = true;
  await pass(SERVER_ASK_MS);
  expect(reload).toHaveBeenCalledTimes(1);
  // The browser never leaves the page. Only then is it an error, and it is reported once.
  await pass(RELOAD_ABANDONED_MS - 1);
  expect(container.textContent).toBe(words(SERVER_AWAY_TEXT.long));
  expect(reported).not.toHaveBeenCalled();
  await pass(1);
  expect(reported).toHaveBeenCalledTimes(1);
  expect(container.textContent).toContain("hit an error");
  expect([...container.querySelectorAll("button")].map(button => button.textContent)).toContain("Reload page");
  act(() => { root.unmount(); });
});

it("a window whose code is missing reloads the page only while the person has it open", async () => {
  const Missing = missing(), root = createRoot(container);
  const show = (requested: boolean) => act(async () => { root.render(<DeferredOverlay requested={requested} title="New task" onClose={() => {}}><Missing /></DeferredOverlay>); });
  await show(true);
  expect(document.body.textContent).toContain("Loading new task…");
  await pass(30_000);
  // Closed again: the person goes on with something else.
  await show(false);
  expect(document.body.textContent).toBe("");
  up = true;
  await pass(5 * 60_000);
  expect(reload).not.toHaveBeenCalled();
  await show(true);
  await pass(SERVER_ASK_MS + RELOAD_DELAYS_MS[1]!);
  expect(reload).toHaveBeenCalledTimes(1);
  expect(reported).not.toHaveBeenCalled();
  await pass(RELOAD_ABANDONED_MS);
  expect(document.body.textContent).toContain("Couldn't open new task");
  expect(reported).toHaveBeenCalledTimes(1);
  act(() => { root.unmount(); });
});

it("goes on waiting for an open window's missing code when the page beside it is left", async () => {
  const Page = missing(), Dialog = missing(), root = createRoot(container);
  const show = (page: boolean) => act(async () => { root.render(<>
    {page ? <RouteErrorBoundary><Page /></RouteErrorBoundary> : null}
    <DeferredOverlay requested title="New task" onClose={() => {}}><Dialog /></DeferredOverlay>
  </>); });
  await show(true);
  await pass(SERVER_ASK_MS);
  await show(false);
  up = true;
  await pass(SERVER_ASK_MS);
  expect(reload).toHaveBeenCalledTimes(1);
  act(() => { root.unmount(); });
});

// All but the words is as the makers' own tests of the two boundaries ask for it.
it.each(boundaries)("%s waits its time before each further reload, and reports the error once when they are used up", async (_name, around) => {
  up = true;
  const open = async () => {
    const root = createRoot(container), Missing = missing();
    await act(async () => { root.render(around(<Missing />)); });
    return root;
  };
  for (const [index, delay] of RELOAD_DELAYS_MS.entries()) {
    recovery.current = createChunkLoadRecovery({ reload, navigationEvents: null, unloadEvents: null, serverAnswers: async () => up });
    stop(); stop = recovery.current.startChunkLoadRecovery(new EventTarget() as unknown as Window);
    const root = await open();
    if (delay) { await pass(delay - 1); expect(reload).toHaveBeenCalledTimes(index); await pass(1); }
    expect(reload).toHaveBeenCalledTimes(index + 1);
    expect(container.querySelector('[role="status"]')).not.toBeNull();
    // The reload takes the page away.
    act(() => { root.unmount(); });
  }
  expect(reported).not.toHaveBeenCalled();
  recovery.current = createChunkLoadRecovery({ reload, navigationEvents: null, unloadEvents: null, serverAnswers: async () => up });
  stop(); stop = recovery.current.startChunkLoadRecovery(new EventTarget() as unknown as Window);
  const root = await open();
  expect(container.textContent).toContain("hit an error");
  expect(reported).toHaveBeenCalledTimes(1);
  await pass(60_000);
  expect(reload).toHaveBeenCalledTimes(RELOAD_DELAYS_MS.length);
  expect(reported).toHaveBeenCalledTimes(1);
  act(() => { root.unmount(); });
});
