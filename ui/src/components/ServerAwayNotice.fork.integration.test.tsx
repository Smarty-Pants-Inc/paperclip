// @vitest-environment jsdom
import { act, lazy, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createChunkLoadRecovery, RELOAD_ABANDONED_MS, SERVER_ASK_MS } from "@/lib/chunk-load-recovery";
import { AppErrorBoundary } from "./AppErrorBoundary";
import { RouteErrorBoundary } from "./RouteErrorBoundary";
import { SERVER_AWAY_AFTER_MS, SERVER_AWAY_LONG_MS, SERVER_AWAY_TEXT, ServerAwayNotice } from "./ServerAwayNotice";

// Fork. What stands where a part of the app is missing while the server is away: on the whole page, and beside the menu.
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
vi.mock("@/lib/router", () => ({ useLocation: () => ({ pathname: "/co/agents/new", search: "" }), useNavigate: () => () => {} }));
vi.mock("@/lib/sentry", () => ({ captureBrowserException: () => {} }));
const recovery = vi.hoisted(() => ({ current: null as null | ReturnType<typeof import("@/lib/chunk-load-recovery").createChunkLoadRecovery> }));
vi.mock("@/lib/chunk-load-recovery", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/lib/chunk-load-recovery")>(),
  reloadForChunkLoadError: (error: unknown) => recovery.current!.reloadForChunkLoadError(error),
  onChunkLoadReloadAbandoned: (listener: () => void) => recovery.current!.onChunkLoadReloadAbandoned(listener),
  cancelPendingChunkLoadReload: () => recovery.current!.cancelPendingChunkLoadReload(),
}));

let container: HTMLDivElement, up: boolean, reload: ReturnType<typeof vi.fn<() => void>>, stop: () => void;
beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(console, "error").mockImplementation(() => {});
  window.sessionStorage.clear();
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
it.each(boundaries)("%s says it while the server is away, reloads once it answers, and shows the error when that does not help", async (_name, around) => {
  const Missing = lazy(async (): Promise<{ default: () => ReactNode }> => { throw new TypeError("Failed to fetch dynamically imported module: https://app.example.test/assets/Part-Ab12Cd34.js"); });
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
  // The browser never leaves the page.
  await pass(RELOAD_ABANDONED_MS);
  expect(container.textContent).toContain("hit an error");
  expect([...container.querySelectorAll("button")].map(button => button.textContent)).toContain("Reload page");
  act(() => { root.unmount(); });
});
