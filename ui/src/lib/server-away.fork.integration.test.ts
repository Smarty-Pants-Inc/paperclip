import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createChunkLoadRecovery, RELOAD_DELAYS_MS, SERVER_ASK_MS } from "./chunk-load-recovery";
import { SERVER_AWAY_TEXT } from "@/components/ServerAwayNotice";
import { embedServiceWorkerOfflineStyles } from "./vite-sw-build-id";

// Fork. While the server restarts, the front door answers in its place: 502, 503 or 504. An open page must outlive that.
const uiRoot = resolve(fileURLToPath(new URL("../..", import.meta.url)));
const ORIGIN = "https://app.example.test";
const CODE = `${ORIGIN}/assets/adapters-Ab12Cd34.js`;

/** The built service worker, with a store of its own and a server whose answers the test sets. */
function worker() {
  const listeners = new Map<string, (event: unknown) => void>(), store = new Map<string, Response>();
  let answer: () => Promise<Response> = async () => new Response("");
  const cache = {
    put: async (request: { url: string }, response: Response) => { store.set(request.url, response); },
    match: async (request: { url: string }) => store.get(request.url)?.clone(),
    delete: async (request: { url: string }) => store.delete(request.url),
  };
  const code = embedServiceWorkerOfflineStyles(readFileSync(resolve(uiRoot, "public/sw.js"), "utf8"), readFileSync(resolve(uiRoot, "src/index.css"), "utf8"))
    .replace("__PAPERCLIP_BUILD_ID__", "built");
  new Function("self", "caches", "fetch", code)({
    addEventListener: (type: string, listener: (event: unknown) => void) => listeners.set(type, listener),
    skipWaiting() {}, clients: { claim() {} }, location: { origin: ORIGIN },
  }, { open: async () => cache, keys: async () => ["built"], delete: async () => true }, () => answer());
  return async (request: { url: string; mode: string; destination?: string }, server: () => Promise<Response>) => {
    answer = server;
    let given: Promise<Response> | undefined;
    listeners.get("fetch")!({ request: { method: "GET", ...request }, respondWith: (response: Promise<Response>) => { given = response; }, waitUntil() {} });
    return given === undefined ? undefined : await given;
  };
}
const status = (code: number) => async () => new Response("<h1>Bad gateway</h1>", { status: code, headers: { "Content-Type": "text/html" } });
const code = { url: CODE, mode: "cors", destination: "script" };

describe.each([502, 503, 504])("while the front door answers %i in the server's place", away => {
  it("gives a build file from the stored copy", async () => {
    const ask = worker();
    await ask(code, async () => new Response("export const a = 1;"));
    const response = await ask(code, status(away));
    expect(response!.status).toBe(200);
    expect(await response!.text()).toBe("export const a = 1;");
  });

  it("leaves a build file it never stored, a picture and an embedded page as answered", async () => {
    const ask = worker();
    for (const request of [code, { url: `${ORIGIN}/brands/logo.png`, mode: "no-cors", destination: "image" }, { url: `${ORIGIN}/embedded`, mode: "navigate", destination: "iframe" }]) {
      expect((await ask(request, status(away)))!.status).toBe(away);
    }
  });

  it("gives a whole page that waits for the server", async () => {
    const response = (await worker()({ url: `${ORIGIN}/ACME/chats/1`, mode: "navigate", destination: "document" }, status(away)))!;
    expect(response.headers.get("cache-control")).toBe("no-store");
    const page = await response.text();
    // The same words as where only a part of the app is missing.
    for (const words of Object.values(SERVER_AWAY_TEXT)) expect(page).toContain(words);
    expect(page).not.toMatch(/<svg|<button|__PAPERCLIP_|Bad gateway/);
    expect(page.replace(/<style>[\s\S]*?<\/style>|<script>[\s\S]*?<\/script>|<[^>]*>/g, "")).not.toMatch(/paperclip/i);
  });
});

it("leaves a page and a build file that are really gone alone", async () => {
  const ask = worker();
  await ask(code, async () => new Response("export const a = 1;"));
  expect((await ask(code, status(404)))!.status).toBe(404);
  expect((await ask({ url: `${ORIGIN}/ACME`, mode: "navigate", destination: "document" }, status(404)))!.status).toBe(404);
});

describe("a page that misses a build file", () => {
  const missing = () => new TypeError(`Failed to fetch dynamically imported module: ${CODE}`);
  const memory = (values = new Map<string, string>()) => ({ getItem: (key: string) => values.get(key) ?? null, setItem: (key: string, value: string) => { values.set(key, value); } });
  let up: boolean, asked: number, reload: ReturnType<typeof vi.fn<() => void>>;
  beforeEach(() => { vi.useFakeTimers(); up = false; asked = 0; reload = vi.fn<() => void>(); });
  afterEach(() => vi.useRealTimers());
  const open = (storage = memory()) => {
    const recovery = createChunkLoadRecovery({ storage: () => storage, reload, navigationEvents: null, unloadEvents: null, serverAnswers: async () => { asked += 1; return up; } });
    recovery.startChunkLoadRecovery(new EventTarget() as unknown as Window);
    return recovery;
  };

  it("stays as it is until the server answers, and reloads then", async () => {
    const recovery = open(), error = missing();
    expect(recovery.reloadForChunkLoadError(error)).toBe(true);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(reload).not.toHaveBeenCalled();
    expect(asked).toBeLessThanOrEqual(30_000 / SERVER_ASK_MS + 1);
    expect(recovery.readChunkLoadRecoveryOutcome(error)).toBe("reload_pending");
    up = true;
    await vi.advanceTimersByTimeAsync(SERVER_ASK_MS);
    expect(reload).toHaveBeenCalledTimes(1);
  });

  it("ends in the error page when the server answers and the file still cannot be loaded, and at once for a fault of the page", async () => {
    const storage = memory();
    // It waited for the server first; the pages after it find the server there and the file still missing.
    open(storage).reloadForChunkLoadError(missing());
    await vi.advanceTimersByTimeAsync(60_000);
    expect(reload).not.toHaveBeenCalled();
    up = true;
    await vi.advanceTimersByTimeAsync(SERVER_ASK_MS);
    for (const delay of RELOAD_DELAYS_MS.slice(1)) {
      expect(open(storage).reloadForChunkLoadError(missing())).toBe(true);
      await vi.advanceTimersByTimeAsync(delay);
    }
    expect(reload).toHaveBeenCalledTimes(RELOAD_DELAYS_MS.length);
    // Not taken on any more: the boundary shows the error and its button.
    expect(open(storage).reloadForChunkLoadError(missing())).toBe(false);
    up = false;
    expect(open().reloadForChunkLoadError(new TypeError("Cannot read properties of undefined"))).toBe(false);
  });

  it("reloads at once when the server is there and only the file is gone", async () => {
    up = true;
    open().reloadForChunkLoadError(missing());
    await vi.advanceTimersByTimeAsync(0);
    expect(reload).toHaveBeenCalledTimes(1);
  });

  it("goes on asking for a server that stays away long, and shows no error", async () => {
    const recovery = open(), error = missing(), told = vi.fn();
    recovery.reloadForChunkLoadError(error);
    recovery.onChunkLoadReloadAbandoned(told);
    await vi.advanceTimersByTimeAsync(10 * 60_000);
    expect(reload).not.toHaveBeenCalled();
    expect(told).not.toHaveBeenCalled();
    up = true;
    await vi.advanceTimersByTimeAsync(SERVER_ASK_MS);
    expect(reload).toHaveBeenCalledTimes(1);
  });

  it("does not reload once the person has gone elsewhere", async () => {
    const recovery = open();
    recovery.reloadForChunkLoadError(missing());
    await vi.advanceTimersByTimeAsync(SERVER_ASK_MS * 2);
    expect(recovery.cancelPendingChunkLoadReload()).toBe(true);
    up = true;
    await vi.advanceTimersByTimeAsync(60_000);
    expect(reload).not.toHaveBeenCalled();
  });

  it("still waits longer before each further reload", async () => {
    up = true;
    const storage = memory();
    for (const [index, delay] of RELOAD_DELAYS_MS.entries()) {
      open(storage).reloadForChunkLoadError(missing());
      if (delay) { await vi.advanceTimersByTimeAsync(delay - 1); expect(reload).toHaveBeenCalledTimes(index); }
      await vi.advanceTimersByTimeAsync(1);
      expect(reload).toHaveBeenCalledTimes(index + 1);
    }
  });
});
