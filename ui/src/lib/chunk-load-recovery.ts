import { DEVICE_STORAGE_KEYS } from "@/lib/device-storage";
// Holds the bare start time of the guard window. Builds without retries read
// this key too, so it keeps their single-reload guard working during a deploy.
const RELOAD_AT_KEY = DEVICE_STORAGE_KEYS.chunkLoadReloadAt;
// Holds "<window start>:<attempts>"; it only counts for the matching window.
const RELOAD_ATTEMPTS_KEY = DEVICE_STORAGE_KEYS.chunkLoadReloadAttempts;
const RELOAD_GUARD_MS = 5 * 60 * 1000;
export const RELOAD_ABANDONED_MS = 10_000;
export const RELOAD_NAVIGATION_MAX_MS = 60_000;
// During a deploy, old and new servers can both answer for a few seconds, so a
// freshly reloaded page can still miss a chunk. Each retry in the guard window
// waits longer for the rollout to settle; after the last one the error shows.
export const RELOAD_DELAYS_MS = [0, 2_000, 5_000];

// Fork: how often a page asks for the server before it reloads itself.
export const SERVER_ASK_MS = 2_000;

const CHUNK_LOAD_ERROR_PATTERNS = [
  /^Unable to preload CSS for /,
  /^Failed to fetch dynamically imported module/,
  /^error loading dynamically imported module/,
  /^Importing a module script failed/,
];

export function isChunkLoadError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  return CHUNK_LOAD_ERROR_PATTERNS.some((pattern) => pattern.test(error.message));
}

type ReloadStorage = Pick<Storage, "getItem" | "setItem">;
type ReloadEventSource = Pick<EventTarget, "addEventListener" | "removeEventListener">;

/**
 * Why a chunk-load error did or did not lead to a page reload. Error reports
 * carry it so a report can tell which recovery step gave up.
 */
export type ChunkLoadRecoveryOutcome =
  | "reload_pending"
  | "reload_abandoned"
  | "reload_blocked"
  | "reload_stalled"
  | "reload_stopped"
  | "reload_cancelled"
  | "retries_exhausted"
  | "storage_unavailable"
  | "disabled_after_abandon"
  | "offline";

function isPositiveTime(value: number): boolean {
  return Number.isFinite(value) && value > 0;
}

function readAttempts(raw: string | null, windowStartedAt: number): number {
  const [startedAt, attempts] = (raw ?? "").split(":").map(Number);
  // A window started by an older build has no count yet; its reload was the first.
  if (startedAt !== windowStartedAt || !Number.isInteger(attempts) || attempts! < 1) return 1;
  return attempts!;
}

type ChunkLoadRecoveryOptions = {
  storage?: () => ReloadStorage | null;
  reload?: () => void;
  now?: () => number;
  isOnline?: () => boolean;
  navigationEvents?: ReloadEventSource | null;
  unloadEvents?: ReloadEventSource | null;
  /** Fork: whether the server answers. While it does not, a reload would replace the page by the front door's error. */
  serverAnswers?: () => Promise<boolean>;
};

type ReloadNavigation = "unknown" | "started" | "blocked";

function browserNavigation(): ReloadEventSource | null {
  try {
    const navigation = (globalThis as { navigation?: unknown }).navigation;
    return navigation instanceof EventTarget ? navigation : null;
  } catch {
    return null;
  }
}

function browserSessionStorage(): ReloadStorage | null {
  try {
    return window.sessionStorage;
  } catch {
    return null;
  }
}

/** Fork. An answer in the server's place: the front door's (502 to 504), or Cloudflare's when the whole machine or its tunnel is
 * away (520 to 530). public/sw.js has the same rule. */
export const serverAway = (status: number) => (status >= 502 && status <= 504) || (status >= 520 && status <= 530);

export async function browserServerAnswers(): Promise<boolean> {
  try {
    const { status } = await fetch("/api/health", { cache: "no-store", signal: AbortSignal.timeout(SERVER_ASK_MS * 5) });
    return !serverAway(status);
  } catch {
    return false;
  }
}

export function createChunkLoadRecovery(options: ChunkLoadRecoveryOptions = {}) {
  const readStorage = options.storage ?? browserSessionStorage;
  const reload = options.reload ?? (() => window.location.reload());
  const now = options.now ?? Date.now;
  const isOnline = options.isOnline ?? (() => typeof navigator === "undefined" || navigator.onLine !== false);
  const navigationEvents = options.navigationEvents !== undefined ? options.navigationEvents : browserNavigation();
  const unloadEvents = options.unloadEvents !== undefined
    ? options.unloadEvents
    : typeof window === "undefined" ? null : window;
  let reloading = false;
  // A reload that never left this document (cancelled, blocked or stalled)
  // is not retried from the same document within the guard window.
  let abandoned: { at: number; outcome: ChunkLoadRecoveryOutcome } | null = null;
  let pendingReloadTimer: ReturnType<typeof setTimeout> | null = null;
  let abandonTimer: ReturnType<typeof setTimeout> | null = null;
  // Asked from the moment the app starts the recovery on.
  let serverAnswers: (() => Promise<boolean>) | undefined;
  let askingForServer: symbol | null = null;
  let navigation: ReloadNavigation = "unknown";
  let stopWatchingNavigation: (() => void) | null = null;
  const abandonedListeners = new Set<() => void>();
  const outcomes = new WeakMap<Error, ChunkLoadRecoveryOutcome>();
  const priorOutcomes = new WeakMap<Error, ChunkLoadRecoveryOutcome>();
  const waitingErrors = new Set<Error>();

  function settleWaitingErrors(outcome: ChunkLoadRecoveryOutcome) {
    for (const error of waitingErrors) outcomes.set(error, outcome);
    waitingErrors.clear();
  }

  function giveUp(error: Error, outcome: ChunkLoadRecoveryOutcome): false {
    outcomes.set(error, outcome);
    return false;
  }

  function waitForReload(error: Error): true {
    outcomes.set(error, "reload_pending");
    waitingErrors.add(error);
    return true;
  }

  function watchNavigation() {
    stopWatchingNavigation?.();
    navigation = "unknown";
    const stops: Array<() => void> = [];
    const listen = (source: ReloadEventSource | null, type: string, listener: (event: Event) => void) => {
      if (!source) return;
      try {
        source.addEventListener(type, listener);
        stops.push(() => source.removeEventListener(type, listener));
      } catch {
        return;
      }
    };
    const onStopped = () => {
      if (reloading) abandonReload("reload_stopped");
    };
    const onNavigate = (event: Event) => {
      if ((event as Event & { navigationType?: unknown }).navigationType !== "reload") return;
      if (event.defaultPrevented) {
        navigation = "blocked";
        return;
      }
      if (navigation === "unknown") navigation = "started";
      const signal: unknown = (event as Event & { signal?: unknown }).signal;
      if (signal instanceof EventTarget) listen(signal, "abort", onStopped);
    };
    const onBeforeUnload = () => {
      if (navigation === "unknown") navigation = "started";
    };
    listen(navigationEvents, "navigate", onNavigate);
    listen(unloadEvents, "beforeunload", onBeforeUnload);
    stopWatchingNavigation = () => {
      stopWatchingNavigation = null;
      for (const stop of stops) stop();
    };
  }

  function startReload() {
    watchNavigation();
    reload();
  }

  /** Reloads once the server answers, however long that takes. The time spent waiting does not count: the guard window begins again with
   * this reload and its `attempts`, or an outage longer than the window would allow another round of reloads. */
  async function reloadWhenServerAnswers(answers: () => Promise<boolean>, attempts: number) {
    const asking = askingForServer = Symbol("asking for the server");
    while (!(await answers())) {
      if (askingForServer !== asking) return;
      await new Promise<void>((resolve) => { globalThis.setTimeout(resolve, SERVER_ASK_MS); });
      if (askingForServer !== asking) return;
    }
    if (askingForServer !== asking) return;
    askingForServer = null;
    try {
      const at = now(), storage = readStorage();
      storage?.setItem(RELOAD_AT_KEY, String(at));
      storage?.setItem(RELOAD_ATTEMPTS_KEY, `${at}:${attempts}`);
    } catch { /* The count from before the wait stays. */ }
    abandonTimer = globalThis.setTimeout(checkReload, RELOAD_ABANDONED_MS);
    startReload();
  }

  function checkReload() {
    if (navigation === "started") {
      abandonTimer = globalThis.setTimeout(
        () => abandonReload("reload_stalled"),
        RELOAD_NAVIGATION_MAX_MS - RELOAD_ABANDONED_MS,
      );
      return;
    }
    abandonReload(navigation === "blocked" ? "reload_blocked" : "reload_abandoned");
  }

  function abandonReload(outcome: ChunkLoadRecoveryOutcome) {
    if (abandonTimer !== null) globalThis.clearTimeout(abandonTimer);
    abandonTimer = null;
    stopWatchingNavigation?.();
    reloading = false;
    abandoned = { at: now(), outcome };
    settleWaitingErrors(outcome);
    const listeners = [...abandonedListeners];
    abandonedListeners.clear();
    for (const listener of listeners) listener();
  }

  function reloadForChunkLoadError(error: unknown): boolean {
    if (!isChunkLoadError(error)) return false;
    // isChunkLoadError accepts Error instances only.
    const chunkError = error as Error;
    priorOutcomes.delete(chunkError);
    if (!isOnline()) return giveUp(chunkError, "offline");
    if (reloading) return waitForReload(chunkError);
    const at = now();
    if (abandoned && at - abandoned.at < RELOAD_GUARD_MS) {
      priorOutcomes.set(chunkError, abandoned.outcome);
      return giveUp(chunkError, "disabled_after_abandon");
    }
    abandoned = null;
    const storage = readStorage();
    if (!storage) return giveUp(chunkError, "storage_unavailable");
    let delayMs: number, attempts: number;
    try {
      const startedAt = Number(storage.getItem(RELOAD_AT_KEY));
      const inWindow = isPositiveTime(startedAt) && at - startedAt < RELOAD_GUARD_MS;
      const attempt = inWindow ? readAttempts(storage.getItem(RELOAD_ATTEMPTS_KEY), startedAt) : 0;
      if (attempt >= RELOAD_DELAYS_MS.length) return giveUp(chunkError, "retries_exhausted");
      delayMs = RELOAD_DELAYS_MS[attempt]!;
      const windowStartedAt = inWindow ? startedAt : at;
      if (!inWindow) storage.setItem(RELOAD_AT_KEY, String(windowStartedAt));
      attempts = attempt + 1;
      storage.setItem(RELOAD_ATTEMPTS_KEY, `${windowStartedAt}:${attempts}`);
    } catch {
      return giveUp(chunkError, "storage_unavailable");
    }
    reloading = true;
    waitForReload(chunkError);
    const answers = serverAnswers;
    if (answers) {
      if (delayMs > 0) {
        pendingReloadTimer = globalThis.setTimeout(() => {
          pendingReloadTimer = null;
          void reloadWhenServerAnswers(answers, attempts);
        }, delayMs);
      } else {
        void reloadWhenServerAnswers(answers, attempts);
      }
      return true;
    }
    abandonTimer = globalThis.setTimeout(checkReload, delayMs + RELOAD_ABANDONED_MS);
    if (delayMs > 0) {
      pendingReloadTimer = globalThis.setTimeout(() => {
        pendingReloadTimer = null;
        startReload();
      }, delayMs);
    } else {
      startReload();
    }
    return true;
  }

  // Stops a delayed retry that has not started yet, for example when the user
  // navigates away from the failed route. A started reload cannot be stopped.
  // Fork: with `error`, only that part is given up; the reload stays while another missing part still waits for it.
  function cancelPendingChunkLoadReload(error?: unknown): boolean {
    if (pendingReloadTimer === null && askingForServer === null) return false;
    if (error instanceof Error) {
      if (waitingErrors.delete(error)) outcomes.set(error, "reload_cancelled");
      if (waitingErrors.size > 0) return false;
    }
    if (pendingReloadTimer !== null) globalThis.clearTimeout(pendingReloadTimer);
    pendingReloadTimer = null;
    askingForServer = null;
    if (abandonTimer !== null) globalThis.clearTimeout(abandonTimer);
    abandonTimer = null;
    reloading = false;
    abandonedListeners.clear();
    settleWaitingErrors("reload_cancelled");
    return true;
  }

  /** The recovery decision recorded for this exact error, if it was a chunk-load error. */
  function readChunkLoadRecoveryOutcome(error: unknown): ChunkLoadRecoveryOutcome | undefined {
    return error instanceof Error ? outcomes.get(error) : undefined;
  }

  function readChunkLoadRecoveryPriorOutcome(error: unknown): ChunkLoadRecoveryOutcome | undefined {
    return error instanceof Error ? priorOutcomes.get(error) : undefined;
  }

  function onChunkLoadReloadAbandoned(listener: () => void): () => void {
    if (!reloading) {
      listener();
      return () => {};
    }
    abandonedListeners.add(listener);
    return () => {
      abandonedListeners.delete(listener);
    };
  }

  function startChunkLoadRecovery(target: Pick<Window, "addEventListener" | "removeEventListener"> = window) {
    serverAnswers = options.serverAnswers;
    const onPreloadError = (event: Event) => {
      const payload = (event as Event & { payload?: unknown }).payload;
      if (!isOnline()) {
        reloadForChunkLoadError(payload);
        event.preventDefault();
        return;
      }
      // Fork: this event also comes for a part that was only fetched ahead. While the server is away it is no reason to reload:
      // nothing on the page is missing, and a later reload would come over whatever the person does by then. A part that is
      // really asked for reaches its boundary, which waits for the server and reloads.
      const answers = serverAnswers;
      if (!answers || !isChunkLoadError(payload)) { reloadForChunkLoadError(payload); return; }
      void answers().then((up) => { if (up) reloadForChunkLoadError(payload); });
    };
    target.addEventListener("vite:preloadError", onPreloadError);
    return () => target.removeEventListener("vite:preloadError", onPreloadError);
  }

  return {
    reloadForChunkLoadError,
    cancelPendingChunkLoadReload,
    onChunkLoadReloadAbandoned,
    readChunkLoadRecoveryOutcome,
    readChunkLoadRecoveryPriorOutcome,
    startChunkLoadRecovery,
  };
}

const browserRecovery = createChunkLoadRecovery({ serverAnswers: browserServerAnswers });

export const reloadForChunkLoadError = browserRecovery.reloadForChunkLoadError;
export const cancelPendingChunkLoadReload = browserRecovery.cancelPendingChunkLoadReload;
export const onChunkLoadReloadAbandoned = browserRecovery.onChunkLoadReloadAbandoned;
export const readChunkLoadRecoveryOutcome = browserRecovery.readChunkLoadRecoveryOutcome;
export const readChunkLoadRecoveryPriorOutcome = browserRecovery.readChunkLoadRecoveryPriorOutcome;
export const startChunkLoadRecovery = browserRecovery.startChunkLoadRecovery;
