import { createRequire } from "node:module";
import type { Server } from "node:net";
import { clearTimeout, setTimeout } from "node:timers";
import { promisify } from "node:util";
import { logger } from "../middleware/logger.js";

const residentMiB = () => Math.round(process.memoryUsage.rss() / 2 ** 20);

/** Process-local maintenance, not a delivery queue: no database work or wakeups for a sleeping server. */
export function startMallocTrim(listener: Pick<Server, "listening">): () => void {
  const requested = Number(process.env.PAPERCLIP_MALLOC_TRIM_INTERVAL_MS);
  if (!Number.isFinite(requested) || requested <= 0) return () => {};
  // Node reduces an overflowing delay to 1 ms.
  const intervalMs = Math.min(2_147_483_647, Math.max(1_000, Math.trunc(requested)));

  let trim: (pad: number) => Promise<number>;
  try {
    const koffi = createRequire(import.meta.url)("koffi");
    // Resolve the symbol in this process, not a second copy of libc. Koffi's async entry runs on libuv's pool.
    const mallocTrim = koffi.load(null).func("int malloc_trim(size_t pad)");
    trim = promisify<number, number>(mallocTrim.async);
  } catch (err) {
    logger.warn({ err }, "malloc trim could not be loaded; continuing without it");
    return () => {};
  }

  async function trimOnce() {
    const beforeMiB = residentMiB();
    const start = performance.now();
    let error: unknown;
    try {
      await trim(0); // A return value of zero just means there were no pages to release.
    } catch (err) {
      error = err;
    }
    const ms = Math.round(performance.now() - start);
    const mallocTrim = { ms, beforeMiB, afterMiB: residentMiB() };
    if (error) logger.warn({ err: error, mallocTrim }, "malloc trim");
    else logger.info({ mallocTrim }, "malloc trim");
  }

  let stopped = false;
  const timer = setTimeout(async () => {
    // The listener stops accepting connections before its last socket drains and 'close' fires.
    if (stopped || !listener.listening) return;
    try {
      await trimOnce();
    } catch (err) {
      // A failed RSS read must not turn optional maintenance into an unhandled rejection.
      logger.warn({ err }, "could not measure malloc trim");
    } finally {
      // Restart only after completion, unless stopped during the call.
      if (!stopped && listener.listening) timer.refresh();
    }
  }, intervalMs).unref();

  return () => {
    stopped = true;
    clearTimeout(timer);
  };
}
