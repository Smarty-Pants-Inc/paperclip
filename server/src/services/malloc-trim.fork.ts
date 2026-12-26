import { createRequire } from "node:module";
import { logger } from "../middleware/logger.js";

/**
 * Fork. The server's C library (glibc) keeps much of the memory that was freed to it. With
 * PAPERCLIP_MALLOC_TRIM_INTERVAL_MS set, the server gives those pages back to the system at that interval, and logs for
 * each call how long it took and the process's resident memory before and after. Off when unset; then koffi, which makes
 * the call, is not loaded. It reads and changes nothing but this process's free memory, so it keeps neither the database
 * nor the process awake. Returns the function that stops it.
 */
export function startMallocTrim(): () => void {
  const set = Number(process.env.PAPERCLIP_MALLOC_TRIM_INTERVAL_MS);
  if (!(set > 0)) return () => {};
  let trim: () => Promise<number>;
  try {
    const koffi = createRequire(import.meta.url)("koffi") as typeof import("koffi");
    const mallocTrim = koffi.load("libc.so.6").func("int malloc_trim(size_t pad)");
    // On a thread of libuv's pool: glibc locks one arena after another, so the main thread waits only for the arena
    // that it needs, and never longer than the call takes.
    trim = () => new Promise((resolve, reject) => {
      mallocTrim.async(0, (err: unknown, result: number) => { if (err) reject(err); else resolve(result); });
    });
  } catch (err) {
    logger.warn({ err }, "malloc trim is on, but the call could not be loaded; the server goes on without it");
    return () => {};
  }
  // A timer cannot wait longer than 2^31-1 ms: Node would run it every millisecond instead.
  const intervalMs = Math.min(2 ** 31 - 1, Math.max(1_000, set));
  const residentMiB = () => Math.round(process.memoryUsage.rss() / 2 ** 20);
  let stopped = false;
  let timer: ReturnType<typeof setTimeout>;
  // One pending unref'd timeout, armed again after each call, so that two calls never overlap.
  const arm = () => {
    timer = setTimeout(async () => {
      try {
        const beforeMiB = residentMiB();
        const from = performance.now();
        await trim();
        const ms = Math.round(performance.now() - from);
        logger.info({ mallocTrim: { ms, beforeMiB, afterMiB: residentMiB() } }, "malloc trim");
      } catch (err) {
        logger.warn({ err }, "malloc trim failed");
      }
      if (!stopped) arm();
    }, intervalMs);
    (timer as Partial<NodeJS.Timeout>).unref?.();
  };
  arm();
  return () => {
    stopped = true;
    clearTimeout(timer);
  };
}
