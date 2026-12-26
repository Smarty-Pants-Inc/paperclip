export class ToolDiscoveryBusyError extends Error {
  constructor() {
    super("Tool discovery is busy. Retry shortly.");
    this.name = "ToolDiscoveryBusyError";
  }
}

/** Fork: `wait` joins the FIFO queue past its limit; for bounded in-process callers such as session bootstraps. */
export type ToolDiscoveryAdmission = { wait?: boolean };

/** Limits whole listings, including catalog reads, across gateway service instances. */
export function createToolDiscoveryScheduler(concurrency = 2, queueLimit = 32) {
  function assertLimits(concurrency: number, queueLimit: number) {
    if (!Number.isInteger(concurrency) || concurrency < 1 || !Number.isInteger(queueLimit) || queueLimit < 0) {
      throw new Error("Invalid tool discovery scheduler limits");
    }
  }
  assertLimits(concurrency, queueLimit);
  let active = 0;
  const queue: Array<{ start: () => void }> = [];
  function drain() {
    while (active < concurrency && queue.length > 0) {
      active += 1;
      queue.shift()!.start();
    }
  }
  function run<T>(work: () => Promise<T>, signal?: AbortSignal, admission?: ToolDiscoveryAdmission): Promise<T> {
    if (signal?.aborted) return Promise.reject(signal.reason);
    if (admission?.wait !== true && active >= concurrency && queue.length >= queueLimit) {
      return Promise.reject(new ToolDiscoveryBusyError());
    }
    return new Promise<T>((resolve, reject) => {
      const job = {
        start() {
          signal?.removeEventListener("abort", abort);
          // Do not free a slot on abort until already-started reads settle.
          Promise.resolve().then(() => {
            signal?.throwIfAborted();
            return work();
          }).then(resolve, reject).finally(() => {
            active -= 1;
            drain();
          });
        },
      };
      function abort() {
        const index = queue.indexOf(job);
        if (index < 0) return;
        queue.splice(index, 1);
        reject(signal!.reason);
      }
      queue.push(job);
      signal?.addEventListener("abort", abort, { once: true });
      drain();
    });
  }
  /**
   * Fork: apply the server's startup settings to the process scheduler. A limit the
   * configuration leaves unset keeps its current value, so a partial configuration
   * (as startup tests build it) cannot fail server startup.
   */
  function configure(limits: { concurrency?: number; queueLimit?: number }) {
    const next = {
      concurrency: limits.concurrency ?? concurrency,
      queueLimit: limits.queueLimit ?? queueLimit,
    };
    assertLimits(next.concurrency, next.queueLimit);
    ({ concurrency, queueLimit } = next);
    drain();
  }
  return { run, configure };
}

export const toolDiscoveryScheduler = createToolDiscoveryScheduler();

/** Fork: what the server looks up for itself at a run's start waits here, so it never fills or finds full the agents' own line. */
export const serverStepDiscoveryScheduler = createToolDiscoveryScheduler();
