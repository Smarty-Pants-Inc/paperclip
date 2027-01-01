// Only controller disk work needs a slot. Capturing on the sandbox and the
// unchanged-manifest shortcut happen before admission. No database lock is
// taken to wait for capacity; a process exit returns all its slots.
const FINAL_SAVE_BUDGET_MS = 890_000;
const RESERVE_FOR_IO_MS = 157_000;
type Release = () => void;
const waiting = new Set<() => void>();
let active = 0;

/** From this size on a save needs a slot. */
export function largeWorkspaceSaveBytes() {
  const raw = process.env.PAPERCLIP_LARGE_WORKSPACE_SAVE_BYTES ?? "500000000";
  if (!/^[1-9]\d*$/.test(raw) || !Number.isSafeInteger(Number(raw))) {
    throw new Error("PAPERCLIP_LARGE_WORKSPACE_SAVE_BYTES must be a positive integer");
  }
  return Number(raw);
}

function limit() {
  const raw = process.env.PAPERCLIP_LARGE_WORKSPACE_SAVE_CONCURRENCY ?? "1";
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(Number(raw))) {
    throw new Error("PAPERCLIP_LARGE_WORKSPACE_SAVE_CONCURRENCY must be a nonnegative integer");
  }
  return Number(raw);
}

function takeSlot(): Release {
  active++;
  return () => {
    active--;
    waiting.values().next().value?.();
  };
}

/** A queued save spends the original turn's budget, not a fresh timeout
 * per waiter. Leave one normal save's time for I/O. Expiry is a failed,
 * retryable save, never permission to skip the save or publish late. */
export async function admitWorkspaceSave(byteSize: number, started: number) {
  if (byteSize <= largeWorkspaceSaveBytes()) return;
  const capacity = limit();
  if (!capacity) return;
  const deadline = started + FINAL_SAVE_BUDGET_MS;
  const timeout = () => new Error("remote_workspace_save_admission_timeout");
  const queuedAt = performance.now();
  const release = active < capacity ? takeSlot() : await new Promise<Release>((resolve, reject) => {
    const latest = deadline - RESERVE_FOR_IO_MS;
    if (queuedAt >= latest) return reject(timeout());
    const grant = () => {
      clearTimeout(timer);
      waiting.delete(grant);
      if (performance.now() >= latest) {
        reject(timeout());
        waiting.values().next().value?.();
      } else resolve(takeSlot());
    };
    const timer = setTimeout(() => { waiting.delete(grant); reject(timeout()); }, Math.ceil(latest - queuedAt));
    waiting.add(grant);
  });
  let held = true;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(timeout()), Math.max(0, Math.ceil(deadline - performance.now())));
  return {
    waitMs: Math.round(performance.now() - queuedAt),
    signal: controller.signal,
    check() { if (performance.now() >= deadline) throw timeout(); },
    downloadBudget() {
      // The plugin RPC adds 30 seconds for its response and cleanup.
      const remaining = Math.floor(deadline - performance.now()) - 30_000;
      if (remaining <= 0) throw timeout();
      return remaining;
    },
    release() {
      if (!held) return;
      held = false;
      clearTimeout(timer);
      release();
    },
  };
}
