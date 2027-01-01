export const RUNNER_API_RESPONSE_MAX_BYTES = 1024 * 1024 * 1024;
export const RUNNER_API_RESPONSE_RUN_MAX_BYTES = 4 * RUNNER_API_RESPONSE_MAX_BYTES;
export const RUNNER_API_RESPONSE_DEADLINE_MS = 10 * 60_000;
export function runnerApiCompanyCaptureMaxBytes(): number {
  const configured = Number(process.env.PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES);
  return Number.isSafeInteger(configured) && configured >= RUNNER_API_RESPONSE_MAX_BYTES
    ? configured : 20 * RUNNER_API_RESPONSE_MAX_BYTES;
}

/** Cleanup failure must keep the durable reservation for possible orphan bytes. */
export class RunnerApiResponseCleanupError extends Error {
  constructor(cause: unknown) { super("Failed to remove captured API response", { cause }); }
}

export class RunnerApiResponseLimitError extends Error {
  constructor(readonly code: string, message: string) { super(message); }
}

export const RUNNER_API_CAPTURE_BUSY = "api_response_capture_busy";
/** Fork: a read waits as long as a finished action's result does. A refused one only comes back as the next try. */
export const RUNNER_API_CAPTURE_WAIT_MS = 30_000;
/** With the three that are being read, twenty reads of a company at the same moment. */
export const RUNNER_API_COMPANY_CAPTURE_WAITERS = 17;
export const RUNNER_API_CAPTURE_RETRY_AFTER_SECONDS = "2";
/**
 * Fork: the result of a completed action waits for a slot, because the action cannot be repeated to get it. The result
 * is in memory while it waits, so these waits have bounds of their own, per server process. Bytes are of its JSON.
 */
export const RUNNER_COMPLETED_RESULT_LIMITS = {
  waitMs: 30_000,
  // Three are saved at once and a slow save takes about 3 s, so the 16th still gets its slot within waitMs.
  companyResults: 16,
  // Twice a company's share, like the slots: the burst of one company leaves room for another.
  processResults: 32,
  // Twelve of the largest results of a remote tool (1 MB, carried twice). A larger one is saved if a slot is free.
  companyBytes: 24 * 1024 * 1024,
  // Twice a company's share, for the same reason.
  processBytes: 48 * 1024 * 1024,
};
/** Fork: how long the upload of such a result may take. Together with the wait it stays below a provider's own limit for one call. */
export const RUNNER_COMPLETED_RESULT_UPLOAD_MS = 60_000;

// One company never takes all of them: two are left for the others. A save holds the largest size there is until it knows
// its own, and a run may hold four such sizes with all that it has saved. A fourth at once would be told that the run is full.
const PROCESS_CAPTURE_SLOTS = 5;
export const RUNNER_API_COMPANY_CAPTURE_SLOTS = 3;
const PROCESS_CAPTURE_WAITERS = 2 * RUNNER_API_COMPANY_CAPTURE_WAITERS;

function captureBusy() {
  return new RunnerApiResponseLimitError(RUNNER_API_CAPTURE_BUSY, "Large API response capture is busy. Wait for another capture to finish before retrying a read.");
}

// Hold a slot until the temporary file is removed, including storage upload.
// These limits are per server process; the run byte budget is database-backed.
const activeByCompany = new Map<string, number>();
const waiters = new Set<{ companyId: string; completedBytes?: number; admit: () => boolean }>();
let active = 0;
function tryAcquireSlot(companyId: string): (() => void) | undefined {
  const companyActive = activeByCompany.get(companyId) ?? 0;
  if (active >= PROCESS_CAPTURE_SLOTS || companyActive >= RUNNER_API_COMPANY_CAPTURE_SLOTS) return;
  active++;
  activeByCompany.set(companyId, companyActive + 1);
  let released = false;
  return () => {
    if (released) return;
    released = true;
    active--;
    const remaining = activeByCompany.get(companyId)! - 1;
    if (remaining) activeByCompany.set(companyId, remaining);
    else activeByCompany.delete(companyId);
    // Fork: the result of a finished action goes before the reads, however many came earlier: a read can be sent again.
    for (const waiter of [...waiters].sort((one, other) => Number(one.completedBytes === undefined) - Number(other.completedBytes === undefined))) {
      if (waiter.admit()) break;
    }
  };
}

export function acquireRunnerApiResponseSlot(companyId: string): () => void {
  const release = tryAcquireSlot(companyId);
  if (!release) throw captureBusy();
  return release;
}

// Fork: a completed action's result (completedBytes) and a read, which can be sent again, have separate bounds.
// Beyond them the caller answers at once.
export async function waitForRunnerApiResponseSlot(companyId: string, signal: AbortSignal, onWait?: () => void, completedBytes?: number): Promise<() => void> {
  signal.throwIfAborted();
  const release = tryAcquireSlot(companyId);
  if (release) return release;
  const limits = RUNNER_COMPLETED_RESULT_LIMITS;
  const completedAction = completedBytes !== undefined;
  const alike = [...waiters].filter(waiter => (waiter.completedBytes !== undefined) === completedAction);
  const ofCompany = alike.filter(waiter => waiter.companyId === companyId);
  const bytesWith = (others: typeof alike) => others.reduce((sum, waiter) => sum + (waiter.completedBytes ?? 0), completedBytes ?? 0);
  if (completedAction
    ? alike.length >= limits.processResults || ofCompany.length >= limits.companyResults
      || bytesWith(alike) > limits.processBytes || bytesWith(ofCompany) > limits.companyBytes
    : alike.length >= PROCESS_CAPTURE_WAITERS || ofCompany.length >= RUNNER_API_COMPANY_CAPTURE_WAITERS) throw captureBusy();
  onWait?.();

  const waitMs = completedAction ? limits.waitMs : RUNNER_API_CAPTURE_WAIT_MS;
  const expiresAt = performance.now() + waitMs;
  return new Promise((resolve, reject) => {
    const finish = () => {
      waiters.delete(waiter);
      clearTimeout(timeout);
      signal.removeEventListener("abort", abort);
    };
    const abort = () => { finish(); reject(signal.reason); };
    const expire = () => { finish(); reject(captureBusy()); };
    const waiter = {
      companyId,
      completedBytes,
      admit: () => {
        if (performance.now() >= expiresAt) { expire(); return false; }
        const release = tryAcquireSlot(companyId);
        if (!release) return false;
        finish();
        resolve(release);
        return true;
      },
    };
    const timeout = setTimeout(expire, waitMs);
    waiters.add(waiter);
    signal.addEventListener("abort", abort, { once: true });
  });
}

export class RunnerApiCaptureReservationReclaimedError extends Error {
  constructor() { super("The saved API response expired before it could be stored. Run the read again."); }
}
