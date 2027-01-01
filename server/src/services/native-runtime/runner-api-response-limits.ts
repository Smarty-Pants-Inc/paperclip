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
// Keep a full burst of sixteen from one run and leave another eight places for its neighbors.
export const RUNNER_API_RUN_CAPTURE_WAITERS = 16;
export const RUNNER_API_COMPANY_CAPTURE_WAITERS = 24;
const PROCESS_CAPTURE_WAITERS = 2 * RUNNER_API_COMPANY_CAPTURE_WAITERS;
export const RUNNER_API_CAPTURE_RETRY_AFTER_SECONDS = "2";
/**
 * Fork: the result of a completed action waits for a slot, because the action cannot be repeated to get it. The result
 * is in memory while it waits, so these waits have bounds of their own, per server process. Bytes are of its JSON.
 */
export const RUNNER_COMPLETED_RESULT_LIMITS = {
  // At three saves every 3 s, the last of 24 starts after about 24 s.
  waitMs: RUNNER_API_CAPTURE_WAIT_MS,
  companyResults: RUNNER_API_COMPANY_CAPTURE_WAITERS,
  processResults: PROCESS_CAPTURE_WAITERS,
  // Twelve of the largest results of a remote tool (1 MB, carried twice). A larger one is saved if a slot is free.
  companyBytes: 24 * 1024 * 1024,
  // Twice a company's share, for the same reason.
  processBytes: 48 * 1024 * 1024,
};
/** Fork: how long the upload of such a result may take. Together with the wait it stays below a provider's own limit for one call. */
export const RUNNER_COMPLETED_RESULT_UPLOAD_MS = 60_000;

// Fork: a read holds its response while it waits, so its bytes are bounded like a completed result's. It has a queue of
// its own and never displaces a completed result.
export const RUNNER_READ_CAPTURE_LIMITS = { ...RUNNER_COMPLETED_RESULT_LIMITS };
// One company never takes all of them: three are left for the others.
const PROCESS_CAPTURE_SLOTS = 6;
export const RUNNER_API_COMPANY_CAPTURE_SLOTS = 3;

function captureBusy() {
  return new RunnerApiResponseLimitError(RUNNER_API_CAPTURE_BUSY, "Large API response capture is busy. Wait for another capture to finish before retrying a read.");
}

// Hold a slot until the temporary file is removed, including storage upload.
// These limits are per server process; the run byte budget is database-backed.
const activeByCompany = new Map<string, number>();
type CaptureWaiter = { startedAt: number; admit: () => void };
type Admission = { companyId: string; runId?: string; bytes: number };
export type CaptureAttempt = { runId: string; ready: () => boolean; startedAt: number; releaseAdmission?: () => void };
// A place stays charged through the locked budget check, even when its owner temporarily leaves the queue.
// Only a call starting in a free slot can use a return place. Bound those across both queues: releasing
// a slot on a budget miss must not let successive waves of new calls claim the same allowance.
const directAdmissions = new Set<Admission>();
const completedAdmissions = new Set<Admission>();
const readAdmissions = new Set<Admission>();
const completedWaiters = new Set<CaptureWaiter>();
const readWaiters = new Set<CaptureWaiter>();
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
    // A returning call keeps its original place. Check even after the freed slot is taken:
    // the same settlement may unblock a call that kept its own slot.
    for (const queue of [completedWaiters, readWaiters]) {
      for (const waiter of [...queue].sort((a, b) => a.startedAt - b.startedAt)) waiter.admit();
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
export async function waitForRunnerApiResponseSlot(
  companyId: string, signal: AbortSignal, onWait?: () => void, completedBytes?: number,
  read?: { limits: typeof RUNNER_READ_CAPTURE_LIMITS; bytes?: number; minimumBytes?: number },
  run?: CaptureAttempt,
  heldSlot?: () => void,
): Promise<() => void> {
  signal.throwIfAborted();
  const limits = completedBytes === undefined ? read?.limits : RUNNER_COMPLETED_RESULT_LIMITS;
  const startedAt = run?.startedAt ?? performance.now();
  const expiresAt = startedAt + (limits?.waitMs ?? RUNNER_API_CAPTURE_WAIT_MS);
  if (performance.now() >= expiresAt) throw captureBusy();
  const trySlot = () => run && !run.ready() ? undefined : heldSlot ?? tryAcquireSlot(companyId);
  const release = trySlot();
  if (release) return release;
  const waiters = completedBytes === undefined ? readWaiters : completedWaiters;
  const admissions = completedBytes === undefined ? readAdmissions : completedAdmissions;
  // A stream without a decoded length gets one equal share, never less than the wire length or bytes already held.
  const share = limits ? limits.companyBytes / limits.companyResults : 0;
  const bytes = completedBytes ?? Math.max(read?.minimumBytes ?? 0, read?.bytes ?? share);
  const admission = { companyId, runId: run?.runId, bytes };
  if (!run?.releaseAdmission) {
    let places: Set<Admission> | undefined = admissions;
    if (heldSlot && directAdmissions.size < PROCESS_CAPTURE_SLOTS
      && [...directAdmissions].filter(entry => entry.companyId === companyId).length < RUNNER_API_COMPANY_CAPTURE_SLOTS) {
      places = directAdmissions;
    } else {
      const alike = [...admissions];
      const ofCompany = alike.filter(entry => entry.companyId === companyId);
      const companyLimit = limits?.companyResults ?? RUNNER_API_COMPANY_CAPTURE_WAITERS;
      const bytesWith = (others: Admission[]) => others.reduce((sum, entry) => sum + entry.bytes, bytes);
      if (alike.length >= (limits?.processResults ?? PROCESS_CAPTURE_WAITERS)
        || ofCompany.length >= companyLimit
        || (run && ofCompany.filter(entry => entry.runId === run.runId).length >= RUNNER_API_RUN_CAPTURE_WAITERS)
        || (limits && (bytesWith(alike) > limits.processBytes || bytesWith(ofCompany) > limits.companyBytes))) {
        if (!heldSlot) throw captureBusy();
        // No admission to trade for this slot. Keep it until an open save refunds the run.
        places = undefined;
      }
    }
    if (run && places) {
      places.add(admission);
      run.releaseAdmission = () => places.delete(admission);
    }
  }
  if (heldSlot && run?.releaseAdmission) {
    heldSlot();
    heldSlot = undefined;
  }
  onWait?.();
  signal.throwIfAborted();

  // Rejoining does not restart the clock.
  const waitMs = expiresAt - performance.now();
  return new Promise((resolve, reject) => {
    const finish = () => {
      waiters.delete(waiter);
      if (!run) admissions.delete(admission);
      clearTimeout(timeout);
      signal.removeEventListener("abort", abort);
    };
    const abort = () => { finish(); reject(signal.reason); };
    const expire = () => { finish(); reject(captureBusy()); };
    const waiter = {
      startedAt,
      admit: () => {
        if (performance.now() >= expiresAt) return expire();
        const release = trySlot();
        if (!release) return;
        finish();
        resolve(release);
      },
    };
    const timeout = setTimeout(expire, waitMs);
    if (!run) admissions.add(admission);
    waiters.add(waiter);
    signal.addEventListener("abort", abort, { once: true });
  });
}

export class RunnerApiCaptureReservationReclaimedError extends Error {
  constructor() { super("The saved API response expired before it could be stored. Run the read again."); }
}
