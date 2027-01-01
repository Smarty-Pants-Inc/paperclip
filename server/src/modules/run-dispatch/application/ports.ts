import type { GateDecision } from "../domain/policy.js";
import type {
  CancelStaleQueuedRunOutcome,
  PromoteScheduledRetryOutcome,
} from "./types.js";

export type DueRetryRun = {
  runId: string;
  companyId: string;
};

export type ListDueRetriesInput = {
  now: Date;
  cutoff: Date | null;
  limit: number;
};

export type EvaluateScheduledRetryGateInput = {
  runId: string;
  companyId: string;
  retryReasonOverride: string;
  now: Date;
};

/** Read-only scheduled-retry operations exposed to application use cases. */
export interface ScheduledRetryReader {
  nextScheduledRetryAt(input: { cutoff: Date | null }): Promise<number | null>;
  evaluateScheduledRetryGate(input: EvaluateScheduledRetryGateInput): Promise<GateDecision>;
  listDueRetries(input: ListDueRetriesInput): Promise<DueRetryRun[]>;
}

export type PromoteOrCancelDueRetryInput = {
  runId: string;
  companyId: string;
  now: Date;
};

/** A run as an earlier read returned it, with the version of its stored row. The run is opaque here; the adapter gives it its type. */
export type LoadedRunSnapshot = { readonly run: object; readonly rowVersion: string };

export type CancelStaleQueuedRunInput = {
  runId: string;
  companyId: string;
  now: Date;
  expectedStatus: "queued" | "running";
  issueId?: string;
  /** The run as the caller has just loaded it. It saves a second read of the wide row when nothing wrote it since. */
  loaded?: LoadedRunSnapshot | null;
};

export type DispatchResolvedInteractionInput<T> = CancelStaleQueuedRunInput & {
  reservationId: string;
  recoveryLeaseOwner?: string;
  enforceContinuationOwnership?: boolean;
  /** Acquire configuration fences, invoke lockIssue (coordinator then optional
   * ownership UPDATE), then validate issue content before the run lock.
   * Ordinary work acquires issue SHARE after lockIssue, without an upgrade.
   * No deferred check is returned. Omitting lockIssue throws before dispatch.
   * The opaque transaction must not escape or perform provider I/O. */
  configurationFence?: (transaction: unknown, ownershipIssueId: string | null, lockIssue: () => Promise<void>) => Promise<void>;
  dispatch: (markDispatchStarted: () => void, answers?: string) => Promise<T>;
};

/** A guarded admission, after the dispatch handoff, for a recovery that must launch a replacement Runner
 * because the process its reattach claim named proved gone. The same configuration fence runs again under
 * the final issue/run ownership locks, and the handed-off claim and recovery owner must still hold. */
export type AdmitReplacementRunnerLaunchInput = {
  runId: string;
  companyId: string;
  expectedStatus: "queued" | "running";
  recoveryLeaseOwner?: string;
  enforceContinuationOwnership?: boolean;
  configurationFence: NonNullable<DispatchResolvedInteractionInput<unknown>["configurationFence"]>;
};

export type AdmitReplacementRunnerLaunchOutcome = { admitted: true } | { admitted: false; reason: string;
  /** Fork: the run gave way to waiting input before its turn. That is an intended end, not a failed launch. */
  withdrawn?: boolean;
  /** Fork: a Stop is on the run's record. */ stopped?: boolean };

export type DispatchResolvedInteractionOutcome<T> =
  | { dispatched: true; resultPromise: Promise<T> }
  | { dispatched: false; admissionBlockReason: string }
  | { dispatched: false; cancellation: CancelStaleQueuedRunOutcome };

/** Semantic database operations; persistence rows and transaction handles stay inside the adapter. */
export interface RunDispatchWriter {
  promoteOrCancelDueRetry(input: PromoteOrCancelDueRetryInput): Promise<PromoteScheduledRetryOutcome>;
  cancelStaleQueuedRun(input: CancelStaleQueuedRunInput): Promise<CancelStaleQueuedRunOutcome>;
  dispatchResolvedInteractionIfCurrent<T>(
    input: DispatchResolvedInteractionInput<T>,
  ): Promise<DispatchResolvedInteractionOutcome<T>>;
  admitReplacementRunnerLaunch?(input: AdmitReplacementRunnerLaunchInput): Promise<AdmitReplacementRunnerLaunchOutcome>;
}
