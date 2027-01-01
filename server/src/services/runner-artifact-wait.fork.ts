// Fork: a start that was refused because a file the server would send into the sandbox is damaged. Nothing of the start reached the sandbox's
// Runner or the model. The same message is tried again later, in the same conversation: a file that is put right needs nobody's Retry.
import type { AdapterEnvironmentTestResult } from "@paperclipai/adapter-utils";
import { RUNNER_REVISION_MISMATCH_CODE, RUNNER_REVISION_MISMATCH_RETRY } from "./runner-revision-mismatch.js";

/** An archive of the provider pack is not the one its receipt names. */
export const PROVIDER_ARCHIVE_INVALID_CODE = "runner_remote_provider_archive_invalid";
/** The Runner program is not one of those whose checksum an operator wrote down (runner-binary-checksum.fork.ts). */
export const RUNNER_CHECKSUM_MISMATCH_CODE = "runner_remote_artifact_checksum_mismatch";
export type RunnerArtifactCode = typeof PROVIDER_ARCHIVE_INVALID_CODE | typeof RUNNER_CHECKSUM_MISMATCH_CODE;

const TRIES = 30, MINUTES_BETWEEN = 2;
export const RUNNER_ARTIFACT_WAIT_RETRY_REASON = "runner_artifact_wait";
export const RUNNER_ARTIFACT_WAIT_RETRY = {
  retryReason: RUNNER_ARTIFACT_WAIT_RETRY_REASON, wakeReason: "runner_artifact_retry", maxAttempts: TRIES, delayMs: MINUTES_BETWEEN * 60_000,
} as const;

const WHAT: Record<RunnerArtifactCode, string> = {
  [PROVIDER_ARCHIVE_INVALID_CODE]: "The server's copy of the agent's tool pack is damaged",
  [RUNNER_CHECKSUM_MISMATCH_CODE]: "The Runner program on the server does not have the expected checksum",
};
export const RUNNER_ARTIFACT_CODES = Object.keys(WHAT) as readonly RunnerArtifactCode[];
export const isRunnerArtifactCode = (code: string | null | undefined): code is RunnerArtifactCode => typeof code === "string" && Object.hasOwn(WHAT, code);

/** What the task says while the next try is waiting, after the last one, and when none was planned. */
export const runnerArtifactWords = (code: RunnerArtifactCode, next: "waits" | "stopped" | "none" = "waits") => `${WHAT[code]}, so the agent was not started. `
  + (next === "waits" ? `Your message is still here, and Paperclip tries again by itself every ${MINUTES_BETWEEN} minutes.`
    : `${next === "stopped" ? `Paperclip stopped trying after ${TRIES} tries. ` : ""}Put the file right, then press Retry or send a message: the agent goes on in the same conversation.`);

/** The refusal itself. Its message begins with the code, as every failure of a remote artifact does, and names no private path. */
export class RunnerArtifactRefusedError extends Error {
  override name = "RunnerArtifactRefusedError";
  /** Set once the run is known to have done nothing else either: no turn, no event of the model, no Runner that ever signed in. */
  beforeFirstTurn = false;
  constructor(readonly code: RunnerArtifactCode, reason: string, options?: ErrorOptions) { super(`${code}: ${reason}`, options); }
}

/** Such a refusal, also when a failed start wrapped it. Another error that only quotes its words is none. */
export function runnerArtifactRefusal(error: unknown): RunnerArtifactRefusedError | null {
  for (let cause = error, depth = 0; cause instanceof Error && depth < 6; cause = cause.cause, depth++) {
    if (cause instanceof RunnerArtifactRefusedError) return cause;
  }
  return null;
}

/** The same for a person's test of the agent's settings. */
export const refusedArtifactTestResult = (adapterType: string, code: RunnerArtifactCode): AdapterEnvironmentTestResult => ({ adapterType, status: "fail",
  testedAt: new Date().toISOString(), checks: [{ code, level: "error", retryable: true, message: `${WHAT[code]}, so nothing was tested. Put the file right, then test again.` }] });

/** The wait that owns a run with this failure: for the remote Runner's own update, or for a damaged file on the server. */
export const runnerWaitRetry = (code: string | null | undefined) => code === RUNNER_REVISION_MISMATCH_CODE ? RUNNER_REVISION_MISMATCH_RETRY
  : isRunnerArtifactCode(code) ? RUNNER_ARTIFACT_WAIT_RETRY : null;

/** In the coordinator of a refused start, beside the proof that nothing of it ran (preTurnFailure). */
export const REFUSED_ARTIFACT_KEY = "refusedArtifact";
export const refusedStartDetail = (code: RunnerArtifactCode) => ({ originalFailureCode: code, [REFUSED_ARTIFACT_KEY]: code, beforeFirstTurn: true, providerEventsExist: false });
