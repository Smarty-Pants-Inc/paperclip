// Fork: a sandbox that wakes on a new machine can run on a stand-in file system until its disk is restored. When the real
// disk takes its place, every directory gets a new identity. A tar that is unpacking at that moment ends with 2 ("Directory
// renamed before its status could be extracted") and leaves modes and links undone. The same archive unpacks a moment later,
// so one failed try must not end the run.
import { posix } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { logger } from "../../middleware/logger.js";

type CommandAnswer = { exitCode: number | null; timedOut: boolean; stderr?: string };

// The error itself stays what it was, its stored text too; the command's answer is kept beside it.
const answers = new WeakMap<Error, { step: "delete" | "unpack"; answer: CommandAnswer }>();

export function providerPackExtractionFailed(answer: CommandAnswer): Error {
  const error = new Error("runner_remote_provider_archive_extract_failed");
  answers.set(error, { step: "unpack", answer });
  return error;
}

export function stalePackDeleteFailed(answer: CommandAnswer): Error {
  const error = new Error("runner_remote_provider_artifact_incompatible: stale provider pack could not be replaced");
  answers.set(error, { step: "delete", answer });
  return error;
}

/** Before the second and the third try, in milliseconds. */
export const PROVIDER_PACK_EXTRACTION_PAUSES_MS = [3_000, 15_000] as const;
/** tar's own code for a fault while it unpacks. A wrong checksum or a refused target ends with 1. */
const TAR_FAILED = 2;
/** rm's own code when something could not be removed. A command that was killed ends with another one. */
const RM_FAILED = 1;
/** What tar says when the disk was exchanged under it. The sandbox can write anything to stderr, so only its size and the count
 * of this one sentence reach the log. */
const DISK_EXCHANGED = "Directory renamed before its status could be extracted";

/** Runs `replace` (delete the target, send, unpack), and again only when tar itself reported the failure. While the disk is
 * exchanged a delete can fail too ("Directory not empty"), so after such a first try rm's own failure counts the same; the very
 * first delete keeps its own rule. A command that timed out, was killed or whose end is unknown may still be at work, so
 * nothing is started beside it.
 *
 * The run ends with the first try's failure when a later delete fails. The server takes a failed delete as final and starts
 * nothing after it; here it is only what the exchanged disk left behind, and a later run puts the pack in. */
export async function retryFailedProviderPackExtraction(input: {
  targetPath: string;
  signal?: AbortSignal;
  replace: () => Promise<void>;
}): Promise<void> {
  let first: Error | undefined;
  for (let attempt = 1; ; attempt++) {
    try {
      return await input.replace();
    } catch (error) {
      const failed = error instanceof Error ? answers.get(error) : undefined;
      if (!failed) throw error;
      const { step, answer: { exitCode, timedOut, stderr = "" } } = failed;
      first ??= error as Error;
      const again = !timedOut && (step === "unpack" ? exitCode === TAR_FAILED : attempt > 1 && exitCode === RM_FAILED);
      const retryInMs = again ? PROVIDER_PACK_EXTRACTION_PAUSES_MS[attempt - 1] ?? null : null;
      logger.warn({ pack: posix.basename(input.targetPath), attempt, step, exitCode, timedOut, retryInMs,
        stderrBytes: Buffer.byteLength(stderr), diskExchanged: stderr.split(DISK_EXCHANGED).length - 1 },
      "Provider pack could not be replaced in the sandbox");
      if (retryInMs === null) throw step === "delete" ? first : error;
      // A cancelled pause ends with Node's own AbortError. The run is stored as cancelled by the signal's reason, so that goes out.
      await sleep(retryInMs, undefined, { signal: input.signal }).catch((failure: unknown) => { input.signal?.throwIfAborted(); throw failure; });
      input.signal?.throwIfAborted();
    }
  }
}
