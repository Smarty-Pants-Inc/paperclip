// Fork: a server with a newer provider pack replaces the pack in a kept sandbox: it deletes the old one, takes the new one in and
// unpacks some 18,000 files. The sandbox's own disk can be slow then, because the provider is still bringing it back. Slow is not
// broken: a delete took 52 seconds and an unpacking 96, and three more were cut at their limit of 120 and lost the conversation.
// So these commands get more time in a kept sandbox. In a newly made one an unpacking was cut at 120 seconds too, so there the
// delete and the unpacking get the same time as in a kept one, and nothing else does. On another transport, and in a sandbox of
// which the provider did not say how it came, the limits are what they were.
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";

/** The provider gave back the sandbox of an earlier run, with its files. */
export const isKeptSandbox = (target: AdapterExecutionTarget): boolean =>
  target.kind === "remote" && target.transport === "sandbox" && target.sandboxLeaseAcquisition?.outcome === "resumed";

/** The provider made this sandbox for this start: the task had none, or its last one was gone. */
const isNewSandbox = (target: AdapterExecutionTarget): boolean => target.kind === "remote" && target.transport === "sandbox"
  && (target.sandboxLeaseAcquisition?.outcome === "created" || target.sandboxLeaseAcquisition?.outcome === "replacement");

/** The delete of the old pack, and the unpacking of the new one. Each may take this long, in a kept sandbox and in a new one. */
export const packReplacementLimitMs = (target: AdapterExecutionTarget): number =>
  isKeptSandbox(target) || isNewSandbox(target) ? 300_000 : 120_000;

/** Each of the reads that check the pack at every start: its files against its manifest, their identity since the last check, and
 * the version of the program in it. */
export const packCheckLimitMs = (target: AdapterExecutionTarget): number => isKeptSandbox(target) ? 120_000 : 30_000;

/** The first read of the last Runner's state at a start in a kept sandbox. Nobody knows yet how far its disk is back. */
export const KEPT_SANDBOX_FIRST_READ_LIMIT_MS = 60_000;

/** A short command of a start before its Runner is launched. In a kept sandbox it meets the disk that the provider is still bringing back,
 * with a new pack or without one: a look whether the saved conversation's file is there got no answer in 10 seconds, and the start fell.
 * They only read, so a Stop doesn't wait for them. The move of the last Runner's state changes files, and a Stop does wait for it: it has
 * the longer limit only beside a new pack. */
export const startCommandLimitMs = (keptSandbox: boolean): number => keptSandbox ? 60_000 : 10_000;
