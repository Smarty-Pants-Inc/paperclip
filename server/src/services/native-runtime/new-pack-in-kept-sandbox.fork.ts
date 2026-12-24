// Fork: a server with a newer provider pack replaces the pack in a kept sandbox: it deletes the old one, takes the new one in and
// unpacks some 18,000 files. The sandbox's own disk can be slow then, because the provider is still bringing it back. Slow is not
// broken: a delete took 52 seconds and an unpacking 96, and three more were cut at their limit of 120 and lost the conversation.
// So these commands get more time in a kept sandbox. In every other one, and on another transport, the limits are what they were.
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";

/** The provider gave back the sandbox of an earlier run, with its files. */
export const isKeptSandbox = (target: AdapterExecutionTarget): boolean =>
  target.kind === "remote" && target.transport === "sandbox" && target.sandboxLeaseAcquisition?.outcome === "resumed";

/** The delete of the old pack, and the unpacking of the new one. Each may take this long. */
export const packReplacementLimitMs = (target: AdapterExecutionTarget): number => isKeptSandbox(target) ? 300_000 : 120_000;

/** Each of the reads that check the pack at every start: its files against its manifest, their identity since the last check, and
 * the version of the program in it. */
export const packCheckLimitMs = (target: AdapterExecutionTarget): number => isKeptSandbox(target) ? 120_000 : 30_000;

/** The look at the saved conversation that prepares a run. It only reads. Right after a new pack it is the first to meet that disk. */
export const savedConversationReadLimitMs = (newPackInKeptSandbox: boolean): number => newPackInKeptSandbox ? 60_000 : 10_000;
