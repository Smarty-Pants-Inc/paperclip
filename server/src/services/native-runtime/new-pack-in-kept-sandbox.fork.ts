// Fork: a server with a newer provider pack replaces the pack in a kept sandbox: it deletes the old one, takes the new one in and
// unpacks some 18,000 files. The sandbox's own disk can be slow then, because the provider is still bringing it back. Slow is not
// broken: a delete took 52 seconds and an unpacking 96, and three more were cut at their limit of 120 and lost the conversation.
// So these commands get more time in a kept sandbox. In every other one, and on another transport, the limits are what they were.
import { randomUUID } from "node:crypto";
import { posix } from "node:path";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";

/** The provider gave back the sandbox of an earlier run, with its files. */
export const isKeptSandbox = (target: AdapterExecutionTarget): boolean =>
  target.kind === "remote" && target.transport === "sandbox" && target.sandboxLeaseAcquisition?.outcome === "resumed";

/** The delete of the old pack, and the unpacking of the new one. Each may take this long. */
export const packReplacementLimitMs = (target: AdapterExecutionTarget): number => isKeptSandbox(target) ? 300_000 : 120_000;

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

const quoted = (path: string) => `'${path.replaceAll("'", "'\\''")}'`;

/** Puts a link to a pack that lies ready in the sandbox where the last pack was. That one has thousands of files, and on a disk that is
 * still coming back their delete took longer than this command may: the ready pack was then uploaded once more. So the last pack only
 * gets another name here. {@link deleteLastPacksCommand} deletes it, once the conversation is open. */
export function linkReadyPackCommand(ready: string, target: string): string {
  const place = quoted(target);
  return `umask 077; mkdir -p ${quoted(posix.dirname(target))} && `
    + `if [ -e ${place} ] || [ -L ${place} ]; then mv -- ${place} ${quoted(`${target}.old-${randomUUID()}`)} || exit 1; fi; ln -s ${quoted(ready)} ${place}`;
}

/** Deletes what {@link linkReadyPackCommand} put aside, with whatever an earlier delete left when its sandbox was stopped. It goes on behind
 * the command. Never before the new Runner is up: the start first makes sure that nothing of a dead Runner is left in the sandbox, and a
 * process that nobody knows would stop it there; and the opening of the conversation reads from the same slow disk. */
export function deleteLastPacksCommand(target: string): string {
  const rest = `rm -rf -- ${quoted(`${target}.old-`)}* </dev/null >/dev/null 2>&1 &`;
  return `if command -v setsid >/dev/null 2>&1; then (setsid ${rest}); else (${rest}); fi`;
}
