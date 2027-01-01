// Fork: a start that brings a newer provider pack lays it beside the last one, under a name of its own, and then changes the link
// that says which one counts. Before, it deleted the last pack and unpacked the new one in the same place, some 18,000 files each
// way. On a disk that the provider was still bringing back the delete alone took up to 300 seconds, and then the start fell.
//
// Never the same name twice: on such a disk the files of a folder that was moved away or deleted can show up again in a new folder
// with its name, at once or after the next sleep. A start does not trust a link's target either; it checks the pack behind it.
import { randomUUID } from "node:crypto";
import { posix } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";
import type { NativeRunTrace } from "./native-run-trace.js";
import { providerPackExtractionFailed, stalePackDeleteFailed } from "./provider-pack-extraction-retry.fork.js";
import { runRemoteProviderRead } from "./remote-provider-pack.js";

const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
type Answer = Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>;

/** Another start put a different pack in the place after this one had looked. This one's stays unused. */
const SUPERSEDED = 75;
/** A pack is this much younger than the start that tidies up: another start may still be unpacking it. */
const STILL_AT_WORK_MS = 20 * 60_000;

/** `seen`: what stands in the place. A link by its text, a folder by its pack's manifest: its file number changes when the sandbox's
 * disk is exchanged. */
const SEEN = `seen() { if [ -L "$t" ]; then printf 'link:%s' "$(readlink -- "$t")"; elif [ -e "$t" ]; then `
  + `printf 'pack:%s' "$(cksum < "$t/provider-pack.json" 2>/dev/null || true)"; else printf nothing; fi; }`;

const lookScript = (target: string) => `set -eu; umask 077; t=${quote(target)}; ${SEEN}; mkdir -p -- "$(dirname -- "$t")"; `
  + `printf 'paperclip-pack-room=%s\\npaperclip-pack-seen=%s\\n' "$(df -Pk -- "$(dirname -- "$t")" | awk 'NR==2 {print $4}')" "$(seen)"`;

/** Puts a link to `pack` in the place, unless another start was there since `seen`. The last pack only gets another name. Asked a
 * second time it changes nothing. Between the two moves the place is empty for a moment: a start that ends there is followed by one
 * that finds no pack and lays one.
 *
 * On a disk that is still coming back the moved folder could still be seen under its old name, and then no link could take the place.
 * What is left there is deleted: a folder only, never what a link points to. */
const switchScript = (target: string, pack: string, seen: string | null, id: string) => `set -eu; umask 077; t=${quote(target)}; p=${quote(pack)}; ${SEEN}; `
  + `mkdir -p -- "$(dirname -- "$t")"; cd -- "$(dirname -- "$t")"; test -f "$p/provider-pack.json"; now=$(seen); `
  + `if [ "$now" = "link:$p" ]; then exit 0; fi; `
  + `o="$t.old-${id}"; `
  + (seen === null ? "" : `if [ "$now" != nothing ] && [ "$now" != ${quote(seen)} ] && { [ -L "$t" ] || [ ! -e "$o" ]; }; then `
    + `cmp -s -- "$t/provider-pack.json" "$p/provider-pack.json" && exit 0; exit ${SUPERSEDED}; fi; `)
  + `l="$t.link-${id}"; ln -sfn -- "$p" "$l"; if [ -d "$t" ] && [ ! -L "$t" ]; then `
  + `[ -e "$o" ] || mv -T -- "$t" "$o"; [ -L "$t" ] || rm -rf -- "$t"; fi; `
  + `mv -fT -- "$l" "$t" || [ "$(seen)" = "link:$p" ]`;

/** Deletes the packs that no longer count, a few seconds at a time. It answers "done", "more" or "later": as long as the sandbox's
 * disk is the stand-in of one that is still coming back, a delete takes many times as long and slows the agent down. */
const tidyScript = (target: string, before: number, anyDisk: boolean) => `t=${quote(target)}; cd -- "$(dirname -- "$t")" || exit 1; b=$(basename -- "$t"); `
  + (anyDisk ? "" : `case "$(stat -f -c %T . 2>/dev/null)" in fuse*) echo later; exit 0;; esac; `)
  + `c=$(readlink -- "$t" || true); for d in "$b".old-* "$b".link-* "$b".v*; do [ -e "$d" ] || [ -L "$d" ] || continue; [ "$d" != "$c" ] || continue; `
  + `case "$d" in "$b".v*) n=\${d#"$b".v}; n=\${n%%-*}; case "$n" in ''|*[!0-9]*) continue;; esac; [ "$n" -lt ${before} ] || continue;; esac; `
  + `timeout 8 rm -rf -- "$d" || { echo more; exit 0; }; done; echo done`;

/** Deletes what a start put aside. Call it once the conversation is open. */
export type LastPacks = { runner: CommandManagedRuntimeRunner; cwd: string; target: string };

/** The link to a pack that already lies in the sandbox. */
export const linkReadyPackScript = (ready: string, target: string) => switchScript(target, ready, null, randomUUID());

/** Lays the pack beside the last one and makes it the one that counts. False: this sandbox can't unpack an archive. */
export async function layPackBeside(input: {
  runner: CommandManagedRuntimeRunner;
  cwd: string;
  targetPath: string;
  /** Size of the packed pack. Unpacked it takes some four times as much. */
  archiveBytes: number;
  signal?: AbortSignal;
  trace?: NativeRunTrace;
  /** How long the delete of a pack may take, when there is no room for two. */
  deleteLimitMs: number;
  /** How long a short command may take. */
  shortLimitMs: number;
  stage: (path: string) => Promise<boolean>;
}): Promise<boolean> {
  const { runner, cwd, targetPath } = input;
  const measure = <T>(name: string, fn: () => Promise<T>) => input.trace ? input.trace.measure(name, fn) : fn();
  const sh = (script: string, timeoutMs: number) => runner.execute({ command: "sh", args: ["-c", script], cwd, bypassSession: true, timeoutMs });
  const look = async () => {
    const answer = await measure("provider_pack.look", () => runRemoteProviderRead(() => sh(lookScript(targetPath), input.shortLimitMs), "look at the last provider pack"));
    const room = /^paperclip-pack-room=(\d+)$/m.exec(answer.stdout)?.[1], seen = /^paperclip-pack-seen=(.+)$/m.exec(answer.stdout)?.[1];
    if (answer.exitCode !== 0 || answer.timedOut || !seen) throw stalePackDeleteFailed(answer);
    return { seen, roomKb: room === undefined ? null : Number(room) };
  };
  let place = await look();
  if (place.roomKb !== null && place.roomKb * 1024 < input.archiveBytes * 6) {
    // No room for two: the last one goes first, as it always did. Its files are behind the link, if there is one.
    logger.warn({ pack: posix.basename(targetPath), roomKb: place.roomKb }, "No room for a second provider pack in the sandbox");
    const all = `t=${quote(targetPath)}; cd -- "$(dirname -- "$t")"; b=$(basename -- "$t"); rm -rf -- "$b" "$b".old-* "$b".link-* "$b".v*`;
    const cleared = await measure("provider_pack.clear_stale", () => sh(all, input.deleteLimitMs));
    if (cleared.exitCode !== 0 || cleared.timedOut) throw stalePackDeleteFailed(cleared);
    place = { ...place, seen: "nothing" };
  }
  const id = randomUUID(), name = `${posix.basename(targetPath)}.v${Date.now()}-${id.slice(0, 8)}`;
  if (!await input.stage(posix.join(posix.dirname(targetPath), name))) return false;
  input.signal?.throwIfAborted();
  const switched: Answer = await measure("provider_pack.switch", () => runRemoteProviderRead(
    () => sh(switchScript(targetPath, name, place.seen, id), input.shortLimitMs), "switch to the new provider pack"));
  if (switched.exitCode !== 0 || switched.timedOut) {
    logger.warn({ pack: posix.basename(targetPath), exitCode: switched.exitCode, timedOut: switched.timedOut,
      superseded: switched.exitCode === SUPERSEDED }, "The new provider pack could not take the place of the last one");
    throw providerPackExtractionFailed(switched);
  }
  return true;
}

const TIDY_PAUSE_MS = 30_000, TIDY_WAITS = 20, TIDY_STEPS = 60;

/** Deletes the last packs once the disk is whole, in short steps between the agent's own commands. A session that closes ends it,
 * and so does a step that fails: what is left goes with the next new pack. */
export function deleteLastPacksWhileOpen(last: LastPacks, session: { close: (...args: never[]) => Promise<unknown> }, pauseMs = TIDY_PAUSE_MS): void {
  const before = Date.now() - STILL_AT_WORK_MS;
  let steps = 0, ended = false, timer: NodeJS.Timeout | undefined;
  const close = session.close.bind(session) as (...args: never[]) => Promise<unknown>;
  session.close = (...args) => { ended = true; clearTimeout(timer); return close(...args); };
  const wait = () => { timer = setTimeout(() => void step(), pauseMs); timer.unref(); };
  const step = async () => {
    const answer = await last.runner.execute({ command: "sh", args: ["-c", tidyScript(last.target, before, steps >= TIDY_WAITS)],
      cwd: last.cwd, bypassSession: true, timeoutMs: 15_000 }).catch(() => null);
    if (!ended && answer?.exitCode === 0 && !answer.timedOut && /^(?:later|more)$/m.test(answer.stdout) && ++steps < TIDY_STEPS) wait();
  };
  wait();
}
