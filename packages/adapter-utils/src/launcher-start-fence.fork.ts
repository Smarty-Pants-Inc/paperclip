// Fork: a session's GitHub launchers lie in one folder of its sandbox, and every start of the session writes them there anew, with the address and the key
// of its own server's broker. A sandbox can carry out a command long after the server has given it up. The late command of a start that has fallen then
// wrote its dead address over the living one, or cleared the folder, and `gh` and `git` stayed without access for the whole run.
//
// So each start has an order, and the highest one that has been here stands beside the folder. Writing and clearing look at it under one lock: a start
// that is older than that does neither.
import { buildRemotePidLockAcquireScript, buildRemotePidLockCleanupScript } from "./remote-pid-lock.js";

export interface LauncherStartFence {
  /** Lies beside the folder, not in it: it outlasts the folder. */
  path: string;
  /** Sorts by the time of the start. The same for every write of one start. */
  start: string;
}

const quote = (value: string) => `'${value.replace(/'/g, `'"'"'`)}'`;

/** When a start began, by one clock for all servers, and a part of its own for two in the same millisecond. */
export const launcherStart = (atMs: number, own: string) => `${String(Math.trunc(atMs)).padStart(16, "0")}-${own}`;

/** Runs `lines` under the lock when no later start has been here. The shell reads all of it before it runs any: a command whose input breaks off holds no lock. */
export function onlyLatestStart(fence: LauncherStartFence, lines: string[], older: string[]): string {
  if (!/^\d{16}-[a-zA-Z0-9-]+$/.test(fence.start)) throw new Error("Invalid GitHub launcher start");
  const lock = quote(`${fence.path}.lock`), file = quote(fence.path);
  return ["set -eu", "paperclip_latest_start() {",
    `mkdir -p -- ${quote(fence.path.slice(0, fence.path.lastIndexOf("/")))}`,
    ...buildRemotePidLockAcquireScript(lock, "Timed out waiting for another start's GitHub launchers."),
    ...buildRemotePidLockCleanupScript(lock, []),
    `latest="$(cat ${file} 2>/dev/null || true)"`,
    `if [ "$(printf '%s\\n%s\\n' "$latest" ${quote(fence.start)} | LC_ALL=C sort | tail -n 1)" != ${quote(fence.start)} ]; then`, ...older, "fi",
    `printf '%s\\n' ${quote(fence.start)} > ${quote(`${fence.path}.partial`)}`, `mv ${quote(`${fence.path}.partial`)} ${file}`,
    ...lines, "}", "paperclip_latest_start"].join("\n") + "\n";
}
