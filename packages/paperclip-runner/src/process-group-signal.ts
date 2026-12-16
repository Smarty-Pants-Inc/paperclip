import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

let ownGroup: number | null | undefined;

/** This process's own process group, or null when it cannot be read. */
function ownProcessGroupId(): number | null {
  if (ownGroup !== undefined) return ownGroup;
  try {
    // Field 5 of /proc/self/stat, after the parenthesized command name.
    const stat = readFileSync("/proc/self/stat", "utf8");
    ownGroup = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[2]);
  } catch {
    try {
      ownGroup = Number(execFileSync("ps", ["-o", "pgid=", "-p", String(process.pid)], { encoding: "utf8" }).trim());
    } catch {
      ownGroup = null;
    }
  }
  if (ownGroup !== null && !(Number.isSafeInteger(ownGroup) && ownGroup > 0)) ownGroup = null;
  return ownGroup;
}

/**
 * Whether `group` may be signalled as a process group (kill(-group)). Refuses
 * 0 (our own group), 1 (kill(-1) signals every process of this user), any other
 * non-integer or non-positive value, and our own process group. When our own
 * group cannot be read, no group is signalled. A refusal logs one line naming
 * the call site and the value; the caller must not fall back to a broader kill.
 */
export function safeProcessGroupTarget(group: unknown, site: string): group is number {
  const own = ownProcessGroupId();
  if (typeof group === "number" && Number.isSafeInteger(group) && group > 1 && own !== null && group !== own) return true;
  console.warn(`refused process-group signal: site=${site} target=${JSON.stringify(group ?? null)} ownGroup=${own ?? "unknown"}`);
  return false;
}
