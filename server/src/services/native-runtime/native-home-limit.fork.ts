// Fork: a Pi session's home holds whatever the agent's tools put there, and the save of a conversation carries it. One archive has a
// limit, so a home over it took the conversation down with it: every save was refused, after the whole package had been made and
// fetched. The home is now measured first. One that fits is saved whole, as before. Only from one that the archive would refuse do
// folders stay out until the rest fits, and the save names every one of them. So it does with what the sandbox's user can't read, such
// as a file that a tool wrote as root: one of those failed the whole package.
import { createHash } from "node:crypto";
import { posix } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { MAX_NATIVE_HARNESS_BYTES, MAX_NATIVE_HARNESS_ENTRIES } from "./native-harness-backup-archive.js";

/** What the archive takes of the Runner's directory: it counts that directory and the manifest as well. A home that is cut down gets
 * `kept` of it, so that it can grow a little until it is packed. A test can change these. */
export const nativeHomeLimit = { maxBytes: MAX_NATIVE_HARNESS_BYTES, maxFiles: MAX_NATIVE_HARNESS_ENTRIES - 2, kept: 0.95, listSeconds: 25 };

/** Where the programs in it keep their sessions: Pi first. A save without one of them would lose a conversation. */
const SESSIONS = ["agent", ".pi", ".local/state"];
/** With their settings: they never stay out for their size, nor does a folder around them. */
const PROTECTED = [...SESSIONS, "config", ".config", ".paperclip-cache-layout"];
/** What a tool usually fetches again. It stays out first. */
const AGAIN = /(?:^|\/)node_modules$|^\.(?:cache|npm|pnpm-store)(?:\/|$)/u;

/** Every folder or file of the home that a save doesn't hold. `again`: a tool can fetch it again. Otherwise only its sandbox has it.
 * `shut`: it stays out because the sandbox's user can't read it, not for its size. */
export type HomeLeftOut = Array<{ path: string; again: boolean; shut?: true }>;
type Size = { bytes: number; files: number };
export type HomeUnit = Size & { path: string };

/** A name that a checkpoint can leave out exactly (archiveExcludeArgs): nothing in it is read as a pattern or ends a quotation. */
export const isExactExcludeName = (name: string) => name !== "." && name !== ".." && /^[^\u0000-\u001f\u007f/'"\\*?[\]`$!]+$/u.test(name);
const exact = (path: string) => path.split("/").every(isExactExcludeName);
const within = (path: string, folder: string) => path === folder || path.startsWith(`${folder}/`);
const isOneOf = (roots: readonly string[], path: string) => roots.some(own => within(path, own) || within(own, path));
/** The home below the Runner's own directory, as paperclip-pi-driver lays it out. */
export const piHomeDirectory = (normalizedSessionId: string) => `pi-sessions/${createHash("sha256").update(normalizedSessionId).digest("hex")}/pi-home`;
export const homeExcludeEntries = (home: string, leftOut: HomeLeftOut | undefined) => (leftOut ?? []).map(({ path }) => posix.join(home, path));

/** What has to stay out of a home over the limit. Undefined when no choice of folders makes it fit: then it is packed whole, and the
 * archive refuses it as before. */
export function homeFoldersLeftOut(total: Size, units: readonly HomeUnit[], limits: Omit<typeof nativeHomeLimit, "listSeconds"> = nativeHomeLimit): HomeLeftOut | undefined {
  const free = units.filter(({ path }) => exact(path) && !isOneOf(PROTECTED, path));
  let left: HomeUnit[] = [];
  const over = (size: keyof Size, out: HomeUnit[]) => out.reduce((rest, unit) => rest - unit[size], total[size]) > limits[size === "bytes" ? "maxBytes" : "maxFiles"] * limits.kept;
  const fits = (out: HomeUnit[]) => !over("bytes", out) && !over("files", out);
  // A folder takes the place of what already stays out in it.
  const and = (unit: HomeUnit) => [...left.filter(({ path }) => !within(path, unit.path)), unit];
  // First what can be fetched again, then the innermost folders, then those around them. The smallest that is enough, or else the largest.
  for (const from of [free.filter(({ path }) => AGAIN.test(path)), free.filter(({ path }) => !free.some(unit => unit.path !== path && within(unit.path, path))), free]) {
    while (!fits(left)) {
      const size = over("bytes", left) ? "bytes" : "files";
      const next = from.filter(({ path }) => !left.some(unit => within(path, unit.path))).sort((a, b) => b[size] - a[size]);
      if (!next.length) break;
      left = and(next.findLast(unit => fits(and(unit))) ?? next[0]!);
    }
  }
  if (!fits(left)) return undefined;
  // One that is not needed after all goes along.
  for (const unit of [...left].reverse()) if (fits(left.filter(other => other !== unit))) left = left.filter(other => other !== unit);
  return left.map(({ path }) => ({ path, again: AGAIN.test(path) })).sort((a, b) => a.path < b.path ? -1 : 1);
}

/**
 * Measures the Runner's directory in the sandbox by names and sizes: one command, which writes nothing. It answers only when the
 * archive would refuse the directory, or tar something in the home. When it can't be listed in time, or has a name that no archive
 * takes, it is packed as before. So it is when one of the session's own files can't be read: such a save fails, and says so.
 */
export async function measureHome(input: { runner: Pick<CommandManagedRuntimeRunner, "execute">; stateDirectory: string; home: string;
  excludeEntries: readonly string[] }): Promise<HomeLeftOut | undefined> {
  const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`, { maxBytes, maxFiles, listSeconds } = nativeHomeLimit;
  // The archive leaves out the secret that a killed start of Pi can leave behind.
  const skipped = [...input.excludeEntries, `${input.home}/agent/langfuse.json*`].map(entry => `-path ${quoted(`./${entry}`)}`).join(" -o ");
  const script = `export LC_ALL=C; cd ${quoted(input.stateDirectory)} || exit 1; limit=; if command -v timeout >/dev/null 2>&1; then limit='timeout ${listSeconds}'; fi; `
    + `{ $limit find . -mindepth 1 \\( ${skipped} \\) -prune -o -name '*[[:cntrl:]]*' -printf 'odd\\n' -quit -o ! -type l \\( ! -readable -o -type d ! -executable \\) -printf 'shut 0 %P\\n' -prune -o ! -type s -printf '%y %s %P\\n' 2>/dev/null; echo "end $?"; } | `
    + `awk -v home=${quoted(`${input.home}/`)} 'function add(unit) { size[unit] += $1 == "f" ? $2 : 0; count[unit]++ } `
    + `$1 == "end" { ended = $2 != 124; next } $1 == "odd" { odd = 1; next } { bytes += $1 == "f" ? $2 : 0; files++; `
    + `path = substr($0, length($1) + length($2) + 3); if (index(path, home) != 1) next; path = substr(path, length(home) + 1); if ($1 == "shut") { shut[path] = 1; next } `
    + `depth = split(path, part, "/"); add(part[1]); if (depth > 1) add(part[1] "/" part[2]); `
    + `at = index("/" path "/", "/node_modules/"); if (at) { modules = substr(path, 1, at + 11); if (split(modules, part, "/") > 2) add(modules) } } `
    + `END { if (!ended || odd) exit; for (path in shut) print "shut " path; if (bytes <= ${maxBytes} && files <= ${maxFiles}) exit; printf "%.0f %d .\\n", bytes, files; `
    // What is smaller than a hundredth of it all is not worth a word of its own.
    + `for (unit in size) if (size[unit] * 100 >= bytes || count[unit] * 100 >= files) printf "%.0f %d %s\\n", size[unit], count[unit], unit }'`;
  const listed = await input.runner.execute({ command: "sh", args: ["-c", script, "paperclip-home-limit"], bypassSession: true, timeoutMs: (listSeconds + 15) * 1_000 }).catch(() => null);
  if (listed?.exitCode !== 0 || listed.timedOut) return undefined;
  const lines = listed.stdout.split("\n"), [total, ...units] = lines.map(line => /^(\d+) (\d+) (.+)$/.exec(line)).filter(line => line !== null)
    .map(([, bytes, files, path]) => ({ bytes: Number(bytes), files: Number(files), path: path! }));
  const large = total && homeFoldersLeftOut(total, units) || [];
  // A session never stays out, nor a folder around one: the save fails then. A closed setting is left out and named like any other file. What is in a folder that stays out needs no word of its own.
  const shut = lines.filter(line => line.startsWith("shut ")).map(line => line.slice(5)).filter(path => exact(path) && !isOneOf(SESSIONS, path) && !large.some(folder => within(path, folder.path)));
  const all = [...large, ...shut.map(path => ({ path, again: AGAIN.test(path), shut: true as const }))].sort((a, b) => a.path < b.path ? -1 : 1);
  return all.length ? all : undefined;
}
