// Fork: a Pi session's home holds whatever the agent's tools put there. The save of a conversation carries it, and one archive has
// a limit. A home over that limit took the conversation down with it: every save was refused, after the whole package had been
// made and brought over. A smaller one can still take longer than its sandbox lets one command run, and was never saved either.
// Now the home is measured first. The conversation is always saved. When the home doesn't fit, its largest folders stay out of
// that save until the rest does, and the save names them. A package that broke off is not made again: the next one is smaller.
import { createHash } from "node:crypto";
import { posix } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { MAX_NATIVE_HARNESS_BYTES, MAX_NATIVE_HARNESS_ENTRIES } from "./native-harness-backup-archive.js";

/** A home within the archive's own limits is saved whole. One beyond them is cut down to `kept` of them, so that it can grow a
 * little until the next save. How long a package takes, only trying shows (homePackageBrokeOff). A test can change these. */
export const nativeHomeLimit = { maxBytes: MAX_NATIVE_HARNESS_BYTES, maxFiles: MAX_NATIVE_HARNESS_ENTRIES - 100, kept: 0.9,
  /** How long the sandbox may list the home. */ listSeconds: 25,
  /** A package that broke off sooner, or was smaller than this, didn't break off because of its size. */ slowMs: 60_000, slowBytes: 50_000_000, slowFiles: 2_000,
  /** So long after the last break-off the whole home is tried again: a sandbox has bad minutes, too. */ retryMs: 60 * 60_000 };

/** The program's own folder and settings, and the note that tells its driver where its caches are: never among the largest that
 * stay out. The conversation itself is not in the home. */
export const HOME_ALWAYS_SAVED: readonly string[] = ["agent", "config", ".config", ".pi", ".paperclip-cache-layout"];
/** Here a program keeps the sessions it had. A folder in it that holds session files always stays in, too. */
const STATE = ".local/state";
/** Folders a tool fills again by itself. No sandbox is kept for them alone. */
const REFILLED = new Set(["node_modules", ".cache", "cache", ".npm"]);
/** Nor is a person told about them, or about what an agent's tools installed. */
const TOOLS = new Set([...REFILLED, ".bun", ".cargo", ".rustup", ".local"]);
/** The path that stands for all of the home. */
const WHOLE = ".";
const LISTED = 400, CHECKOUTS = 200;

/** A package from this sandbox broke off because it took too long, or was refused: what the next one holds, when that was, and
 * how large the home was, if it could be listed. `step` 1: the conversation with the program's own files. 2: its file alone. */
export type HomeBrokeOff = { step: 1 | 2; at: string; reason: "too_slow" | "refused"; bytes?: number; files?: number };
/** What a save doesn't hold of the home. `missed`: those a person might miss. `keep`: a tool doesn't fill all of them again. */
export type HomeLeftOut = { reason: "too_large" | HomeBrokeOff["reason"]; paths: string[]; missed: string[]; keep: boolean; brokeOff?: HomeBrokeOff };
/** An entry of the home, or an entry of a folder in it, with everything below it. `copy`: it is a work copy of a repository.
 * `own`: it holds session files of a program. */
export type HomeUnit = { bytes: number; files: number; copy: boolean; own?: boolean; path: string };
type Size = { bytes: number; files: number };
/** What of the home a save doesn't hold. `packages`: those of a checkout, which its package manager fetches again (measureHome). */
export type HomeNotSaved = { leftOut?: HomeLeftOut; packages: string[] };

const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const top = (path: string) => path.split("/")[0]!;
/** A name that a checkpoint can leave out exactly (archiveExcludeArgs): nothing a shell or tar would read as a pattern. */
export const isExactExcludeName = (name: string) => name !== "." && name !== ".." && /^[^\u0000-\u001f\u007f/'"\\*?[\]`$!]+$/u.test(name);
const canStayOut = (path: string) => path.split("/").every(isExactExcludeName);

/** The home below the Runner's own directory, as paperclip-pi-driver lays it out. */
export const piHomeDirectory = (normalizedSessionId: string) =>
  `pi-sessions/${createHash("sha256").update(normalizedSessionId).digest("hex")}/pi-home`;

/** Those folders as a checkpoint leaves them out. */
export const homeEntriesNotSaved = (home: string, notSaved: HomeNotSaved | undefined) =>
  [...notSaved?.packages ?? [], ...notSaved?.leftOut?.paths ?? []].map(path => path === WHOLE ? home : posix.join(home, path));

const refilled = (path: string, tools: ReadonlySet<string> = REFILLED) => path.split("/").some(part => tools.has(part));
const withoutHome = (reason: HomeLeftOut["reason"]): HomeLeftOut => ({ reason, paths: [WHOLE], missed: [WHOLE], keep: true });

/** The conversation alone: all of the home stays out, but for what is always saved and the folders with session files (`own`; `beside`
 * is what lies next to them). A folder whose name can't stay out by itself takes all of the home with it: the program's driver makes
 * its own folder and settings anew at every launch. */
function conversationAlone(reason: HomeLeftOut["reason"], names: readonly string[], own: readonly string[] = [], beside: readonly string[] = []): HomeLeftOut {
  const around = (name: string) => own.some(path => path.startsWith(`${name}/`));
  const paths = [...names.filter(name => !HOME_ALWAYS_SAVED.includes(name)), ...own.length ? beside.filter(path => !own.includes(path)) : []].filter(path => !around(path)).sort();
  if (!paths.every(canStayOut)) return withoutHome(reason);
  return { reason, paths, missed: paths.filter(path => !refilled(path, TOOLS) && path !== "scratch"), keep: paths.some(path => !refilled(path)) };
}

/** The largest go until the rest fits; a work copy goes whole. When that is not enough, the conversation is saved alone. */
export function homeFoldersLeftOut(total: { bytes: number; files: number }, listed: readonly HomeUnit[], names: readonly string[],
  limits: Pick<typeof nativeHomeLimit, "maxBytes" | "maxFiles" | "kept"> = nativeHomeLimit): HomeLeftOut | undefined {
  if (total.bytes <= limits.maxBytes && total.files <= limits.maxFiles) return undefined;
  let { bytes, files } = total;
  const fits = { bytes: () => bytes <= limits.maxBytes * limits.kept, files: () => files <= limits.maxFiles * limits.kept };
  const inside = (path: string, folder: string) => path.startsWith(`${folder}/`);
  const copies = listed.filter(unit => unit.copy), units = listed.filter(unit => !copies.some(copy => inside(unit.path, copy.path)));
  const own = [...HOME_ALWAYS_SAVED, ...units.filter(unit => unit.own).map(unit => unit.path)];
  const free = units.filter(unit => !own.some(path => path === unit.path || inside(unit.path, path) || inside(path, unit.path)) && canStayOut(unit.path));
  const left = new Map<string, HomeUnit>();
  const take = (from: HomeUnit[]) => {
    for (const size of ["bytes", "files"] as const) for (const unit of [...from].sort((a, b) => b[size] - a[size])) {
      if (fits[size]()) break;
      if (left.has(unit.path) || [...left.keys()].some(path => inside(unit.path, path))) continue;
      // A whole folder takes the place of what already went out of it.
      for (const [path, within] of left) if (inside(path, unit.path)) { left.delete(path); bytes += within.bytes; files += within.files; }
      left.set(unit.path, unit); bytes -= unit.bytes; files -= unit.files;
    }
    return fits.bytes() && fits.files();
  };
  // First what lies deepest, then whole folders. What is left then is the program's own.
  if (!take(free.filter(unit => !units.some(other => inside(other.path, unit.path)))) && !take(free)
    && (bytes > limits.maxBytes || files > limits.maxFiles)) return conversationAlone("too_large", names);
  // What went before a larger one did comes back when there is room after all.
  for (const unit of [...left.values()].sort((a, b) => a.bytes - b.bytes || a.files - b.files)) {
    bytes += unit.bytes; files += unit.files;
    if (fits.bytes() && fits.files()) left.delete(unit.path);
    else { bytes -= unit.bytes; files -= unit.files; }
  }
  const missed = ({ path, copy }: HomeUnit) => !refilled(path, TOOLS) && !(copy && top(path) === "scratch");
  const gone = [...left.values()].sort((a, b) => a.path < b.path ? -1 : 1);
  return gone.length ? { reason: "too_large", paths: gone.map(unit => unit.path), missed: gone.filter(missed).map(unit => unit.path),
    keep: gone.some(unit => !refilled(unit.path)) } : undefined;
}

/** What this process knows of its sandboxes. A lease carries it as well (HomeLeftOut.brokeOff), for the next process. */
export const homesBrokeOff = new Map<string, HomeBrokeOff>();
const refusals = new Map<string, number>();
/** The whole home was saved after all. */
export function homeSavedWhole(sandbox: string) { homesBrokeOff.delete(sandbox); refusals.delete(sandbox); }

/** What the next package holds: all of the home again an hour after the last one broke off, or when it is a quarter smaller. */
export function homeStep(brokeOff: HomeBrokeOff | null | undefined, size: Size | undefined, now = Date.now()): 0 | 1 | 2 {
  if (!brokeOff || !(now - Date.parse(brokeOff.at) < nativeHomeLimit.retryMs)) return 0;
  const smaller = (part: "bytes" | "files") => size !== undefined && brokeOff[part] !== undefined && size[part] <= brokeOff[part] * 0.75;
  return smaller("bytes") || smaller("files") ? 0 : brokeOff.step;
}

/** The sandbox or its provider broke a package off because it took too long, or nobody can confirm its end. The next one is smaller. */
export function homePackageBrokeOff(sandbox: string, step: 0 | 1 | 2, home: Size | undefined, startedAt: number, error: unknown): boolean {
  if (step === 2 || Date.now() - startedAt < nativeHomeLimit.slowMs || !(error instanceof Error)
    || step === 0 && home && home.bytes < nativeHomeLimit.slowBytes && home.files < nativeHomeLimit.slowFiles
    || !/result_unconfirmed|snapshot_failed: timeout|sync deadline exceeded|signed download failed: deadline|timed? ?out/i.test(error.message)) return false;
  homesBrokeOff.set(sandbox, { step: step === 0 ? 1 : 2, at: new Date().toISOString(), reason: "too_slow", ...home });
  return true;
}

/** The archive refused a package after all: the home grew meanwhile, or something in it can't be saved. Once more, then without it. */
export function homePackageRefused(sandbox: string, step: 0 | 1 | 2, home: Size | undefined, error: unknown) {
  if (step === 2 || !(error instanceof Error) || error.message !== "native_harness_archive_invalid") return;
  const times = (refusals.get(sandbox) ?? 0) + 1;
  refusals.set(sandbox, times);
  if (times >= (home ? 2 : 1)) homesBrokeOff.set(sandbox, { step: step === 0 ? 1 : 2, at: new Date().toISOString(), reason: "refused", ...home });
}

/**
 * Measures the Runner's directory in the sandbox, by names and sizes only, and says what of the home has to stay out of its save.
 * One command, and it writes nothing. A home that can't be listed in time may still be packed in time: it goes along whole, unless a
 * package from this sandbox broke off within the hour.
 *
 * The packages of a checkout never go along: node_modules beside a package.json, as in a work folder's own save
 * (EXCLUDED_DEPENDENCY_MARKERS), only inside a repository in the home and only when Git tracks nothing in it. A tool's global
 * folder can look the same but is in no repository: the programs an agent installed for itself stay.
 */
export async function measureHome(input: { runner: Pick<CommandManagedRuntimeRunner, "execute">; stateDirectory: string; home: string;
  excludeEntries: readonly string[]; brokeOff?: HomeBrokeOff | null }): Promise<{ notSaved?: HomeNotSaved; size?: Size; step: 0 | 1 | 2 }> {
  const skipped = input.excludeEntries.map(entry => `-path ${quoted(`./${entry}`)}`).join(" -o ");
  const enter = `export LC_ALL=C; cd ${quoted(input.stateDirectory)} || exit 1; test -d ${quoted(`./${input.home}`)} || exit 0; `
    + `ls -A ${quoted(`./${input.home}`)} | sed 's/^/name /'; (cd ${quoted(`./${input.home}`)} && test -d ${STATE} || exit 0; ls -A .local | sed 's|^|beside .local/|'; `
    + `ls -A ${STATE} | sed 's|^|beside ${STATE}/|'; for state in ${STATE}/* ${STATE}/.[!.]*; do test -d "$state" || continue; `
    + `test -z "$(find "$state" \\( -type f -name '*.jsonl' -o -type d -name 'session*' \\) -print 2>/dev/null | head -n 1)" || printf 'kept %s\\n' "$state"; done); `;
  const measure = `find . -maxdepth 0 -printf '' 2>/dev/null || { echo unsupported; exit 0; }; `
    + `limit=; if command -v timeout >/dev/null 2>&1; then limit='timeout ${nativeHomeLimit.listSeconds}'; fi; `
    + `{ $limit find . -mindepth 1 ${skipped ? `\\( ${skipped} \\) -prune -o ` : ""}-printf '%y %s %P\\n' 2>/dev/null; echo "end $?"; } | awk -v home=${quoted(`${input.home}/`)} `
    + `-v maxbytes=${nativeHomeLimit.maxBytes} -v maxfiles=${nativeHomeLimit.maxFiles} '`
    + `$1 == "end" { late = $2 == 124; ended = 1; next } `
    + `{ size = $1 == "f" ? $2 : 0; path = $0; sub(/^[^ ]* [^ ]* /, "", path); bytes += size; files++; if (index(path, home) != 1) next; `
    + `rel = substr(path, length(home) + 1); at = index("/" rel "/", "/node_modules/"); `
    + `if (at) { dir = substr(rel, 1, at - 2); if (at > 2) { mod = dir "/node_modules"; ms[mod] += size; mc[mod]++; if (rel == mod && $1 != "d") delete mc[mod] } } `
    + `else if (rel ~ /\\/\\.git$/) repo[substr(rel, 1, length(rel) - 5)] = 1; else if ($1 == "f" && rel ~ /\\/package\\.json$/) pkg[substr(rel, 1, length(rel) - 13)] = 1; `
    + `n = split(rel, p, "/"); s[p[1]] += size; c[p[1]]++; `
    + `if (n > 1) { u = p[1] "/" p[2]; s[u] += size; c[u]++; if (p[2] == ".git") copy[p[1]] = 1; else if (n > 2 && p[3] == ".git") copy[u] = 1; `
    + `if (n > 2 && u == "${STATE}") { u = u "/" p[3]; s[u] += size; c[u]++; if (path ~ /\\.jsonl$/ || path ~ /\\/sessions?\\//) own[u] = 1 } } } `
    + `END { if (!ended || late) { print "late"; exit } `
    + `for (mod in mc) { dir = substr(mod, 1, length(mod) - 13); if (!(dir in pkg)) continue; for (up = dir; up != "" && !(up in repo);) if (!sub(/\\/[^\\/]*$/, "", up)) up = ""; `
    + `if (up != "") printf "packages %.0f %d %s\\n", ms[mod], mc[mod], mod } printf "total %.0f %d\\n", bytes, files; `
    // Only a home that is too large has to be looked at more closely.
    + `if (bytes > maxbytes || files > maxfiles) for (u in s) printf "%s %.0f %d %d %s\\n", (u in own) ? "own" : "unit", s[u], c[u], (u in copy), u }' | `
    + `{ units=$(cat); printf '%s\\n' "$units" | grep -v '^unit\\|^packages'; `
    + `printf '%s\\n' "$units" | grep '^packages' | sort -k2,2rn | head -n ${CHECKOUTS} | { end=$(($(date +%s) + 8)); while read -r word size count path && test "$(date +%s)" -lt "$end"; do `
    + `if out=$(cd ${quoted(`./${input.home}`)} && cd "./\${path%/node_modules}" && GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_OPTIONAL_LOCKS=0 `
    + `\${limit:+timeout 4} git -c core.fsmonitor=false -c core.hooksPath=/dev/null ls-files -- node_modules 2>/dev/null) && test -z "$out"; then printf 'packages %s %s %s\\n' "$size" "$count" "$path"; fi; done; }; for by in 2 3; do `
    + `printf '%s\\n' "$units" | grep '^unit.*/' | sort -k$by,\${by}rn | head -n ${LISTED}; `
    + `printf '%s\\n' "$units" | grep '^unit' | grep -v / | sort -k$by,\${by}rn | head -n ${LISTED}; done; }; exit 0`;
  const ask = async (script: string, timeoutMs: number) => {
    const result = await input.runner.execute({ command: "sh", args: ["-c", script, "paperclip-home-limit"], bypassSession: true, timeoutMs });
    return result.exitCode === 0 && !result.timedOut ? result.stdout.split("\n").filter(Boolean) : null;
  };
  const listed = await ask(enter + measure, (nativeHomeLimit.listSeconds + 15) * 1_000).catch(() => null);
  const total = /^total (\d+) (\d+)$/.exec(listed?.find(line => line.startsWith("total ")) ?? "");
  // No home yet.
  if (listed && !listed.length) return { step: 0 };
  const lines = total ? listed! : homeStep(input.brokeOff, undefined) === 1 ? listed ?? await ask(enter, 10_000).catch(() => null) ?? [] : [];
  const after = (word: string) => lines.filter(line => line.startsWith(`${word} `)).map(line => line.slice(word.length + 1));
  const names = after("name");
  /** The smaller package. Without its names all of the home stays out. */
  const smaller = (step: 1 | 2) => ({ step, notSaved: { packages: [], leftOut: { brokeOff: input.brokeOff!,
    ...step === 2 || !names.length ? withoutHome(input.brokeOff!.reason) : conversationAlone(input.brokeOff!.reason, names, after("kept"), after("beside")) } } });
  if (!total) {
    const step = homeStep(input.brokeOff, undefined);
    return step ? smaller(step) : { step };
  }
  const size = { bytes: Number(total[1]), files: Number(total[2]) }, units = new Map<string, HomeUnit>(), packages: string[] = [];
  for (const line of lines) {
    const [, kind, bytes, count, copy, path] = /^(unit|own) (\d+) (\d+) ([01]) (.+)$/.exec(line) ?? [];
    if (path) units.set(path, { bytes: Number(bytes), files: Number(count), copy: copy === "1", own: kind === "own", path });
  }
  for (const line of after("packages")) {
    const [, bytes, files, path] = /^(\d+) (\d+) (.+)$/.exec(line) ?? [];
    if (!path || !canStayOut(path)) continue;
    packages.push(path);
    for (const from of [size, ...[...units.values()].filter(unit => path === unit.path || path.startsWith(`${unit.path}/`))]) { from.bytes -= Number(bytes); from.files -= Number(files); }
    units.delete(path);
  }
  const step = homeStep(input.brokeOff, size);
  if (step) return { ...smaller(step), size };
  const leftOut = homeFoldersLeftOut(size, [...units.values()], names);
  // What lies in a folder that stays out as a whole needs no word of its own.
  const own = packages.filter(path => !leftOut?.paths.some(folder => path.startsWith(`${folder}/`))).sort();
  return { step, size, ...leftOut || own.length ? { notSaved: { ...leftOut ? { leftOut } : {}, packages: own } } : {} };
}
