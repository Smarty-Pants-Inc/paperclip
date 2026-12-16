import type { DirectorySnapshot } from "@paperclipai/adapter-utils/workspace-restore-merge";

type Entry = { kind: "dir" } | { kind: "file"; mode: number; hash: string };

/** What a warm copy's refresh changes in the sandbox: each path it touches, with the base it must still hold. */
export interface AgentDirectoryRefreshOperations {
  /** Every touched path and the copy's base for it (null: absent). The sandbox checks these before it changes anything. */
  expect: Record<string, Entry | null>;
  /** Paths to remove, deepest first: absent from the saved files, or of another kind there. */
  remove: string[];
  /** Directories to create: in the saved files, and absent or of another kind in the base. */
  dirs: string[];
  /** Files to write from the delivered files, with their saved mode. */
  write: Array<{ path: string; mode: number }>;
  /** Names this refresh's decision and done markers (see agentDirectoryRefreshDecisionScript). */
  nonce: string;
}

const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

export function refreshOperations(base: DirectorySnapshot, saved: DirectorySnapshot, nonce: string): AgentDirectoryRefreshOperations {
  const remove = [...base.entries].filter(([name, entry]) => saved.entries.get(name)?.kind !== entry.kind).map(([name]) => name)
    .sort((a, b) => (a < b ? 1 : a > b ? -1 : 0));
  const dirs = [...saved.entries].filter(([name, entry]) => entry.kind === "dir" && base.entries.get(name)?.kind !== "dir")
    .map(([name]) => name).sort();
  const write = [...saved.entries].filter(([name, entry]) => entry.kind === "file" && !same(entry, base.entries.get(name)))
    .map(([name, entry]) => ({ path: name, mode: (entry as { mode: number }).mode })).sort((a, b) => (a.path < b.path ? -1 : 1));
  const expect: Record<string, Entry | null> = {};
  for (const name of [...remove, ...dirs, ...write.map(item => item.path)]) {
    expect[name] = (base.entries.get(name) as Entry | undefined) ?? null;
  }
  return { expect, remove, dirs, write, nonce };
}

/**
 * Applies the operations in the sandbox. argv: the delivered directory (ops.json, files/), the copy's root, and the
 * time budget in ms. It first stages every file inside the copy's excluded runtime area with its saved mode. Then it
 * checks that every path it will touch still holds the copy's base, and that a directory it removes holds nothing
 * else; otherwise it exits 3 and changes nothing. It changes nothing either once its budget is spent (exit 4).
 * Before its first change it takes the refresh's decision marker (an atomic mkdir); if the server took it first, after
 * it stopped waiting, the program changes nothing (exit 5). After the decision it removes, creates and renames, which
 * takes milliseconds, and always leaves the done marker, even when a change fails: each path holds either its base or
 * its saved version, never a partial file, and the server knows when no further change can come.
 */
function applyAgentDirectoryRefresh(argv: string[], modules: {
  fs: typeof import("node:fs"); path: typeof import("node:path"); crypto: typeof import("node:crypto");
}): void {
  const { fs, path, crypto } = modules;
  const startedAt = performance.now();
  const [deliveredDir, root, budget] = argv;
  const budgetMs = Number(budget);
  if (!deliveredDir || !root || !path.isAbsolute(root) || path.resolve(root) !== root || fs.realpathSync(root) !== root
    || !Number.isFinite(budgetMs)) {
    throw new Error("Invalid agent directory refresh arguments");
  }
  const ops = JSON.parse(fs.readFileSync(path.join(deliveredDir, "ops.json"), "utf8")) as AgentDirectoryRefreshOperations;
  const full = (name: string) => {
    const parts = name.split("/");
    if (!name || parts.some(part => !part || part === "." || part === ".." || part === ".paperclip-runtime")) throw new Error("Unsafe agent file path");
    return path.join(root, ...parts);
  };
  // Refusals unwind through the staging cleanup below; the caller turns them into exit codes 3 and 4.
  const refuse = (exitCode: number, message: string): never => {
    throw Object.assign(new Error(message), { exitCode });
  };
  const mismatch = (name: string) => refuse(3, `agent directory changed in the sandbox: ${name}`);
  const stat = (file: string) => {
    try { return fs.lstatSync(file); } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
      throw error;
    }
  };
  const holds = (name: string, want: Entry | null) => {
    const s = stat(full(name));
    if (!want) return s === null;
    if (!s || s.isSymbolicLink()) return false;
    if (want.kind === "dir") return s.isDirectory();
    return s.isFile() && s.mode === want.mode
      && crypto.createHash("sha256").update(fs.readFileSync(full(name))).digest("hex") === want.hash;
  };
  const staging = path.join(root, ".paperclip-runtime", `refresh-stage-${process.pid}-${crypto.randomBytes(6).toString("hex")}`);
  fs.mkdirSync(staging, { recursive: true, mode: 0o700 });
  try {
    ops.write.forEach((item, index) => {
      const staged = path.join(staging, String(index));
      fs.copyFileSync(path.join(deliveredDir, "files", ...item.path.split("/")), staged);
      fs.chmodSync(staged, item.mode & 0o777);
    });
    // Check right before the changes, after the slow staging, so the window to a sandbox write stays small.
    for (const [name, want] of Object.entries(ops.expect)) if (!holds(name, want)) mismatch(name);
    // A directory that goes away must hold only what the base has in it: never delete a file the sandbox added.
    const walk = (name: string): void => {
      for (const child of fs.readdirSync(full(name))) {
        const relative = `${name}/${child}`;
        if (!(relative in ops.expect)) mismatch(relative);
        if (ops.expect[relative]?.kind === "dir") walk(relative);
      }
    };
    for (const name of ops.remove) if (ops.expect[name]?.kind === "dir") walk(name);
    if (performance.now() - startedAt >= budgetMs) refuse(4, "agent directory refresh budget spent; nothing changed");
    const markers = path.join(root, ".paperclip-runtime");
    try { fs.mkdirSync(path.join(markers, `refresh-decision-${ops.nonce}`)); } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "EEXIST") refuse(5, "agent directory refresh was cancelled; nothing changed");
      throw error;
    }
    try {
      for (const name of ops.remove) fs.rmSync(full(name), { recursive: true, force: true });
      for (const name of ops.dirs) fs.mkdirSync(full(name), { recursive: true });
      ops.write.forEach((item, index) => {
        fs.mkdirSync(path.dirname(full(item.path)), { recursive: true });
        fs.renameSync(path.join(staging, String(index)), full(item.path));
      });
    } finally {
      fs.mkdirSync(path.join(markers, `refresh-done-${ops.nonce}`), { recursive: true });
    }
  } finally {
    fs.rmSync(staging, { recursive: true, force: true });
  }
}

/**
 * The apply program's own time budget, and how long the server waits for it. A program that starts late cannot change
 * the copy after the server stopped waiting either: the server then takes the decision marker first.
 */
export const warmRefreshApply = { budgetMs: 30_000, timeoutSec: 60, doneWaitSec: 10 };

/**
 * Run when the server does not know whether the apply changed the copy (it timed out or failed unexpectedly). Prints
 * "cancelled" when the server took the decision marker (the program can change nothing, even if it starts later),
 * "done" when the program decided and has made its last change, or "stalled" when it decided and is not done yet.
 */
export function agentDirectoryRefreshDecisionScript(root: string, nonce: string, quote: (value: string) => string): string {
  return [
    "set -u", `markers=${quote(`${root}/.paperclip-runtime`)}`, 'mkdir -p -- "$markers"',
    `if mkdir -- "$markers"/${quote(`refresh-decision-${nonce}`)} 2>/dev/null; then echo cancelled; exit 0; fi`,
    // Whole seconds: a sandbox sleep without fractions must not turn the wait into a burst.
    `i=0; while [ "$i" -lt ${warmRefreshApply.doneWaitSec} ]; do`,
    `  if [ -d "$markers"/${quote(`refresh-done-${nonce}`)} ]; then echo done; exit 0; fi`,
    "  sleep 1; i=$((i + 1))", "done",
    `if [ -d "$markers"/${quote(`refresh-done-${nonce}`)} ]; then echo done; else echo stalled; fi`,
  ].join("\n");
}

// tsx/esbuild keepNames injects this lexical helper into nested functions (as agent-directory-probe.ts does).
const childNameHelper = `const __name=(target,value)=>Object.defineProperty(target,"name",{value,configurable:true});`;

export const agentDirectoryRefreshProgram = `${childNameHelper} const apply=${applyAgentDirectoryRefresh.toString()}; `
  + "try{apply(process.argv.slice(1),{fs:require('node:fs'),path:require('node:path'),crypto:require('node:crypto')});}"
  + "catch(error){if(error&&error.exitCode){process.stderr.write(error.message+'\\n');process.exit(error.exitCode);}throw error;}";
