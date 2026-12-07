import { promises as fs, type Stats } from "node:fs";
import path from "node:path";

// The terminal-workspace sweep inspects a kept local git workspace with four git
// processes and a full working-tree walk. This stamp covers what that inspection
// read, from file metadata only (no git process, no walk), so the sweep can tell
// that the answer cannot have changed. Anything the stamp cannot cover returns
// null, and the caller inspects as before.

// Proof that a tree found dirty is still dirty, without walking it.
export type GitDirtyWitness =
  // The index differs from HEAD. The stamp covers both.
  | { kind: "staged" }
  // An untracked path that still exists is still untracked while the index is unchanged.
  | { kind: "present"; path: string }
  // A tracked path that is still missing is still deleted while the index is unchanged.
  | { kind: "absent"; path: string }
  // A modified tracked file that nothing has touched since before the inspection.
  | { kind: "unchanged"; path: string; signature: string };

// A file changed this soon before the inspection may have changed during it.
const WITNESS_SETTLE_MS = 2000;
const SAFE_REF = /^[A-Za-z0-9._/-]+$/;

const signature = (stat: Stats) => `${stat.ino}:${stat.size}:${stat.mtimeMs}:${stat.ctimeMs}`;

// null: the path is not there. undefined: it could not be read.
async function lstat(file: string): Promise<Stats | null | undefined> {
  return fs.lstat(file).catch((error: NodeJS.ErrnoException) => error.code === "ENOENT" || error.code === "ENOTDIR" ? null : undefined);
}

async function fileSignature(file: string) {
  const stat = await lstat(file);
  return stat === undefined ? null : stat === null ? "absent" : signature(stat);
}

async function gitDirectories(start: string) {
  let current = await fs.realpath(start).catch(() => null);
  while (current) {
    const marker = path.join(current, ".git");
    const stat = await lstat(marker);
    if (stat === undefined) return null;
    if (stat) {
      let gitDir = marker;
      if (stat.isFile()) {
        const pointer = /^gitdir: (.+)$/m.exec(await fs.readFile(marker, "utf8").catch(() => ""));
        if (!pointer) return null;
        gitDir = path.resolve(current, pointer[1]!.trim());
      } else if (!stat.isDirectory()) return null;
      const commonDir = await fs.readFile(path.join(gitDir, "commondir"), "utf8")
        .then(text => path.resolve(gitDir, text.trim()), () => gitDir);
      return { root: current, gitDir, commonDir };
    }
    const parent = path.dirname(current);
    if (parent === current) return null;
    current = parent;
  }
  return null;
}

// A loose ref's content is its value, so reading it is an exact stamp. A ref
// that is only packed is covered by the packed-refs signature.
async function refStamp(directories: { gitDir: string; commonDir: string }, name: string, depth = 0): Promise<string[]> {
  const parts: string[] = [];
  for (const directory of new Set([directories.gitDir, directories.commonDir])) {
    const text = await fs.readFile(path.join(directory, name), "utf8").then(value => value.trim(), () => null);
    parts.push(`${directory}/${name}=${text ?? "absent"}`);
    const target = text === null ? null : /^ref: (.+)$/.exec(text);
    if (target && SAFE_REF.test(target[1]!) && !target[1]!.includes("..") && depth < 5) {
      parts.push(...await refStamp(directories, target[1]!, depth + 1));
    }
  }
  return parts;
}

export async function gitInspectionStamp(workspacePath: string, baseRef: string | null | undefined): Promise<{ root: string; stamp: string } | null> {
  if (baseRef && (!SAFE_REF.test(baseRef) || baseRef.includes("..") || baseRef.startsWith("/"))) return null;
  const directories = await gitDirectories(workspacePath);
  if (!directories) return null;
  const { root, gitDir, commonDir } = directories;
  // Refs kept in a reftable are not readable as files.
  if (await fileSignature(path.join(commonDir, "reftable")) !== "absent") return null;
  const files = [path.join(gitDir, "index"), path.join(commonDir, "packed-refs"), path.join(commonDir, "config"),
    path.join(gitDir, "config.worktree"), path.join(commonDir, "info", "exclude"), path.join(commonDir, "shallow")];
  const parts = [root, gitDir, commonDir];
  for (const file of files) {
    const stamp = await fileSignature(file);
    if (stamp === null) return null;
    parts.push(`${file}=${stamp}`);
  }
  // The names git tries, in order, for a short ref name.
  const refs = ["HEAD", ...(baseRef ? [baseRef, `refs/${baseRef}`, `refs/tags/${baseRef}`, `refs/heads/${baseRef}`,
    `refs/remotes/${baseRef}`, `refs/remotes/${baseRef}/HEAD`] : [])];
  for (const ref of refs) parts.push(...await refStamp(directories, ref));
  return { root, stamp: parts.join("\n") };
}

// `entries` are `git status --porcelain=v1` lines; their paths are relative to the repository root.
export async function gitDirtyWitness(root: string, entries: readonly string[] | undefined, inspectionStartedAtMs: number): Promise<GitDirtyWitness | null> {
  let witness: GitDirtyWitness | null = null;
  for (const entry of entries ?? []) {
    const index = entry[0], tree = entry[1], name = entry.slice(3);
    if (index !== " " && index !== "?" && index !== "!") return { kind: "staged" };
    // git quotes a path with unusual characters; such a path is not used.
    if (witness || !name || name.startsWith("\"")) continue;
    const file = path.join(root, name);
    const stat = await lstat(file);
    if (index === "?" && stat) witness = { kind: "present", path: file };
    else if (index === " " && tree === "D" && stat === null) witness = { kind: "absent", path: file };
    else if (index === " " && (tree === "M" || tree === "T") && stat && stat.ctimeMs < inspectionStartedAtMs - WITNESS_SETTLE_MS) {
      witness = { kind: "unchanged", path: file, signature: signature(stat) };
    }
  }
  return witness;
}

export async function gitDirtyWitnessHolds(witness: GitDirtyWitness): Promise<boolean> {
  if (witness.kind === "staged") return true;
  const stat = await lstat(witness.path);
  if (witness.kind === "present") return Boolean(stat);
  if (witness.kind === "absent") return stat === null;
  return Boolean(stat) && signature(stat!) === witness.signature;
}
