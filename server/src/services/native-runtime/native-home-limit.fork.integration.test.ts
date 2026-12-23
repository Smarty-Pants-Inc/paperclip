// Fork: what of an agent's home stays out of a save that its archive would refuse. The sandbox's own find and awk list real files, and
// the real archive says what it takes.
import { execFile } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, symlink, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { captureNativeHarnessArchive } from "./native-harness-backup-archive.js";
import { homeExcludeEntries, measureHome, nativeHomeLimit } from "./native-home-limit.fork.js";

const run = promisify(execFile), roots: string[] = [], real = { ...nativeHomeLimit }, home = "pi-sessions/one/pi-home";
afterEach(async () => { Object.assign(nativeHomeLimit, real); await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

/** A save's folder with the Runner's own in it, as the archive gets it. */
async function save(files: Record<string, number>) {
  const root = await mkdtemp(join(tmpdir(), "home-limit-")); roots.push(root);
  for (const [path, bytes] of Object.entries({ "manifest.json": 2, "runner/runner-state.json": 2, [`runner/${home}/agent/settings.json`]: 2,
    ...Object.fromEntries(Object.entries(files).map(([name, size]) => [`runner/${home}/${name}`, size])) })) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), ""); await truncate(join(root, path), bytes);
  }
  return root;
}
const execute: CommandManagedRuntimeRunner["execute"] = async ({ command, args = [] }) => {
  const { stdout, stderr } = await run(command, args, { maxBuffer: 64 * 1024 * 1024 });
  return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, startedAt: new Date().toISOString(), pid: null };
};
const measure = (root: string, excluded: string[] = []) => measureHome({ runner: { execute }, stateDirectory: join(root, "runner"), home, excludeEntries: excluded.map(path => `${home}/${path}`) });
const only = (...paths: string[]) => paths.map(path => ({ path, again: false }));

it("leaves nothing out of a home with as many files as the archive takes, and a folder out of one with one more", async () => {
  const root = await save({ "writing/cache/only.txt": 5 });
  const { stdout } = await run("sh", ["-c", 'cd "$1" && find . -mindepth 1 | wc -l', "count", root]);
  await run("sh", ["-c", 'mkdir "$1/data" && cd "$1/data" && seq "$2" | xargs touch', "fill", join(root, "runner", home), String(100_000 - Number(stdout) - 1)]);
  expect(await measure(root)).toBeUndefined();
  await expect(captureNativeHarnessArchive(root, join(root, "..", `${root.split("/").at(-1)}.tar`))).resolves.toBeUndefined();
  await writeFile(join(root, "runner", home, "one-more"), "");
  await expect(captureNativeHarnessArchive(root, join(root, "..", `${root.split("/").at(-1)}-2.tar`))).rejects.toThrow("native_harness_archive_invalid");
  expect(await measure(root)).toEqual(only("data"));
  await rm(`${root}.tar`); await rm(`${root}-2.tar`);
}, 240_000);

it("lets go first what can be fetched again, then the smallest folder that is enough, and names each", async () => {
  Object.assign(nativeHomeLimit, { maxBytes: 1000 });
  const files = { "work/app/node_modules/a/index.js": 300, "work/app/src/a.ts": 200, ".cache/pip/one": 250, "video": 600, "reports/may.pdf": 90 };
  expect(await measure(await save(files))).toEqual([{ path: ".cache/pip", again: true }, { path: "work/app/node_modules", again: true }]);
  expect(await measure(await save({ ...files, "video": 900 })), "the packages alone were not enough, and then not needed").toEqual(only("video"));
  expect(await measure(await save({ ...files, "video": 900, "work/app/node_modules/a/index.js": 700 }))).toEqual([{ path: "video", again: false }, { path: "work/app/node_modules", again: true }]);
  expect(await measure(await save({ "archive/a": 500, "archive/b": 350, "drafts/a": 200, "drafts/b": 60 }))).toEqual(only("drafts/a"));
});

it("never lets settings or a program's sessions go, however large, and nothing that the save leaves out anyway counts", async () => {
  Object.assign(nativeHomeLimit, { maxBytes: 1000 });
  const kept = { "agent/sessions/prior.jsonl": 400, ".local/state/tool/sessions/talk.jsonl": 400 };
  expect(await measure(await save({ ...kept, ".local/share/one": 300 }))).toEqual(only(".local/share"));
  expect(await measure(await save({ ...kept, "agent/sessions/older.jsonl": 400 })), "nothing makes it fit: packed as before").toBeUndefined();
  expect(await measure(await save({ ...kept, "go/pkg/one": 5000 }), ["go/pkg"])).toBeUndefined();
});

it("leaves a folder whose name can't be written safely where it is, and lets another go or the one around it", async () => {
  Object.assign(nativeHomeLimit, { maxBytes: 1000 });
  expect(await measure(await save({ "writer's draft/a": 700, "My files/a": 400 }))).toEqual(only("My files/a"));
  expect(await measure(await save({ "work/it's *": 1100 }))).toEqual(only("work"));
  expect(await measure(await save({ "writer's draft/a": 1100, "My files/a": 40 }))).toBeUndefined();
});

it("is packed as before when it can't be listed in time or holds a name that no archive takes", async () => {
  Object.assign(nativeHomeLimit, { maxBytes: 1000 });
  expect(await measure(await save({ "data/a": 2000, "notes/two\nlines": 1 }))).toBeUndefined();
  const root = await save({ "data/a": 2000 });
  expect(await measure(root)).toEqual(only("data/a"));
  nativeHomeLimit.listSeconds = 0.000001;
  expect(await measure(root)).toBeUndefined();
});

// Seen on a real conversation: one file that only root could read, and no later turn was saved.
it.skipIf(process.getuid?.() === 0)("leaves out what its user can't read, by itself, and never one of the session's own files", async () => {
  const root = await save({ ".config/tool/a.json": 3, ".config/tool/b.json": 3, "work/shut/a": 3, "work/b": 3, ".cache/x/shut": 3 }), at = (path: string) => join(root, "runner", home, path);
  await symlink("nowhere", at("work/link"));
  for (const path of [".config/tool/a.json", "work/shut", ".cache/x/shut"]) await chmod(at(path), 0);
  const pack = async (leftOut: Awaited<ReturnType<typeof measure>>) => (await run("tar", [...homeExcludeEntries(home, leftOut).map(path => `--exclude=./${path}`), "-cf", join(root, "a.tar"), "-C", join(root, "runner"), "."])
    .then(() => run("tar", ["-tf", join(root, "a.tar")]))).stdout;
  try {
    const leftOut = await measure(root);
    expect(leftOut).toEqual([{ path: ".cache/x/shut", again: true, shut: true }, { path: ".config/tool/a.json", again: false, shut: true }, { path: "work/shut", again: false, shut: true }]);
    await expect(pack(undefined)).rejects.toThrow(/Permission denied/);
    const packed = await pack(leftOut);
    for (const path of [".config/tool/b.json", "work/b", "work/link", "agent/settings.json"]) expect(packed).toContain(`./${home}/${path}\n`);
    // Beside a folder that is too large, and one of them inside such a folder.
    Object.assign(nativeHomeLimit, { maxBytes: 1000 });
    await truncate(at("work/b"), 2000);
    expect(await measure(root)).toEqual([{ path: ".cache/x/shut", again: true, shut: true }, { path: ".config/tool/a.json", again: false, shut: true }, { path: "work/b", again: false }, { path: "work/shut", again: false, shut: true }]);
    await chmod(at("agent/settings.json"), 0);
    await expect(pack(await measure(root))).rejects.toThrow(/agent\/settings.json: Cannot open: Permission denied/);
  } finally { await chmod(at("work/shut"), 0o700); }
});

it.skipIf(process.getuid?.() === 0).each(["agent/settings.json", ".pi/a", ".local/state/tool/sessions/talk.jsonl", ".local/state", ".local"])(
  "never leaves out %s, where a program keeps its sessions: that save fails", async path => {
  const root = await save({ ".pi/a": 3, ".local/state/tool/sessions/talk.jsonl": 3, "work/a": 3 }), at = join(root, "runner", home, path);
  await chmod(at, 0);
  try {
    expect(await measure(root)).toBeUndefined();
    await expect(run("tar", ["-cf", join(root, "a.tar"), "-C", join(root, "runner"), "."])).rejects.toThrow(/Permission denied/);
    // Beside another one that may stay out, it is not named and not left out either.
    await chmod(join(root, "runner", home, "work/a"), 0);
    expect(await measure(root)).toEqual([{ path: "work/a", again: false, shut: true }]);
  } finally { await chmod(at, 0o700); }
});

// Seen on a real conversation of 0.6 MB: two checkouts with their packages, 262,044 files and 11.6 GB.
it("lists 262,000 files and names the packages of two checkouts, not the checkouts", async () => {
  const root = await save({ "scratch/notes.md": 5, "scratch/pc/.git/HEAD": 1, "scratch/up/src/a.ts": 1 });
  for (const [name, count] of [["pc", 140_000], ["up", 122_000]] as const) await run("sh", ["-c",
    `mkdir -p "$1" && cd "$1" && seq ${count} | xargs touch && truncate -s 5800M big`, "fill", join(root, "runner", home, "scratch", name, "node_modules")]);
  const started = Date.now(), leftOut = await measure(root);
  process.stdout.write(`LISTED 262,000 files in ${Date.now() - started} ms\n`);
  expect(leftOut).toEqual([{ path: "scratch/pc/node_modules", again: true }, { path: "scratch/up/node_modules", again: true }]);
}, 180_000);
