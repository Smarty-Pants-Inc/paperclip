// Fork: what of an agent's home stays out of a save that would be too large. The sandbox's own find and awk list real files.
import { execFile } from "node:child_process";
import { cp, mkdir, mkdtemp, readdir, rm, stat, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { captureNativeHarnessArchive } from "./native-harness-backup-archive.js";
import { homeFoldersLeftOut, homeEntriesNotSaved, homePackageBrokeOff, homePackageRefused, homesBrokeOff, homeSavedWhole, homeStep, measureHome, nativeHomeLimit, type HomeBrokeOff, type HomeUnit } from "./native-home-limit.fork.js";
import { syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";

const run = promisify(execFile), roots: string[] = [], real = { ...nativeHomeLimit }, home = "pi-sessions/one/pi-home";
afterEach(async () => { Object.assign(nativeHomeLimit, real); await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

let asked: string[] = [];
const execute = (fail: (script: string) => boolean = () => false): CommandManagedRuntimeRunner["execute"] => async ({ command, args = [] }) => {
  asked.push(args[1]!);
  const common = { signal: null, startedAt: new Date().toISOString(), pid: null };
  if (fail(args[1]!)) return { ...common, exitCode: null, timedOut: true, stdout: "", stderr: "" };
  const { stdout, stderr } = await run(command, args, { maxBuffer: 64 * 1024 * 1024 });
  return { ...common, exitCode: 0, timedOut: false, stdout, stderr };
};
async function box(files: Record<string, number>) {
  const root = await mkdtemp(join(tmpdir(), "home-limit-"));
  roots.push(root); asked = [];
  for (const [path, bytes] of Object.entries({ [`${home}/agent/settings.json`]: 2, "runner-state.json": 2, ...files })) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), ""); await truncate(join(root, path), bytes);
  }
  return root;
}
const all = async (root: string, runner = { execute: execute() }, excludeEntries: string[] = [], brokeOff?: HomeBrokeOff) =>
  (await measureHome({ runner, stateDirectory: root, home, excludeEntries, brokeOff })).notSaved;
const measure = async (...input: Parameters<typeof all>) => (await all(...input))?.leftOut;
const inHome = (files: Record<string, number>) => Object.fromEntries(Object.entries(files).map(([path, bytes]) => [`${home}/${path}`, bytes]));
const unit = (path: string, bytes: number, files = 1, copy = false): HomeUnit => ({ path, bytes, files, copy });

describe("the largest folders of a home", () => {
  const limits = { maxBytes: 100, maxFiles: 100, kept: 0.9 };
  it("leaves nothing out of a home that fits", () => {
    expect(homeFoldersLeftOut({ bytes: 100, files: 100 }, [unit("a", 100, 100)], ["a"], limits)).toBeUndefined();
  });
  it("never takes Pi's own folder, however large it is beside the others", () => {
    const units = [unit("agent", 80), unit("agent/sessions", 79), unit("notes", 10), unit("notes/a", 9), unit("data", 30), unit("data/b", 30)];
    expect(homeFoldersLeftOut({ bytes: 120, files: 6 }, units, ["agent", "notes", "data"], limits)).toEqual({ reason: "too_large", paths: ["data/b"], missed: ["data/b"], keep: true });
  });
  it("saves the conversation alone when even the smallest rest doesn't fit", () => {
    const units = [unit("agent", 200), unit("notes", 10), unit("scratch", 5), unit("My files", 1)];
    expect(homeFoldersLeftOut({ bytes: 216, files: 4 }, units, ["agent", "notes", "scratch", "My files"], limits))
      .toEqual({ reason: "too_large", paths: ["My files", "notes", "scratch"], missed: ["My files", "notes"], keep: true });
    // One name that can't stay out by itself would keep the save refused for ever.
    expect(homeFoldersLeftOut({ bytes: 216, files: 4 }, [...units, unit("it's $5", 200)], ["agent", "notes", "it's $5"], limits)).toEqual({ reason: "too_large", paths: ["."], missed: ["."], keep: true });
    expect(homeEntriesNotSaved(home, { packages: [], leftOut: homeFoldersLeftOut({ bytes: 216, files: 1 }, [], ["$"], limits)! })).toEqual([home]);
  });
  it("tells a person neither about a work copy under scratch nor about what a tool fills again", () => {
    const units = [unit("scratch", 100, 1), unit("scratch/pc", 100, 1, true), unit("web", 100), unit("web/node_modules", 100), unit("reports", 100), unit("reports/may", 100)];
    expect(homeFoldersLeftOut({ bytes: 300, files: 3 }, units, ["scratch", "web", "reports"], limits))
      .toEqual({ reason: "too_large", paths: ["reports/may", "scratch/pc", "web/node_modules"], missed: ["reports/may"], keep: true });
  });
  it("keeps no sandbox for what a tool fills again, but for a folder under scratch", () => {
    const keep = (path: string, copy = false) => homeFoldersLeftOut({ bytes: 200, files: 2 }, [unit(path.split("/")[0]!, 200), unit(path, 200, 1, copy)], [path.split("/")[0]!], limits)?.keep;
    expect([keep(".cache/x"), keep(".npm/_logs"), keep("web/node_modules"), keep("scratch/pc", true), keep(".local/share"), keep(".bun/bin")]).toEqual([false, false, false, true, true, true]);
  });
  it("never takes a program's settings or its own session files, however large, nor a folder around them", () => {
    const units = [unit(".local", 150), unit(".local/state", 120), { ...unit(".local/state/tool", 90), own: true }, unit(".local/state/logs", 30), unit(".local/share", 30), unit("config", 5), unit("notes", 40)];
    expect(homeFoldersLeftOut({ bytes: 195, files: 7 }, units, [".local", "config", "notes"], { ...limits, maxBytes: 110 })?.paths).toEqual([".local/share", ".local/state/logs", "notes"]);
  });
  it("puts back what went before a larger one did", () => {
    const units = [unit("work", 105), unit("work/it's *", 95), unit("work/a", 10), unit("notes", 8), unit("notes/a", 8)];
    expect(homeFoldersLeftOut({ bytes: 113, files: 5 }, units, ["work", "notes"], limits)?.paths).toEqual(["work"]);
  });
  it("takes the folder around a name that no checkpoint can leave out", () => {
    const units = [unit("work", 200), unit("work/it's *", 199), unit("work/a", 1)];
    expect(homeFoldersLeftOut({ bytes: 200, files: 2 }, units, ["work"], limits)?.paths).toEqual(["work"]);
  });
});

describe("a home measured in its sandbox", () => {
  it("is left whole when it fits, with one command and nothing written", async () => {
    const root = await box(inHome({ "data/one-large-file": 300 * 1024 * 1024, "notes/a.md": 5 })), before = await readdir(root, { recursive: true });
    expect(await measure(root)).toBeUndefined();
    expect(asked).toHaveLength(1);
    expect(await readdir(root, { recursive: true })).toEqual(before);
  });
  it("goes into the save whole when it fits, byte for byte in size", async () => {
    const root = await box({ ...inHome({ "data/one-large-file": 300 * 1024 * 1024, "My files/a.md": 5 }), "pi-sessions/one/session.jsonl": 9 });
    const runner = { execute: execute(), async syncOut(operations: { operationId: string; files: { sourcePath: string; targetPath: string }[] }[]) {
      for (const file of operations.flatMap(operation => operation.files)) await cp(file.sourcePath, file.targetPath, { recursive: true });
      return { operations: operations.map(({ operationId, files }) => ({ operationId, filesTransferred: files.length, bytesTransferred: 0 })) };
    } } as unknown as CommandManagedRuntimeRunner;
    const saved = await mkdtemp(join(tmpdir(), "home-saved-")); roots.push(saved);
    const out = async (excludeEntries: string[]) => { await syncRemoteRunnerDirectoryOut({ runner, sourcePath: root, targetPath: join(saved, "all/runner"), mode: 0o700, excludeEntries }); };
    await out(homeEntriesNotSaved(home, await all(root)));
    await captureNativeHarnessArchive(join(saved, "all"), join(saved, "archive"));
    expect((await stat(join(saved, "all/runner", home, "data/one-large-file"))).size).toBe(300 * 1024 * 1024);
    expect((await stat(join(saved, "archive"))).size).toBeGreaterThan(300 * 1024 * 1024);
    await rm(join(saved, "all"), { recursive: true });
    await out([`${home}/My files`, `${home}/data`]);
    expect((await readdir(join(saved, "all/runner", home))).sort(), "a name with a space can stay out").toEqual(["agent"]);
  }, 60_000);
  it("is cut by size, also by one large file, and by the number of files", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 1000, maxFiles: 40 });
    expect(await measure(await box(inHome({ "core": 5000, "notes/a.md": 5 })))).toEqual({ reason: "too_large", paths: ["core"], missed: ["core"], keep: true });
    const many = Object.fromEntries(Array.from({ length: 60 }, (_, n) => [`scratch/pc/src/${n}`, 1]));
    expect(await measure(await box(inHome({ ...many, "scratch/pc/.git/HEAD": 1, "scratch/notes.md": 5 }))))
      .toEqual({ reason: "too_large", paths: ["scratch/pc"], missed: [], keep: true });
  });
  it("counts nothing that the save leaves out anyway", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 1000 });
    const root = await box(inHome({ "go/pkg/mod/a": 5000, "notes/a.md": 5 }));
    expect(await measure(root, { execute: execute() }, [`${home}/go/pkg`])).toBeUndefined();
  });
  it("goes along whole when its listing takes too long or never answers, unless a package broke off within the hour", async () => {
    const root = await box(inHome({ "notes/a.md": 5, "scratch/pc/a": 1, "My files/a": 1 }));
    const brokeOff: HomeBrokeOff = { step: 1, at: new Date().toISOString(), reason: "too_slow", bytes: 100, files: 10 };
    const alone = { reason: "too_slow", paths: ["My files", "notes", "scratch"], missed: ["My files", "notes"], keep: true, brokeOff };
    const silent = { execute: execute(script => script.includes("-mindepth")) };
    expect(await all(root, silent)).toBeUndefined();
    expect(await measure(root, silent, [], brokeOff)).toEqual(alone);
    expect(await measure(root, { execute: execute(() => true) }, [], brokeOff), "not even its names").toEqual({ ...alone, paths: ["."], missed: ["."] });
    nativeHomeLimit.listSeconds = 0.000001;
    expect(await all(root)).toBeUndefined();
    expect(await measure(root, undefined, [], brokeOff)).toEqual(alone);
  });
  it("says nothing about a session without a home", async () => {
    const root = await mkdtemp(join(tmpdir(), "home-limit-")); roots.push(root);
    expect(await measure(root)).toBeUndefined();
  });
  it("keeps a large file of an agent's earlier session and lets the logs beside it go", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 1000 });
    const root = await box(inHome({ ".local/state/tool/sessions/one.jsonl": 800, ".local/state/other/log": 700, ".local/state/third/talk.jsonl": 20, "notes/a.md": 5 }));
    expect(await measure(root)).toEqual({ reason: "too_large", paths: [".local/state/other"], missed: [], keep: true });
  });
  it("is left out after a package that broke off, and tried again an hour later or when it is a quarter smaller", async () => {
    const root = await box(inHome({ "notes/a.md": 5, "config/tool": 1, "scratch/a": 1, ".local/share/a": 1, ".local/state/log/a": 1, ".local/state/tool/sessions/one": 1 }));
    const broke = new Error("Boat command result_unconfirmed, evidence=unknown (possibly ran)."), size = { bytes: 1_700_000_000, files: 34_000 }, longAgo = Date.now() - 300_000;
    try {
      expect(homePackageBrokeOff("box", 0, size, Date.now(), broke), "it ended at once").toBe(false);
      expect(homePackageBrokeOff("box", 0, { bytes: 5_000_000, files: 100 }, longAgo, broke), "a small home is not what takes long").toBe(false);
      expect(homePackageBrokeOff("box", 0, size, longAgo, new Error("runner_harness_state_mismatch"))).toBe(false);
      expect(homesBrokeOff.has("box")).toBe(false);
      expect(homePackageBrokeOff("box", 0, size, longAgo, broke)).toBe(true);
      const first = homesBrokeOff.get("box")!, now = Date.parse(first.at);
      expect(first).toMatchObject({ step: 1, reason: "too_slow", ...size });
      expect([0, 59, 60, 600].map(minutes => homeStep(first, size, now + minutes * 60_000))).toEqual([1, 1, 0, 0]);
      expect([homeStep(first, { bytes: size.bytes * 0.8, files: size.files }, now), homeStep(first, { ...size, bytes: size.bytes * 0.75 }, now), homeStep(first, { ...size, files: 25_500 }, now), homeStep(first, undefined, now)]).toEqual([1, 0, 0, 1]);
      const small: HomeBrokeOff = { ...first, bytes: 5, files: 5 };
      expect(await measure(root, undefined, [], small)).toEqual({ reason: "too_slow", paths: [".local/share", ".local/state/log", "notes", "scratch"], missed: ["notes"], keep: true, brokeOff: small });
      expect(await all(root, undefined, [], first), "it became much smaller").toBeUndefined();
      expect(homePackageBrokeOff("box", 1, size, longAgo, broke)).toBe(true);
      const second = { ...homesBrokeOff.get("box")!, bytes: 5, files: 5 };
      expect(await measure(root, undefined, [], second)).toEqual({ reason: "too_slow", paths: ["."], missed: ["."], keep: true, brokeOff: second });
      expect(homePackageBrokeOff("box", 2, size, longAgo, broke), "nothing smaller is left").toBe(false);
      homeSavedWhole("box");
      expect(homesBrokeOff.has("box")).toBe(false);
    } finally { homeSavedWhole("box"); }
  });
  it("is left out when the archive refuses it twice, or once when nobody knows its size", () => {
    const refused = new Error("native_harness_archive_invalid"), size = { bytes: 5, files: 5 };
    try {
      homePackageRefused("box", 0, size, new Error("other"));
      homePackageRefused("box", 0, size, refused);
      expect(homesBrokeOff.has("box"), "it can have grown meanwhile").toBe(false);
      homePackageRefused("box", 0, size, refused);
      expect(homesBrokeOff.get("box")).toMatchObject({ step: 1, reason: "refused" });
      homeSavedWhole("box"); homePackageRefused("box", 0, undefined, refused);
      expect(homesBrokeOff.get("box")).toMatchObject({ step: 1, reason: "refused" });
    } finally { homeSavedWhole("box"); }
  });
  // Seen on a real conversation: one checkout with 3.1 GB of packages, 3,980 MB in 89,967 files in all.
  it("goes along without the packages of a checkout, and with the checkout itself", async () => {
    const root = await box(inHome({ "scratch/app/package.json": 2, "scratch/app/src/a.ts": 5, "scratch/app/packages/ui/package.json": 2, "scratch/app/packages/ui/node_modules/b/index.js": 1,
      // Not of a checkout, or not only packages: they stay.
      ".bun/install/global/package.json": 2, ".bun/install/global/node_modules/tool/cli.js": 3, "package.json": 2, "node_modules/own/cli.js": 3,
      "scratch/kept/package.json": 2, "scratch/kept/node_modules/patched/index.js": 4, "scratch/none/node_modules/c/index.js": 1 }));
    const git = (at: string, ...args: string[]) => run("git", ["-C", join(root, home, at), "-c", "user.name=a", "-c", "user.email=a@b", ...args]);
    await run("sh", ["-c", 'mkdir -p "$1/node_modules" && cd "$1/node_modules" && seq 100001 | xargs touch && truncate -s 3100M big', "fill", join(root, home, "scratch/app")]);
    for (const at of ["scratch/app", "scratch/kept", "scratch/none"]) await git(at, "init", "-q");
    await git("scratch/kept", "add", "-f", "."); await git("scratch/kept", "commit", "-qm", "one");
    const notSaved = await all(root);
    expect(notSaved).toEqual({ packages: ["scratch/app/node_modules", "scratch/app/packages/ui/node_modules"] });
    const saved = await mkdtemp(join(tmpdir(), "home-saved-")); roots.push(saved);
    const { stdout } = await run("tar", [...homeEntriesNotSaved(home, notSaved).map(entry => `--exclude=./${entry}`), "-cf", join(saved, "a.tar"), "-C", root, "."]).then(() => run("tar", ["-tf", join(saved, "a.tar")]));
    for (const path of ["scratch/app/src/a.ts", "scratch/app/.git/HEAD", "scratch/app/packages/ui/package.json", "scratch/kept/node_modules/patched/index.js", "scratch/none/node_modules/c/index.js", "node_modules/own/cli.js",
      ".bun/install/global/node_modules/tool/cli.js"]) expect(stdout).toContain(`./${home}/${path}\n`);
    expect(stdout).not.toContain("scratch/app/node_modules");
  }, 90_000);
  // Seen on a real conversation of 0.6 MB: two checkouts with their packages, 262,044 files and 11.6 GB.
  it("lists 262,044 files in well under a minute and names the two checkouts", async () => {
    const root = await box(inHome({ "scratch/notes.md": 5 }));
    for (const [name, count] of [["pc", 140_000], ["up", 122_000]] as const) {
      const at = join(root, home, "scratch", name);
      await run("sh", ["-c", `mkdir -p "$1/.git" "$1/node_modules/.bin" && cd "$1/node_modules" && seq ${count} | xargs touch && truncate -s 5800M big && ln -s ../1 .bin/one`, "fill", at]);
    }
    const started = Date.now(), leftOut = await measure(root), took = Date.now() - started;
    process.stdout.write(`LISTED 262,000 files in ${took} ms\n`);
    expect(leftOut).toEqual({ reason: "too_large", paths: ["scratch/pc", "scratch/up"], missed: [], keep: true });
    expect(homeEntriesNotSaved(home, { leftOut, packages: [] })).toEqual([`${home}/scratch/pc`, `${home}/scratch/up`]);
    expect(took).toBeLessThan(30_000);
  }, 180_000);
});
