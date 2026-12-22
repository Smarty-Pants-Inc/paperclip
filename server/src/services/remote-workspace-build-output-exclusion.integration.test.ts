import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  captureRemoteWorkspaceDirectory,
  REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION,
  restoreRemoteWorkspaceArchive,
} from "./remote-workspace-snapshot-archive.js";

const execute = promisify(execFile);
const gitEnv = {
  ...process.env,
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: os.devNull,
  GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Snapshot Test",
  GIT_COMMITTER_NAME: "Snapshot Test",
  GIT_AUTHOR_EMAIL: "snapshot@example.test",
  GIT_COMMITTER_EMAIL: "snapshot@example.test",
};

type Manifest = {
  schema: string;
  excluded: string[];
  excludedEntries?: Array<{ path: string; byteSize: number }>;
  entries: Array<{ path: string; type: string }>;
};

async function git(cwd: string, ...args: string[]): Promise<string> {
  return (await execute("git", ["-C", cwd, ...args], { env: gitEnv })).stdout.trim();
}

async function commit(cwd: string, ...paths: string[]): Promise<void> {
  await git(cwd, "add", "--", ...(paths.length ? paths : ["."]));
  await git(cwd, "commit", "-qm", "fixture");
}

async function readManifest(archivePath: string): Promise<Manifest> {
  const handle = await fs.open(archivePath, "r");
  try {
    const header = Buffer.alloc(10);
    await handle.read(header, 0, header.length, 0);
    const size = header.readUInt32BE(6);
    const body = Buffer.alloc(size);
    await handle.read(body, 0, size, 10);
    return JSON.parse(body.toString("utf8")) as Manifest;
  } finally {
    await handle.close();
  }
}

async function treeSnapshot(root: string, skipTopLevel: string[] = []): Promise<Record<string, string>> {
  const result: Record<string, string> = {};
  const visit = async (relative: string) => {
    const directory = relative ? path.join(root, relative) : root;
    const names = (await fs.readdir(directory)).sort();
    for (const name of names) {
      const next = relative ? `${relative}/${name}` : name;
      if (!relative && skipTopLevel.includes(name)) continue;
      const target = path.join(root, next);
      const stat = await fs.lstat(target);
      if (stat.isDirectory()) {
        result[next] = `dir:${stat.mode & 0o777}`;
        await visit(next);
      } else if (stat.isSymbolicLink()) {
        result[next] = `link:${await fs.readlink(target)}`;
      } else if (stat.isFile()) {
        const content = await fs.readFile(target);
        result[next] = `file:${stat.mode & 0o777}:${content.length}:${createHash("sha256").update(content).digest("hex")}`;
      }
    }
  };
  await visit("");
  return result;
}

describe("workspace archive excludes only git-ignored build outputs beside a build manifest", () => {
  let scratch: string;

  beforeEach(async () => {
    scratch = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-build-output-exclusion-")));
  });

  afterEach(async () => {
    await fs.rm(scratch, { recursive: true, force: true });
  });

  async function initRepo(name = "workspace"): Promise<string> {
    const workspace = path.join(scratch, name);
    await fs.mkdir(workspace, { recursive: true });
    await git(workspace, "init", "-q", "-b", "main");
    return workspace;
  }

  async function capture(workspace: string, name = "snapshot.pcws") {
    const archivePath = path.join(scratch, name);
    const result = await captureRemoteWorkspaceDirectory({ cwd: workspace, archivePath });
    return { archivePath, result, manifest: await readManifest(archivePath) };
  }

  it("raises the capture policy version for the new exclusion rule", () => {
    expect(REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION).toBeGreaterThanOrEqual(4);
  });

  it("excludes a git-ignored 50 MB dist beside package.json, lists its byte size, and restores the kept tree unchanged", async () => {
    const workspace = await initRepo();
    const distBytes = 50 * 1024 * 1024;
    const extraBytes = Buffer.byteLength("tiny\n");
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.writeFile(path.join(workspace, ".gitignore"), "dist/\n");
    await fs.mkdir(path.join(workspace, "src"));
    await fs.writeFile(path.join(workspace, "src", "main.ts"), "export const value = 1;\n");
    await fs.mkdir(path.join(workspace, "dist", "nested"), { recursive: true });
    await fs.writeFile(path.join(workspace, "dist", "bundle.bin"), Buffer.alloc(distBytes, 0x61));
    await fs.writeFile(path.join(workspace, "dist", "nested", "extra.txt"), "tiny\n");
    await commit(workspace);
    const head = await git(workspace, "rev-parse", "HEAD");

    const { archivePath, result, manifest } = await capture(workspace);
    expect(manifest.excluded).toContain("dist");
    expect(manifest.excludedEntries?.find(entry => entry.path === "dist")).toEqual({ path: "dist", byteSize: distBytes + extraBytes });
    expect(manifest.entries.some(entry => entry.path === "dist" || entry.path.startsWith("dist/"))).toBe(false);

    const restored = path.join(scratch, "restored");
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir: restored, expectedManifestDigest: result.manifestDigest });
    expect(await fs.stat(path.join(restored, ".git")).then(stat => stat.isDirectory())).toBe(true);
    expect(await git(restored, "rev-parse", "HEAD")).toBe(head);
    await expect(fs.stat(path.join(restored, "dist"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(await treeSnapshot(restored, [".git"])).toEqual(await treeSnapshot(workspace, [".git", "dist"]));
    expect(await fs.readFile(path.join(restored, "src", "main.ts"), "utf8")).toBe("export const value = 1;\n");
    expect(manifest.excludedEntries?.find(entry => entry.path === "dist")?.byteSize).toBe(distBytes + extraBytes);
  }, 60_000);

  it("keeps an unignored build directory beside package.json", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.mkdir(path.join(workspace, "build"));
    await fs.writeFile(path.join(workspace, "build", "output.txt"), "kept\n");
    await commit(workspace, "package.json");

    const { manifest } = await capture(workspace);
    expect(manifest.excluded).not.toContain("build");
    expect(manifest.entries.some(entry => entry.path === "build/output.txt")).toBe(true);
  }, 60_000);

  it("keeps an ignored dist directory when no sibling build manifest exists", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, ".gitignore"), "dist/\n");
    await fs.mkdir(path.join(workspace, "dist"));
    await fs.writeFile(path.join(workspace, "dist", "file.txt"), "kept\n");
    await commit(workspace, ".gitignore");

    const { manifest } = await capture(workspace);
    expect(manifest.excluded).not.toContain("dist");
    expect(manifest.entries.some(entry => entry.path === "dist/file.txt")).toBe(true);
  }, 60_000);

  it("keeps an ignored dist directory outside any git work tree", async () => {
    const workspace = path.join(scratch, "outside");
    await fs.mkdir(path.join(workspace, "dist"), { recursive: true });
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.writeFile(path.join(workspace, "dist", "file.txt"), "kept\n");

    const { manifest } = await capture(workspace);
    expect(manifest.excluded).not.toContain("dist");
    expect(manifest.entries.some(entry => entry.path === "dist/file.txt")).toBe(true);
  }, 60_000);

  it("keeps an ignored .cache directory", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.writeFile(path.join(workspace, ".gitignore"), ".cache/\n");
    await fs.mkdir(path.join(workspace, ".cache"));
    await fs.writeFile(path.join(workspace, ".cache", "tool-spill.bin"), "kept\n");
    await commit(workspace, "package.json", ".gitignore");

    const { manifest } = await capture(workspace);
    expect(manifest.excluded).not.toContain(".cache");
    expect(manifest.entries.some(entry => entry.path === ".cache/tool-spill.bin")).toBe(true);
  }, 60_000);

  it("keeps .git and restores valid repository state", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.writeFile(path.join(workspace, "saved.txt"), "saved\n");
    await commit(workspace);
    const head = await git(workspace, "rev-parse", "HEAD");

    const { archivePath, result, manifest } = await capture(workspace);
    expect(manifest.excluded).not.toContain(".git");
    expect(manifest.entries.some(entry => entry.path === ".git")).toBe(true);
    const restored = path.join(scratch, "restored-git");
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir: restored, expectedManifestDigest: result.manifestDigest });
    expect(await fs.stat(path.join(restored, ".git")).then(stat => stat.isDirectory())).toBe(true);
    expect(await git(restored, "rev-parse", "HEAD")).toBe(head);
    expect(await fs.readFile(path.join(restored, "saved.txt"), "utf8")).toBe("saved\n");
  }, 60_000);

  it("keeps a tracked build directory even when an ignore pattern matches its name", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, ".gitignore"), "build/\n");
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.mkdir(path.join(workspace, "build"));
    await fs.writeFile(path.join(workspace, "build", "tracked.txt"), "tracked\n");
    await commit(workspace, ".gitignore", "package.json");
    await git(workspace, "add", "-f", "build/tracked.txt");
    await git(workspace, "commit", "-qm", "track build output");

    const { manifest } = await capture(workspace);
    expect(manifest.excluded).not.toContain("build");
    expect(manifest.entries.some(entry => entry.path === "build/tracked.txt")).toBe(true);
  }, 60_000);

  it("excludes every listed build output name beside the supported build manifests", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, ".gitignore"),
      "dist/\nbuild/\ntarget/\n.turbo/\n.next/\n__pycache__/\n.pytest_cache/\n.gradle/\n.cache/\n");
    const fixtures = [
      { dir: "npm", manifest: "package.json", outputs: [{ name: "dist", file: "out.js" }, { name: ".turbo", file: "cache.json" }] },
      { dir: "cargo", manifest: "Cargo.toml", outputs: [{ name: "target", file: "artifact.rlib" }] },
      { dir: "python", manifest: "pyproject.toml", outputs: [{ name: "__pycache__", file: "mod.pyc" }, { name: ".pytest_cache", file: "state" }] },
      { dir: "maven", manifest: "pom.xml", outputs: [{ name: "build", file: "classes.jar" }] },
      { dir: "gradle-kts", manifest: "build.gradle.kts", outputs: [{ name: ".gradle", file: "state" }, { name: ".next", file: "build-cache" }] },
      { dir: "gradle-groovy", manifest: "build.gradle", outputs: [{ name: "build", file: "libs" }] },
      { dir: "cache", manifest: "package.json", outputs: [], kept: ".cache" },
    ];
    const excludedBytes = new Map<string, number>();
    for (const fixture of fixtures) {
      const directory = path.join(workspace, fixture.dir);
      await fs.mkdir(directory, { recursive: true });
      await fs.writeFile(path.join(directory, fixture.manifest), "fixture\n");
      for (const output of fixture.outputs) {
        await fs.mkdir(path.join(directory, output.name), { recursive: true });
        const bytes = Buffer.from(`${fixture.dir}/${output.name}\n`);
        await fs.writeFile(path.join(directory, output.name, output.file), bytes);
        excludedBytes.set(`${fixture.dir}/${output.name}`, bytes.length);
      }
      if (fixture.kept) {
        await fs.mkdir(path.join(directory, fixture.kept), { recursive: true });
        await fs.writeFile(path.join(directory, fixture.kept, "tool-spill.bin"), "kept\n");
      }
    }
    await commit(workspace);

    const { manifest } = await capture(workspace);
    for (const [excludedPath, byteSize] of excludedBytes) {
      expect(manifest.excluded).toContain(excludedPath);
      expect(manifest.excludedEntries?.find(entry => entry.path === excludedPath)).toEqual({ path: excludedPath, byteSize });
      expect(manifest.entries.some(entry => entry.path === excludedPath || entry.path.startsWith(`${excludedPath}/`))).toBe(false);
    }
    expect(manifest.excluded).not.toContain("cache/.cache");
    expect(manifest.entries.some(entry => entry.path === "cache/.cache/tool-spill.bin")).toBe(true);
  }, 60_000);
});
