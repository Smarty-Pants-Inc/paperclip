import { execFile } from "node:child_process";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import { queuedFileLines } from "./first-turn-queued-input.js";
import { createRemoteGitPatchExtractor, extractLocalWorkspaceGitPatch } from "./propose-pull-request-extractors.js";
import { validateProposedPullRequestPatch } from "./propose-pull-request-safety.js";

const run = promisify(execFile);
const folders: string[] = [];
afterEach(async () => { for (const folder of folders.splice(0)) await rm(folder, { recursive: true, force: true }); });

/** Where the note beside a message's file tells the agent to put its copy. */
const copyOf = (id: string, name: string) => /destination: ([^,]+),/.exec(queuedFileLines([
  { id, name, type: "text/csv", byteSize: 3, sha256: "0".repeat(64) }])[0]!)![1]!;
const letter = copyOf("1a2b3c4d", "salaries.csv");
const logo = copyOf("9f8e7d6c", "logo.svg");

async function repository() {
  const folder = await mkdtemp(path.join(os.tmpdir(), "paperclip-reading-copy-"));
  folders.push(folder);
  const git = (...args: string[]) => run("git", args, { cwd: folder, env: { PATH: process.env.PATH ?? "/usr/bin:/bin", HOME: folder,
    GIT_AUTHOR_NAME: "Test", GIT_AUTHOR_EMAIL: "test@example.com", GIT_COMMITTER_NAME: "Test", GIT_COMMITTER_EMAIL: "test@example.com" } });
  await git("init", "-b", "main");
  await mkdir(path.join(folder, "src"));
  await writeFile(path.join(folder, "src/app.ts"), "export const v = 1;\n");
  await writeFile(path.join(folder, "old.txt"), "old\n");
  await git("add", ".");
  await git("commit", "-m", "initial");
  return { folder, git, put: (name: string, text: string) => writeFile(path.join(folder, name), text) };
}

/** The same question on this machine and in a sandbox, which answers it with a shell script of its own. */
const ways = {
  "on this machine": (workspaceRoot: string, workspacePath?: string) => extractLocalWorkspaceGitPatch({ workspaceRoot, workspacePath }),
  "in a sandbox": (workspaceRoot: string, workspacePath?: string) => createRemoteGitPatchExtractor(workspaceRoot, {
    execute: async ({ command, args }) => {
      const { stdout, stderr } = await run(command, args ?? [], { cwd: workspaceRoot });
      return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt: null };
    } })({ workspacePath }),
};

describe.each(Object.entries(ways))("a proposed pull request, %s (fork)", (_name, propose) => {
  const files = async (workspaceRoot: string, workspacePath?: string) => {
    const { files, patch } = await propose(workspaceRoot, workspacePath);
    return { files: files.map(file => file.path).sort(), patch };
  };

  it("leaves out a file that a message brought, and takes everything else the agent did", async () => {
    const repo = await repository();
    await repo.put(letter, "name,amount\n");
    await mkdir(path.join(repo.folder, ".paperclip-inbound/remote-1"), { recursive: true });
    await repo.put(".paperclip-inbound/remote-1/content.csv", "name,amount\n");
    await repo.put("src/app.ts", "export const v = 2;\n");
    await repo.put("src/new.ts", "export const extra = true;\n");
    await rm(path.join(repo.folder, "old.txt"));
    const proposed = await files(repo.folder);
    expect(proposed.files).toEqual(["old.txt", "src/app.ts", "src/new.ts"]);
    expect(proposed.patch).not.toContain("name,amount");
    // Also when the proposal is made from a folder inside the repository: the whole repository counts, as before.
    expect((await files(repo.folder, "src")).files).toEqual(proposed.files);
    // The folder and its index are as they were.
    expect((await repo.git("status", "--porcelain")).stdout).toContain(`?? ${letter}`);
  });

  it("takes such a file along when the agent put it into Git itself", async () => {
    const repo = await repository();
    await repo.put(letter, "name,amount\n");
    await repo.put(logo, "<svg/>\n");
    await repo.git("add", logo);
    expect((await files(repo.folder)).files).toEqual([logo]);
    await repo.put(logo, "<svg><!-- wider --></svg>\n");
    expect((await files(repo.folder)).patch).toContain("wider");
  });

  it("leaves such a file out again when the agent has taken it out of the folder", async () => {
    const repo = await repository();
    await repo.put(letter, "name,amount\n");
    await repo.put("src/new.ts", "export const extra = true;\n");
    await repo.git("add", "-A");
    await rm(path.join(repo.folder, letter));
    const proposed = await files(repo.folder);
    expect(proposed.files).toEqual(["src/new.ts"]);
    expect(proposed.patch).not.toContain("name,amount");
  });

  it("goes through where the repository ignores the folder of such files", async () => {
    const repo = await repository();
    await repo.put(".gitignore", ".*\n!.gitignore\nmessage-file-*\n");
    await mkdir(path.join(repo.folder, ".paperclip-inbound/remote-1"), { recursive: true });
    await repo.put(".paperclip-inbound/remote-1/content.csv", "name,amount\n");
    await repo.put(letter, "name,amount\n");
    await repo.put("src/new.ts", "export const extra = true;\n");
    expect((await files(repo.folder)).files).toEqual([".gitignore", "src/new.ts"]);
  });

  it("is refused with the name of a picture that is in the way", async () => {
    const repo = await repository();
    await repo.put("chart.png", "\u0000\u0001picture");
    const { files, patch } = await propose(repo.folder);
    expect(validateProposedPullRequestPatch({ files, patch })).toMatchObject({ ok: false, code: "binary_file", reason: expect.stringContaining("(chart.png)") });
  });

  it("takes a file of the repository's own whose name only looks alike", async () => {
    const repo = await repository();
    await repo.put("message-file-format.md", "How a message file looks.\n");
    await mkdir(path.join(repo.folder, "docs"));
    await repo.put(`docs/${letter}`, "an example\n");
    expect((await files(repo.folder)).files).toEqual([`docs/${letter}`, "message-file-format.md"]);
  });
});
