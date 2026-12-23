// Fork-only: the sandbox launch batch (remote-launch-batch.ts) is ours, so its tests stay out of the upstream
// remote-launch-assets.test.ts. The batch's real script runs in a real shell on this test's own directory.
import { execFileSync } from "node:child_process";
import { cpSync, lstatSync, chmodSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { stageRemoteLaunchAssets } from "./remote-launch-assets.js";
import { stageRemoteLaunchBatch } from "./remote-launch-batch.js";

const roots: string[] = [];
afterEach(() => {
  // The batch leaves its bundles read-only (mode 0555); make them removable again.
  const writable = (path: string) => {
    const stat = lstatSync(path);
    if (stat.isSymbolicLink() || !stat.isDirectory()) return;
    chmodSync(path, 0o700);
    for (const entry of readdirSync(path)) writable(join(path, entry));
  };
  for (const root of roots.splice(0)) { writable(root); rmSync(root, { recursive: true, force: true }); }
});

function batchFixture() {
  const root = mkdtempSync(join(tmpdir(), "native-launch-batch-"));
  roots.push(root);
  const source = nativeRuntimeContextFixture(), target = nativeRuntimeContextFixture();
  source.instructions.bundle.rootPath = join(root, "instructions");
  mkdirSync(source.instructions.bundle.rootPath);
  writeFileSync(join(source.instructions.bundle.rootPath, "AGENTS.md"), "Agent instructions\n");
  const skill = join(root, "skill");
  mkdirSync(join(skill, "scripts"), { recursive: true });
  writeFileSync(join(skill, "SKILL.md"), "---\nname: test\ndescription: Selected skill\n---\n");
  writeFileSync(join(skill, "scripts", "selected.sh"), "#!/bin/sh\nprintf selected\\n\n", { mode: 0o755 });
  source.skills = [{ key: "test", runtimeName: "test", versionId: null, bundle: { ...source.instructions.bundle, rootPath: skill } }] as typeof source.skills;
  target.instructions.bundle.rootPath = join(root, "remote", "context", "instructions");
  target.skills = [{ ...source.skills[0]!, bundle: { ...source.skills[0]!.bundle, rootPath: join(root, "remote", "context", "skills", "0-digest") } }];
  writeFileSync(join(root, "runtime-context.json"), "{\"fresh\":true}");
  const shell = {
    execute: async ({ command, args, stdin }: { command: string; args?: string[]; stdin?: string }) => {
      try {
        const stdout = execFileSync(command, args ?? [], { input: stdin, encoding: "utf8", stdio: "pipe" });
        return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stdout, stderr: "" };
      } catch (error) {
        const failed = error as { status?: number; stdout?: string; stderr?: string };
        return { exitCode: failed.status ?? 1, signal: null, pid: null, startedAt: null, timedOut: false,
          stdout: String(failed.stdout ?? ""), stderr: String(failed.stderr ?? "") };
      }
    },
  };
  // The provider's own directory sync, recorded: the batch must hand it any retained bundle that differs.
  const stageDirectory = vi.fn(async (_asset: { sourcePath: string; targetPath: string; mode: number }) => {});
  const input: Parameters<typeof stageRemoteLaunchAssets>[0] = {
    root, transport: "sandbox",
    // Present only to mark a provider sync-in target; the batch path never calls it.
    runner: { ...shell, syncIn: vi.fn() as unknown as NonNullable<Parameters<typeof stageRemoteLaunchAssets>[0]["runner"]["syncIn"]> },
    persistenceDirectories: [], caBundleMapping: null,
    runtimeContext: { source, target, filesystemRoot: join(root, "remote") },
    stageFile: async () => {}, stageDirectory,
    stageLaunchBatch: batch => stageRemoteLaunchBatch({ runner: shell, ...batch }),
  };
  const contextSyncs = () => stageDirectory.mock.calls.map(([asset]) => asset.targetPath);
  return { root, source, target, input, contextSyncs, shell };
}

describe("sandbox launch batch", () => {
  it("never removes a retained bundle that differs; the provider's own replacement gets it", async () => {
    const f = batchFixture();
    const retained = f.target.skills[0]!.bundle.rootPath;
    mkdirSync(retained, { recursive: true });
    writeFileSync(join(retained, "SKILL.md"), "an older skill");
    writeFileSync(join(retained, "session.jsonl"), "protected session trace\n");
    await stageRemoteLaunchAssets(f.input);
    expect(readFileSync(join(retained, "session.jsonl"), "utf8")).toBe("protected session trace\n");
    expect(f.contextSyncs()).toEqual([retained]);
    // The absent bundle and the context file still come from the one batch command.
    expect(readFileSync(join(f.target.instructions.bundle.rootPath, "AGENTS.md"), "utf8")).toBe("Agent instructions\n");
    expect(readFileSync(join(f.root, "remote", "runtime-context.json"), "utf8")).toBe("{\"fresh\":true}");
  });

  it("keeps a matching bundle, creates an absent one, and returns a differing one untouched: receipts and tree", async () => {
    // stageRemoteLaunchBatch alone, with real files and a real shell: no provider code in the path.
    const f = batchFixture();
    const skill = f.source.skills[0]!.bundle.rootPath, remote = join(f.root, "remote");
    const kept = join(remote, "kept"), created = join(remote, "created"), differing = join(remote, "differing");
    mkdirSync(remote, { recursive: true });
    cpSync(skill, kept, { recursive: true });
    mkdirSync(differing); writeFileSync(join(differing, "SKILL.md"), "an older skill"); writeFileSync(join(differing, "session.jsonl"), "kept trace\n");
    const context = join(remote, "runtime-context.json");
    const result = await stageRemoteLaunchBatch({ runner: f.shell,
      directories: [{ sourcePath: skill, targetPath: kept, mode: 0o555 }, { sourcePath: skill, targetPath: created, mode: 0o555 },
        { sourcePath: skill, targetPath: differing, mode: 0o555 }],
      files: [{ sourcePath: join(f.root, "runtime-context.json"), targetPath: context, mode: 0o600 }] });
    expect(result).toEqual({ kept: 1, replace: [{ sourcePath: skill, targetPath: differing, mode: 0o555 }] });
    // Created: the same tree, every file and the root at the mapping mode.
    expect(readFileSync(join(created, "scripts", "selected.sh"), "utf8")).toBe(readFileSync(join(skill, "scripts", "selected.sh"), "utf8"));
    for (const path of [created, join(created, "SKILL.md"), join(created, "scripts", "selected.sh")]) expect(statSync(path).mode & 0o777).toBe(0o555);
    // Kept and differing targets are left exactly as they were; nothing else is left behind in the parent.
    expect(readFileSync(join(kept, "SKILL.md"), "utf8")).toBe(readFileSync(join(skill, "SKILL.md"), "utf8"));
    expect(readFileSync(join(differing, "session.jsonl"), "utf8")).toBe("kept trace\n");
    expect(readFileSync(join(differing, "SKILL.md"), "utf8")).toBe("an older skill");
    expect(readFileSync(context, "utf8")).toBe("{\"fresh\":true}");
    expect(statSync(context).mode & 0o777).toBe(0o600);
    expect(readdirSync(remote).sort()).toEqual(["created", "differing", "kept", "runtime-context.json"]);
  });
});
