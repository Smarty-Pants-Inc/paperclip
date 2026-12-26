import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, readdir, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { remoteHarnessBackupExcludeEntries, resolveNativeHarnessPersistenceProfile, syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";

// Fork: a save copies the conversation's folder inside the sandbox, sends the copy, and removes it. Go, for one, keeps its
// packages in folders that nobody may write to. Real shell, real files; the sandbox is a folder of this machine.
const run = promisify(execFile), roots: string[] = [];
afterEach(async () => { for (const root of roots.splice(0)) await run("sh", ["-c", 'chmod -R u+rwX -- "$1"; rm -rf -- "$1"', "sh", root]); });

const execution = { provider: { kind: "pi_rpc", model: "example/model" }, session: { driverKind: "pi_rpc", normalizedSessionId: "session",
  protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } } } as unknown as NativeExecutionInput;
const home = `pi-sessions/${createHash("sha256").update("session").digest("hex")}/pi-home`;

const sandbox: CommandManagedRuntimeRunner = {
  execute: async ({ command, args = [] }) => {
    const startedAt = new Date().toISOString();
    try {
      const { stdout, stderr } = await run(command, args);
      return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, startedAt, pid: null };
    } catch (error) {
      const { code, stdout = "", stderr = String(error) } = error as { code?: number; stdout?: string; stderr?: string };
      return { exitCode: typeof code === "number" ? code : 1, signal: null, timedOut: false, stdout, stderr, startedAt, pid: null };
    }
  },
  syncOut: async operations => {
    for (const file of operations.flatMap(operation => operation.files)) await run("cp", ["-a", file.sourcePath, file.targetPath]);
    return { operations: operations.map(({ operationId, files }) => ({ operationId, filesTransferred: files.length, bytesTransferred: 0 })) };
  },
};

async function conversation() {
  const root = await mkdtemp(join(tmpdir(), "checkpoint-copies-")), tool = join(root, "session/runner", home, "tools/pkg/mod/example.org/module@v1.0.0");
  roots.push(root);
  await mkdir(join(tool, "sub"), { recursive: true });
  await writeFile(join(root, "session/runner/runner-state.json"), "{}");
  for (const file of ["module.go", "sub/part.go"]) await writeFile(join(tool, file), "package module\n", { mode: 0o444 });
  await run("chmod", ["-R", "a-w", tool]);
  return { root, session: join(root, "session"), tool };
}
const save = async (root: string) => {
  const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories, target = join(root, `saved-${randomUUID()}`);
  await syncRemoteRunnerDirectoryOut({ runner: sandbox, sourcePath: join(root, "session/runner"), targetPath: target, mode: 0o700,
    excludeEntries: remoteHarnessBackupExcludeEntries(directory!) });
  return target;
};
const copies = async (session: string) => (await readdir(session)).filter(name => name.startsWith(".paperclip-checkpoint-"));

describe("the copy that a save makes in the sandbox", () => {
  it("is gone after each save, also with read-only folders in it, and the saved folder stays as it is", async () => {
    const { root, session, tool } = await conversation();
    for (const time of [1, 2, 3]) {
      const saved = await save(root);
      expect(await readdir(join(saved, home, "tools/pkg/mod/example.org/module@v1.0.0"))).toEqual(["module.go", "sub"]);
      expect(await copies(session), `after save ${time}`).toEqual([]);
    }
    expect((await stat(tool)).mode & 0o777).toBe(0o555);
    expect((await readdir(tool, { recursive: true })).sort()).toEqual(["module.go", "sub", "sub/part.go"]);
  }, 60_000);

  it("never reaches through a link out of the copy", async () => {
    const { root, session, tool } = await conversation(), outside = join(root, "outside");
    await mkdir(outside);
    await writeFile(join(outside, "secret.md"), "stays as it is\n", { mode: 0o444 });
    await run("chmod", ["a-w", outside]);
    await run("sh", ["-c", 'chmod u+w "$1" && ln -s "$2" "$1/folder" && ln -s "$2/secret.md" "$1/file" && chmod a-w "$1"', "sh", tool, outside]);
    await save(root);
    expect(await copies(session)).toEqual([]);
    expect([(await stat(outside)).mode & 0o777, (await stat(join(outside, "secret.md"))).mode & 0o777]).toEqual([0o555, 0o444]);
    expect(await readFile(join(outside, "secret.md"), "utf8")).toBe("stays as it is\n");
  }, 60_000);
});
