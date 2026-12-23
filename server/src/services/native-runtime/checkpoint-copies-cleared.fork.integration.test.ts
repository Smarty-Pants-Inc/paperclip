import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, readdir, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { clearOldCheckpointCopies, oldCheckpointCopies, remoteHarnessBackupExcludeEntries, resolveNativeHarnessPersistenceProfile, syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";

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

describe("the copies that earlier saves left", () => {
  const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories;
  const { minutes } = oldCheckpointCopies;
  afterEach(() => { oldCheckpointCopies.minutes = minutes; });
  const clear = async (session: string, copyMinutes = minutes) => {
    oldCheckpointCopies.minutes = copyMinutes;
    await clearOldCheckpointCopies({ runner: sandbox, directory: session, excludeEntries: remoteHarnessBackupExcludeEntries(directory!) });
  };
  /** What the failed `rm -rf` of an earlier version left of a home with Go's packages in it. */
  const rest = async (session: string) => {
    const name = `.paperclip-checkpoint-${randomUUID()}`, module = join(session, name, home, "go/pkg/mod/example.org/module@v1.0.0");
    await mkdir(module, { recursive: true });
    await writeFile(join(module, "module.go"), "package module\n", { mode: 0o444 });
    await run("chmod", ["a-w", module]);
    return name;
  };

  it("go when nothing but a tool's own store is left in them, a few at a time, and only then", async () => {
    const { session } = await conversation();
    const rests = await Promise.all([1, 2, 3, 4].map(() => rest(session)));
    // The only place with this line of the conversation.
    const talk = await rest(session), line = join(session, talk, home, "agent/sessions/one.jsonl");
    await mkdir(join(line, ".."), { recursive: true });
    await writeFile(line, '{"type":"message"}\n');
    // Not a store of a tool: a file that a person's tool keeps read-only.
    const other = await rest(session), kept = join(session, other, home, "tools/kept");
    await mkdir(kept, { recursive: true });
    await writeFile(join(kept, "note.md"), "note\n", { mode: 0o444 });
    await run("chmod", ["a-w", kept]);
    // Names that are not a copy's, and a link that has one.
    await mkdir(join(session, ".paperclip-checkpoint-notes"));
    const link = `.paperclip-checkpoint-${randomUUID()}`;
    await symlink(join(session, "runner"), join(session, link));
    const stay = [talk, other, link, ".paperclip-checkpoint-notes"].sort();

    await clear(session, 0);
    expect((await copies(session)).filter(name => rests.includes(name))).toHaveLength(1);
    await clear(session, 0);
    expect((await copies(session)).sort()).toEqual(stay);
    expect(await readFile(line, "utf8")).toBe('{"type":"message"}\n');
    expect(await readFile(join(kept, "note.md"), "utf8")).toBe("note\n");
    expect(await readdir(join(session, "runner"))).toContain("runner-state.json");
  }, 60_000);

  it("stay while they may still be in the making, whatever date their source had", async () => {
    const { session } = await conversation(), fresh = await rest(session);
    await run("touch", ["-d", "3 days ago", join(session, fresh)]);
    await clear(session);
    expect(await copies(session)).toEqual([fresh]);
  }, 60_000);

  it("are named by the next save, which clears none itself", async () => {
    const { root, session } = await conversation(), left = await rest(session);
    let named = 0;
    const saveAndHear = () => syncRemoteRunnerDirectoryOut({ runner: sandbox, sourcePath: join(session, "runner"), targetPath: join(root, `saved-${randomUUID()}`),
      mode: 0o700, excludeEntries: remoteHarnessBackupExcludeEntries(directory!), onOtherCopies: () => { named++; } });
    await saveAndHear();
    expect([named, await copies(session)]).toEqual([1, [left]]);
    await clear(session, 0);
    await saveAndHear();
    expect([named, await copies(session)]).toEqual([1, []]);
  }, 60_000);
});
