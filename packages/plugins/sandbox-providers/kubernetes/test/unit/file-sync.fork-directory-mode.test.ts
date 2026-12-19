// Fork-only: the sync contract (plugins/sdk/src/protocol.ts, PluginSyncFileMapping.mode: "The target MUST carry this
// mode when the transfer completes") for a DIRECTORY mapping. Same real-tools harness as file-sync.test.ts: the
// generated `sh -c` script runs against the real host shell, with a host temp dir as the sandbox workspace root.
import { afterEach, describe, expect, it } from "vitest";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { performSyncIn, type PodStreamExec } from "../../src/file-sync.js";

function makeRealExec(): PodStreamExec {
  return async (command, io) => await new Promise((resolve, reject) => {
    const child = spawn(command[0], command.slice(1));
    let err = "";
    child.stderr.on("data", (chunk: Buffer) => { err += chunk.toString("utf-8"); });
    child.on("error", reject);
    if (io.stdout) { io.stdout.on("error", reject); child.stdout.pipe(io.stdout); } else child.stdout.resume();
    child.stdin.on("error", (error: NodeJS.ErrnoException) => { if (error.code !== "EPIPE") reject(error); });
    if (io.stdin) { io.stdin.on("error", reject); io.stdin.pipe(child.stdin); } else child.stdin.end();
    child.on("close", (code) => resolve({ exitCode: code ?? 0, stderr: err }));
  });
}

const tmpDirs: string[] = [];
async function makeTmp(prefix: string): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tmpDirs.push(dir);
  return dir;
}
afterEach(async () => {
  await Promise.all(tmpDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
});

describe("a directory mapping's mode", () => {
  it("applies a directory mapping's mode to every file and the target directory, and re-syncs over a read-only target", async () => {
    const remoteDir = await makeTmp("k8s-sandbox-");
    const host = await makeTmp("k8s-host-");
    const src = path.join(host, "bundle");
    await fs.mkdir(path.join(src, "sub"), { recursive: true });
    await fs.writeFile(path.join(src, "AGENTS.md"), "one", { mode: 0o644 });
    await fs.writeFile(path.join(src, "sub", "data.txt"), "two", { mode: 0o600 });
    const target = path.join(remoteDir, "bundle");
    const sync = async () => {
      const exec = makeRealExec();
      await performSyncIn({
        exec,
        remoteDir,
        timeoutMs: 30_000,
        operations: [{ operationId: "op", files: [{ sourcePath: src, targetPath: target, kind: "directory", mode: 0o555 }] }],
      });
    };
    const mode = async (name: string) => ((await fs.stat(path.join(target, name))).mode & 0o7777).toString(8);
    try {
      await sync();
      // The SDK contract: the target carries the mapping's mode, not the source's.
      expect(await mode("AGENTS.md")).toBe("555");
      expect(await mode("sub/data.txt")).toBe("555");
      expect(await mode(".")).toBe("555");
      expect(await fs.readFile(path.join(target, "AGENTS.md"), "utf-8")).toBe("one");
      // A repeat sync over the read-only target it left still succeeds.
      await fs.writeFile(path.join(src, "AGENTS.md"), "changed");
      await sync();
      expect(await fs.readFile(path.join(target, "AGENTS.md"), "utf-8")).toBe("changed");
      expect(await mode("AGENTS.md")).toBe("555");
      expect(await mode(".")).toBe("555");
    } finally {
      await fs.chmod(target, 0o755).catch(() => undefined);
    }
  });
});
