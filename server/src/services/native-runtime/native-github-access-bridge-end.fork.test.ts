// Fork: the GitHub bridge in an agent's computer ends with the session that began it, and only that one. The real access,
// bridge program, launchers and shell commands run here; only the provider that carries the commands is a stand-in.
import { execFile, execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { afterEach, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { createNativeGitHubAccess } from "./native-github-access.js";

const cleanups: (() => Promise<unknown>)[] = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

async function computer() {
  const root = await mkdtemp(path.join(tmpdir(), "native-github-end-"));
  const bridges = () => execFileSync("ps", ["-A", "-ww", "-o", "pid=,args="], { encoding: "utf8" }).split("\n")
    .map(line => /^\s*(\d+)\s+(\S+)\s+(\S+)$/.exec(line.trimEnd()))
    .filter(found => found?.[3]!.startsWith(root) && found[3]!.endsWith("paperclip-bridge-server.mjs")).map(found => Number(found![1]));
  cleanups.push(async () => {
    for (const pid of bridges()) process.kill(pid, "SIGKILL");
    await rm(root, { recursive: true, force: true });
  });
  const execute: CommandManagedRuntimeRunner["execute"] = async input => {
    // Two commands sent at the same time reach the computer in any order. Here the end of a bridge comes last.
    if (input.args?.at(-1)?.includes('kill "$pid"')) await delay(500);
    return new Promise(resolve => {
      const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs, env: { ...process.env, ...input.env } },
        (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === "number" ? error.code : null) : 0,
          signal: null, timedOut: error?.killed === true, stdout, stderr, pid: null, startedAt: "" }));
      child.stdin!.on("error", () => undefined);
      child.stdin!.end(input.stdin ?? "");
    });
  };
  const session = async (issueId: string, onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>) => {
    const scope = { companyId: "company", agentId: "agent", issueId };
    const access = await createNativeGitHubAccess({ scope, cwd: root, onLog, launcherKey: issueId, env: { PATH: process.env.PATH },
      target: { kind: "remote", transport: "sandbox", providerKey: "test", remoteCwd: root, runner: { execute } },
      resolveCredentials: async ({ runId }) => ({ status: "available", env: { GH_TOKEN: runId } }) });
    cleanups.push(() => access.stop());
    const ask = async (runId: string) => {
      const release = access.activate({ ...scope, runId });
      try {
        const response = await fetch(`${access.env.PAPERCLIP_GITHUB_BROKER_URL}/runtime-tools/github/credentials`, { method: "POST", body: "{}",
          headers: { authorization: `Bearer ${access.env.PAPERCLIP_GITHUB_BRIDGE_TOKEN}`, "content-type": "application/json" } });
        return (await response.json() as { env?: { GH_TOKEN: string } }).env?.GH_TOKEN;
      } finally { release(); }
    };
    return { access, ask };
  };
  return { session, bridges };
}

it("ends its bridge before the bridge's folder goes, and leaves the one of the session beside it", async () => {
  const { session, bridges } = await computer();
  const first = await session("first"), other = await session("other");
  expect(await first.ask("one")).toBe("one");
  expect(bridges()).toHaveLength(2);
  await first.access.stop();
  expect(bridges()).toHaveLength(1);
  expect(await other.ask("two"), "the session beside it").toBe("two");
  expect(await other.ask("three"), "its next message").toBe("three");
  await other.access.stop();
  expect(bridges()).toEqual([]);
}, 60_000);

it("keeps its hold on a bridge that is up when the run's log refuses a line", async () => {
  const { session, bridges } = await computer();
  const { access, ask } = await session("first", async (_stream, chunk) => {
    if (chunk.includes("run log streaming enabled")) throw new Error("the log is closed");
  });
  const answer = await ask("one").catch(String);
  await access.stop();
  expect(bridges()).toEqual([]);
  expect(answer).toBe("one");
}, 60_000);
