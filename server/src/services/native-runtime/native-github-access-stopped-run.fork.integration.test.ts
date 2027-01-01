// Fork: with PAPERCLIP_GITHUB_KEEP_SIGN_IN_FOR_RUN a stopped run's session sends its sandbox no order to forget the sign-in it keeps, because
// any command would undo the stop. Before that session's next run the order has to arrive. The bridge, its gateway process, the queue files and
// the commands are real; the sandbox is this machine, and the test gives the sign-ins.
import { execFile, spawn } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { publishLiveEvent } from "../live-events.js";
import { createNativeGitHubAccess } from "./native-github-access.js";

const scope = { companyId: "company-a", agentId: "agent-a", issueId: "task-a" };
const cleanups: (() => Promise<unknown>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.unstubAllEnvs();
});

async function session(keepUntil: () => number | undefined = () => Date.now() + 50 * 60_000, setting: "true" | "" = "true") {
  vi.stubEnv("PAPERCLIP_GITHUB_KEEP_SIGN_IN_FOR_RUN", setting);
  const root = await mkdtemp(join(tmpdir(), "native-github-stopped-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  /** Every command that the sandbox got. An order to forget is lost while `lost` says so. */
  const commands: string[] = [], isOrder = (script: string) => /^for gateway in[^]*\ndone$/.test(script);
  let lost = false, questions = 0;
  const execute: CommandManagedRuntimeRunner["execute"] = async (input) => {
    const script = input.args?.at(-1) ?? "", startedAt = new Date().toISOString();
    commands.push(isOrder(script) ? "order" : script);
    if (lost && isOrder(script)) throw new Error("The sandbox did not answer");
    // Other test files use this machine as their sandbox at the same time. The bridge's program has a name of its own here, so their orders don't reach it.
    const args = input.args?.map(arg => arg.replaceAll("paperclip-bridge-server", `paperclip-bridge-server-${process.pid}`));
    return new Promise((resolve) => {
      const child = execFile(input.command, args ?? [], { cwd: input.cwd ?? root, env: { ...process.env, ...input.env }, timeout: input.timeoutMs, maxBuffer: 64 * 1024 * 1024 },
        (error, stdout, stderr) => resolve({ exitCode: error ? 1 : 0, signal: null, timedOut: error?.killed === true, stdout, stderr, pid: null, startedAt }));
      child.stdin!.on("error", () => undefined);
      child.stdin!.end(input.stdin ?? "");
    });
  };
  const access = await createNativeGitHubAccess({ scope, cwd: root, env: { PATH: process.env.PATH },
    target: { kind: "remote", transport: "sandbox", providerKey: "test", remoteCwd: root, streamRunLogs: false, runner: { execute } } as never,
    resolveCredentials: async ({ runId }) => ({ status: "available", source: "dedicated", env: { GH_TOKEN: `${runId}-${++questions}` }, keepUntil: keepUntil() }) });
  cleanups.push(() => access.stop());
  const file = (name: string) => new Promise<string>((resolve, reject) => execFile("sh", ["-c", `cat "$(find '${root}' -name ${name})"`],
    (error, stdout) => error ? reject(error) : resolve(stdout)));
  const broker = JSON.parse(await file("broker.json")) as { url: string; token: string };
  /** What the gateway says to a command that names this run. */
  const ask = async (runId: string) => {
    const response = await fetch(`${broker.url}/runtime-tools/github/credentials`, { method: "POST", body: "{}", headers: { authorization: `Bearer ${broker.token}`,
      "x-paperclip-github-capability": broker.token, "content-type": "application/json", "x-paperclip-github-run": runId } });
    const { env } = await response.json() as { env?: { GH_TOKEN: string } };
    return env?.GH_TOKEN ?? response.status;
  };
  return { access, ask, commands, gateway: Number(await file("server.pid")), lose: (now: boolean) => { lost = now; }, begin: (runId: string) => access.activate({ ...scope, runId }) };
}

it("ends the bridge's process with its session while the setting is off: 40 times, among many processes", async () => {
  const many = spawn("sh", ["-c", "i=0; while [ $i -lt 500 ]; do sleep 600 & i=$((i + 1)); done; echo up; wait"], { detached: true, stdio: ["ignore", "pipe", "inherit"] });
  cleanups.push(async () => process.kill(-many.pid!, "SIGKILL"));
  await new Promise((resolve, reject) => { many.stdout.once("data", resolve); many.once("exit", reject); });
  const lives = (pid: number) => readFile(`/proc/${pid}/cmdline`, "utf8").then(words => words.includes("paperclip-bridge-server"), () => false);
  const left: number[] = [];
  cleanups.push(async () => { for (const pid of left) process.kill(pid, "SIGKILL"); });
  for (let time = 0; time < 40; time += 1) {
    const { access, gateway } = await session(undefined, "");
    expect(await lives(gateway)).toBe(true);
    await access.stop();
    if (await lives(gateway)) left.push(gateway);
  }
  expect(left, "processes that live on").toEqual([]);
}, 300_000);

/** A run that kept a sign-in, and was stopped. */
async function stoppedRun() {
  const s = await session(), end = s.begin("run-1");
  expect([await s.ask("run-1"), await s.ask("run-1")]).toEqual(["run-1-1", "run-1-1"]);
  await expect.poll(() => s.commands.at(-1), { message: "an idle look for questions" }).toContain("basename");
  s.access.pause();
  const before = s.commands.length;
  await end();
  // A connection of the company changes meanwhile.
  publishLiveEvent({ companyId: scope.companyId, type: "activity.logged", payload: { action: "tool_connection.updated" } });
  expect(await s.ask("run-1"), "a process that still lives in the sandbox").toBe("run-1-1");
  expect(s.commands.slice(before)).toEqual([]);
  expect(s.access.ready, "for a next run, as it is").toBe(false);
  return { ...s, before };
}

it("orders a stopped run's sandbox nothing, and the session is ready for a next run only once the order has arrived", async () => {
  const s = await stoppedRun();
  await s.access.forgetLeftBehind();
  expect(s.access.ready).toBe(true);
  expect(s.commands.slice(s.before)).toEqual(["order"]);
  expect(s.access.forgetLeftBehind(), "nothing is left").toBeUndefined();
  s.begin("run-2");
  await s.access.queueCleared;
  expect(await s.ask("run-1"), "by the first run's name").toBe("run-2-2");
  expect([await s.ask("run-2"), await s.ask("run-2")]).toEqual(["run-2-3", "run-2-3"]);
}, 60_000);

it("gives a stopped run's session no next run when that order was lost", async () => {
  const s = await stoppedRun();
  s.lose(true);
  await s.access.forgetLeftBehind();
  s.lose(false);
  expect(s.access.forgetLeftBehind(), "it is not tried again").toBeUndefined();
  expect(s.access.ready).toBe(false);
}, 60_000);

it("orders nothing when the run goes on with another server", async () => {
  const s = await session(), end = s.begin("run-1");
  expect([await s.ask("run-1"), await s.ask("run-1")]).toEqual(["run-1-1", "run-1-1"]);
  await end(true);
  expect(s.commands).not.toContain("order");
}, 60_000);

it("orders nothing for a next run that was itself stopped before it began", async () => {
  const s = await stoppedRun(), end = s.begin("run-2");
  s.access.pause();
  await end();
  await s.ask("run-1");
  expect(s.commands.slice(s.before)).not.toContain("order");
  s.begin("run-3");
  await s.access.queueCleared;
  expect(await s.ask("run-1")).toBe("run-3-2");
}, 60_000);

it("gives the next run no sign-in until that order has arrived", async () => {
  const s = await stoppedRun();
  s.lose(true);
  s.begin("run-2");
  await s.access.queueCleared;
  expect(await s.ask("run-2")).toBe(503);
  s.lose(false);
  expect(await s.ask("run-2")).toBe("run-2-3");
  expect(await s.ask("run-1")).toBe("run-2-4");
}, 60_000);

it.each([["no end", () => undefined], ["no number", () => Number.NaN], ["an end that never comes", () => Infinity], ["an end in nine hours", () => Date.now() + 9 * 60 * 60_000]])(
  "lets the sandbox keep a sign-in that ends in an hour, and none that names %s", async (_end, other) => {
    let keepUntil: () => number | undefined = () => Date.now() + 60 * 60_000;
    const s = await session(() => keepUntil()), end = s.begin("run-1");
    expect([await s.ask("run-1"), await s.ask("run-1")]).toEqual(["run-1-1", "run-1-1"]);
    await end();
    keepUntil = other;
    const before = s.commands.length, endNext = s.begin("run-2");
    expect([await s.ask("run-2"), await s.ask("run-2")]).toEqual(["run-2-2", "run-2-3"]);
    await endNext();
    expect(s.commands.slice(before), "nothing to forget").not.toContain("order");
  }, 60_000);
