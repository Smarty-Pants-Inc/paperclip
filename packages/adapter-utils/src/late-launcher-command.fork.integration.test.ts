// Fork: a sandbox carries out a command after the server has given it up. The late command of a start that has fallen must not touch the GitHub launchers of
// the start after it. Real shell, real folder, the real commands; only the moment at which each one arrives is chosen here.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { cleanupGitHubOperationLaunchers, githubOperationLauncherDirectory, prepareGitHubOperationLaunchers } from "./execution-target.js";
import { launcherStart } from "./launcher-start-fence.fork.js";

type Order = { command: string; args?: string[]; cwd?: string; env?: Record<string, string>; stdin?: string };
type Answer = { exitCode: number | null; signal: string | null; timedOut: boolean; stdout: string; stderr: string; pid: number | null; startedAt: string };

describe("a late command of a fallen start", () => {
  let home: string, arrive: (order: Order, run: (stdin?: string) => Promise<Answer>) => Promise<Answer>;
  beforeEach(() => { home = mkdtempSync(join(tmpdir(), "late-launcher-")); arrive = (_order, run) => run(); });
  afterEach(() => rmSync(home, { recursive: true, force: true }));

  const shell = (order: Order, stdin = order.stdin) => new Promise<Answer>((resolve, reject) => {
    const startedAt = new Date().toISOString(), child = spawn(order.command, order.args ?? [], { cwd: order.cwd ?? home, env: { ...process.env, ...order.env } });
    let stdout = "", stderr = "";
    child.stdout.on("data", chunk => { stdout += chunk; }); child.stderr.on("data", chunk => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (exitCode, signal) => resolve({ exitCode, signal, timedOut: false, stdout, stderr, pid: child.pid ?? null, startedAt }));
    child.stdin.on("error", () => undefined); child.stdin.end(stdin ?? "");
  });
  const target = () => ({ kind: "remote", transport: "sandbox", remoteCwd: home, runner: { execute: (order: Order) => arrive(order, stdin => shell(order, stdin)) } }) as never;
  const place = (start: string) => ({ runId: "native-github-one-session", target: target(), start });
  const write = (start: string, broker: string) => prepareGitHubOperationLaunchers({ ...place(start), cwd: home, env: { PATH: process.env.PATH! }, broker: { url: `http://127.0.0.1:1/${broker}`, token: broker } });
  const folder = () => githubOperationLauncherDirectory(place(""));
  function expectBroker(expected: string | null) {
    const path = join(folder(), "broker.json");
    if (expected === null) {
      expect(existsSync(path), "broker.json should be absent").toBe(false);
      return;
    }
    let matches: boolean;
    try { matches = JSON.parse(readFileSync(path, "utf8")).token === expected; }
    catch { throw new Error("Could not read broker.json"); }
    expect(matches, "broker.json belongs to the wrong start").toBe(true);
  }
  const locks = () => existsSync(dirname(folder())) ? readdirSync(dirname(folder())).filter(name => name.endsWith(".lock")) : [];
  /** The next command that writes the launchers waits in the sandbox. The answer lets it go on. */
  function late() {
    let arrived!: () => void, go!: () => void;
    const here = new Promise<void>(resolve => { arrived = resolve; }), gate = new Promise<void>(resolve => { go = resolve; });
    let caught = false;
    arrive = async (order, run) => { if (!caught && order.stdin?.includes("broker.json")) { caught = true; arrived(); await gate; } return run(); };
    return { here, go };
  }
  const [older, newer] = [launcherStart(1_000, randomUUID()), launcherStart(2_000, randomUUID())];

  it("doesn't write over the launchers of the start after it", async () => {
    const { here, go } = late(), fallen = write(older, "dead").then(() => "written", () => "refused");
    await here;
    await write(newer, "living");
    go();
    expect(await fallen).toBe("refused");
    expectBroker("living");
    expect(locks()).toEqual([]);
  });

  it("doesn't clear their folder", async () => {
    await write(older, "dead");
    await write(newer, "living");
    await cleanupGitHubOperationLaunchers(place(older));
    expectBroker("living");
    await cleanupGitHubOperationLaunchers(place(newer));
    expect(existsSync(folder())).toBe(false);
    // Nor does it come back after that.
    expect(await write(older, "dead").then(() => "written", () => "refused")).toBe("refused");
    expectBroker(null);
  });

  it("holds nobody up when its input breaks off", async () => {
    let cut = false;
    arrive = async (order, run) => { if (!cut && order.stdin?.includes("broker.json")) { cut = true; return run(order.stdin.slice(0, order.stdin.length / 2)); } return run(); };
    expect(await write(older, "dead").then(() => "written", () => "refused")).toBe("refused");
    expect(locks()).toEqual([]);
    expectBroker(null);
    await write(newer, "living");
    expectBroker("living");
  });

  describe("a lock that its holder left behind", () => {
    const lock = () => join(dirname(folder()), ".native-github-one-session.start.lock");
    const leave = (files: Record<string, string>) => { mkdirSync(lock(), { recursive: true }); for (const [name, text] of Object.entries(files)) writeFileSync(join(lock(), name), `${text}\n`); };
    const boot = () => readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
    const began = (pid: number) => readFileSync(`/proc/${pid}/stat`, "utf8").replace(/^.*\) /s, "").split(" ")[19]!;
    const linuxIt = existsSync("/proc/sys/kernel/random/boot_id") ? it : it.skip;

    linuxIt.each([
      ["the machine has started anew since", () => `${randomUUID()} ${began(process.pid)}`],
      ["the sandbox has started anew on the same machine since", () => `${boot()} 1`],
    ] as const)("is taken when another program has its number now, because %s", async (_why, start) => {
      leave({ start: start(), pid: String(process.pid) });
      const asked = Date.now();
      await write(newer, "living");
      expectBroker("living");
      expect([locks(), Date.now() - asked < 10_000]).toEqual([[], true]);
    }, 60_000);

    it("is taken when it names no holder and is older than a minute", async () => {
      leave({});
      const old = new Date(Date.now() - 150_000);
      utimesSync(lock(), old, old);
      const asked = Date.now();
      await write(newer, "living");
      expectBroker("living");
      expect([locks(), Date.now() - asked < 10_000]).toEqual([[], true]);
    }, 60_000);

    linuxIt.each([["whose holder lives", () => ({ start: `${boot()} ${began(process.pid)}`, pid: String(process.pid) })], ["of a server of an older build whose holder lives", () => ({ pid: String(process.pid) })], ["that has just been made", () => ({})]] as const)("is waited for when it is one %s", async (_which, files) => {
      leave(files());
      let written = false;
      const writing = write(newer, "living").then(() => { written = true; });
      await new Promise(resolve => setTimeout(resolve, 2_000));
      expect(written).toBe(false);
      expectBroker(null);
      rmSync(lock(), { recursive: true });
      await writing;
      expectBroker("living");
      expect(locks()).toEqual([]);
    }, 60_000);
  });

  it("a start changes its own launchers as often as it likes", async () => {
    for (const token of ["first", "second"]) { await write(newer, token); expectBroker(token); }
  });
});
