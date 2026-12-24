// Fork: the sandbox may give an agent's own GitHub sign-in to the same run's next commands for a few seconds
// (PAPERCLIP_GITHUB_SIGN_IN_HOLD_MS). Real launchers, file bridge, gateway and shell commands on this machine; only GitHub and
// the sandbox provider are missing. `gh` here prints the token it was given.
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createNativeGitHubAccess, GitHubSignInNotForgotten, gitHubSignInHoldMs } from "./native-github-access.js";

const scope = { companyId: "company-a", agentId: "agent-a", issueId: "task-a" };
const HOLD_MS = 4_000;
type Asked = { runId: string; repository?: string };
type Answer = Record<string, unknown>;
const own = (token: string): Answer => ({ status: "available", source: "dedicated", env: { GH_TOKEN: token } });
const cleanups: (() => Promise<unknown>)[] = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

async function box(options: { signInHoldMs?: number; local?: boolean; answer: (asked: Asked, count: number) => Answer | Promise<Answer>; refuse?: (script: string) => boolean;
  before?: (script: string) => Promise<void> | undefined }) {
  const root = await mkdtemp(path.join(tmpdir(), "github-sign-in-hold-")), bin = path.join(root, "real-bin");
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  await mkdir(bin);
  await writeFile(path.join(bin, "gh"), `#!${process.execPath}\nprocess.stdout.write(process.env.GH_TOKEN || 'anonymous');`, { mode: 0o700 });
  const asked: Asked[] = [], scripts: string[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async input => {
    const script = input.args?.at(-1) ?? "";
    scripts.push(script);
    await options.before?.(script);
    if (options.refuse?.(script)) throw new Error("the sandbox does not answer");
    return new Promise(resolve => {
      const child = execFile(input.command, input.args ?? [], { cwd: input.cwd ?? root, env: { ...process.env, ...input.env }, timeout: 15_000 },
        (error, stdout, stderr) => resolve({ exitCode: error ? 1 : 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt: "" }));
      child.stdin!.on("error", () => undefined);
      child.stdin!.end(input.stdin ?? "");
    });
  };
  const access = await createNativeGitHubAccess({ scope, cwd: root, signInHoldMs: options.signInHoldMs,
    target: options.local ? null : { kind: "remote", transport: "sandbox", providerKey: "test", remoteCwd: root, runner: { execute }, streamRunLogs: false },
    env: { PATH: `${bin}:${path.dirname(process.execPath)}:/usr/bin:/bin` },
    resolveCredentials: async ({ runId, repository }) => {
      asked.push({ runId, ...(repository ? { repository } : {}) });
      return options.answer(asked.at(-1)!, asked.length);
    } });
  cleanups.push(access.stop);
  const gh = (...args: string[]) => new Promise<string>((resolve, reject) => execFile("gh", args,
    { cwd: root, env: access.env as NodeJS.ProcessEnv, timeout: 40_000 }, (error, stdout) => error ? reject(error) : resolve(stdout)));
  return { root, access, asked, scripts, gh, api: (repository = "acme/one") => gh("api", `repos/${repository}/pulls`),
    forgets: () => scripts.filter(script => script.includes("held-epoch")).length };
}

describe("a GitHub sign-in held in the sandbox for a moment", () => {
  it("asks once for many commands of one run, also for commands that start together", async () => {
    const b = await box({ signInHoldMs: 30_000, answer: (_asked, count) => own(`own-${count}`) });
    b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("own-1");
    for (let n = 0; n < 4; n++) expect(await b.api()).toBe("own-1");
    expect(await Promise.all(Array.from({ length: 6 }, () => b.api()))).toEqual(Array(6).fill("own-1"));
    // Another repository can need another installation: it has its own question, asked once by commands that start together.
    expect(await Promise.all(Array.from({ length: 4 }, () => b.api("acme/two")))).toEqual(Array(4).fill("own-2"));
    expect(b.asked).toEqual([{ runId: "run-1", repository: "acme/one" }, { runId: "run-1", repository: "acme/two" }]);
  }, 90_000);

  it("asks for each command unless it is switched on", async () => {
    const b = await box({ answer: (_asked, count) => own(`own-${count}`) });
    b.access.activate({ ...scope, runId: "run-1" });
    for (let n = 1; n < 4; n++) expect(await b.api()).toBe(`own-${n}`);
    await b.access.forgetSignIns();
    expect(b.forgets()).toBe(0);
    expect([undefined, "", "0", "-5", "soon", "2.5"].map(PAPERCLIP_GITHUB_SIGN_IN_HOLD_MS => gitHubSignInHoldMs({ PAPERCLIP_GITHUB_SIGN_IN_HOLD_MS }))).toEqual([0, 0, 0, 0, 0, 0]);
    expect(["10000", " 9000 ", "600000"].map(PAPERCLIP_GITHUB_SIGN_IN_HOLD_MS => gitHubSignInHoldMs({ PAPERCLIP_GITHUB_SIGN_IN_HOLD_MS }))).toEqual([10_000, 9_000, 30_000]);
  }, 60_000);

  it("ends by itself after its time", async () => {
    const b = await box({ signInHoldMs: HOLD_MS, answer: (_asked, count) => own(`own-${count}`) });
    b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("own-1");
    expect(await b.api()).toBe("own-1");
    await sleep(HOLD_MS);
    expect(await b.api()).toBe("own-2");
    expect(b.forgets()).toBe(0);
  }, 60_000);

  it.each<[string, Answer]>([
    ["a person's own sign-in", { status: "available", source: "personal", env: { GH_TOKEN: "person" } }],
    ["a sign-in whose source is not named", { status: "available", env: { GH_TOKEN: "unnamed" } }],
    ["a refusal", { status: "unavailable", source: "dedicated", reason: "not allowed", env: {} }],
  ])("never holds %s", async (_name, answer) => {
    const b = await box({ signInHoldMs: 30_000, answer: () => answer });
    b.access.activate({ ...scope, runId: "run-1" });
    for (let n = 0; n < 3; n++) await b.api();
    expect(b.asked).toHaveLength(3);
  }, 60_000);

  it("is forgotten before a message from someone else is read, and a sign-in on its way then is not held", async () => {
    let who = "for-the-first", letGo = () => {};
    const slow = new Promise<void>(resolve => { letGo = resolve; });
    const b = await box({ signInHoldMs: 30_000, answer: async ({ repository }) => {
      const answer = own(`${who}-${repository}`);
      if (repository === "acme/slow") await slow;
      return answer;
    } });
    b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("for-the-first-acme/one");
    const onItsWay = b.api("acme/slow");
    await expect.poll(() => b.asked.length, { timeout: 15_000 }).toBe(2);
    await b.access.forgetSignIns();
    who = "for-the-second";
    letGo();
    expect(await onItsWay, "asked for before the message").toBe("for-the-first-acme/slow");
    expect(await b.api()).toBe("for-the-second-acme/one");
    expect(await b.api("acme/slow")).toBe("for-the-second-acme/slow");
    expect(b.forgets()).toBe(1);
  }, 60_000);

  it("is not held when it was asked for before the message and nothing else was held then", async () => {
    let who = "for-the-first", letGo = () => {};
    const slow = new Promise<void>(resolve => { letGo = resolve; });
    const b = await box({ signInHoldMs: 30_000, answer: async () => { const answer = own(who); if (who === "for-the-first") await slow; return answer; } });
    b.access.activate({ ...scope, runId: "run-1" });
    const onItsWay = b.api();
    await expect.poll(() => b.asked.length, { timeout: 15_000 }).toBe(1);
    await b.access.forgetSignIns();
    who = "for-the-second";
    letGo();
    expect(await onItsWay).toBe("for-the-first");
    expect(await b.api()).toBe("for-the-second");
  }, 60_000);

  it("is not held when it reaches the sandbox after the sandbox was told to forget", async () => {
    let who = "for-the-first", letGo = () => {}, armed = false, late = false;
    const onTheWay = new Promise<void>(resolve => { letGo = resolve; });
    // The command that brings the answer into the sandbox is the slow one here.
    const b = await box({ signInHoldMs: 30_000, answer: () => own(who), before: script => {
      if (!armed || !script.includes("paperclip-write.lock")) return undefined;
      armed = false;
      late = true;
      return onTheWay;
    } });
    b.access.activate({ ...scope, runId: "run-1" });
    armed = true;
    const first = b.api();
    await expect.poll(() => late, { timeout: 15_000 }).toBe(true);
    await b.access.forgetSignIns();
    expect(b.forgets()).toBe(1);
    who = "for-the-second";
    letGo();
    expect(await first).toBe("for-the-first");
    expect(await b.api()).toBe("for-the-second");
  }, 60_000);

  it("is not given to the session's next run", async () => {
    const b = await box({ signInHoldMs: 30_000, answer: ({ runId }) => own(runId) });
    const release = b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("run-1");
    release();
    b.access.pause();
    b.access.activate({ ...scope, runId: "run-2" });
    await b.access.queueCleared;
    expect(await b.api()).toBe("run-2");
    expect(await b.api()).toBe("run-2");
    expect(b.asked).toHaveLength(2);
  }, 60_000);

  it("is taken back by a command also after its time, because the sandbox's clocks may have stood still while it slept", async () => {
    const b = await box({ signInHoldMs: HOLD_MS, answer: ({ runId }) => own(runId) });
    const release = b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("run-1");
    await sleep(HOLD_MS + 200);
    await b.access.forgetSignIns();
    expect(b.forgets(), "a steered message").toBe(1);
    await b.access.forgetSignIns();
    expect(b.forgets(), "confirmed, and nothing was handed out since").toBe(1);
    expect(await b.api()).toBe("run-1");
    release();
    b.access.pause();
    await sleep(HOLD_MS + 200);
    b.access.activate({ ...scope, runId: "run-2" });
    await b.access.queueCleared;
    expect(b.forgets(), "the next run").toBe(2);
    expect(await b.api()).toBe("run-2");
  }, 60_000);

  it("holds nothing where no sandbox could be told, so a steered message does not wait", async () => {
    const b = await box({ signInHoldMs: 30_000, local: true, answer: (_asked, count) => own(`own-${count}`) });
    b.access.activate({ ...scope, runId: "run-1" });
    expect([await b.api(), await b.api()]).toEqual(["own-1", "own-2"]);
    const from = Date.now();
    await b.access.forgetSignIns();
    expect(Date.now() - from).toBeLessThan(1_000);
  }, 60_000);

  it("lets nothing follow until the sandbox has confirmed, also after the time is over", async () => {
    let answers = false;
    const b = await box({ signInHoldMs: HOLD_MS, answer: ({ runId }) => own(runId), refuse: script => !answers && script.includes("held-epoch") });
    const release = b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("run-1");
    await sleep(HOLD_MS + 200);
    // Four messages that wait together share the three tries.
    const refused = await Promise.allSettled(Array.from({ length: 4 }, () => b.access.forgetSignIns()));
    expect(refused.map(one => one.status === "rejected" && one.reason instanceof GitHubSignInNotForgotten)).toEqual([true, true, true, true]);
    expect(b.forgets()).toBe(3);
    release();
    b.access.pause();
    b.access.activate({ ...scope, runId: "run-2" });
    await expect(b.access.queueCleared).rejects.toBeInstanceOf(GitHubSignInNotForgotten);
    answers = true;
    await b.access.forgetSignIns();
    expect(await b.api()).toBe("run-2");
  }, 60_000);

  it("is asked for again after one failed try", async () => {
    let fails = 1;
    const b = await box({ signInHoldMs: 30_000, answer: ({ runId }) => own(runId), refuse: script => script.includes("held-epoch") && fails-- > 0 });
    const release = b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("run-1");
    release();
    b.access.pause();
    b.access.activate({ ...scope, runId: "run-2" });
    await b.access.queueCleared;
    expect(b.forgets()).toBe(2);
    expect(await b.api()).toBe("run-2");
  }, 60_000);

  it("is forgotten in a slow sandbox too, which confirms the first try while the second is under way", async () => {
    const b = await box({ signInHoldMs: 30_000, answer: ({ runId }) => own(runId), before: script => script.includes("held-epoch") ? sleep(6_500).then(() => {}) : undefined });
    const release = b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("run-1");
    release();
    const from = performance.now();
    b.access.activate({ ...scope, runId: "run-2" });
    await b.access.queueCleared;
    expect(performance.now() - from).toBeLessThan(10_000);
    expect(b.forgets()).toBe(2);
    expect(await b.api()).toBe("run-2");
  }, 60_000);

  it("is still held when it was handed out while the sandbox was forgetting an earlier one, whatever the server's clock says", async () => {
    let letGo = () => {}, slowOnce = true, who = "first";
    const confirmation = new Promise<void>(resolve => { letGo = resolve; });
    const b = await box({ signInHoldMs: 30_000, answer: ({ repository }) => own(`${who}-${repository}`), before: script => {
      if (!script.includes("held-epoch") || !slowOnce) return undefined;
      slowOnce = false;
      return confirmation;
    } });
    b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("first-acme/one");
    const forgetting = b.access.forgetSignIns();
    const back = vi.spyOn(Date, "now").mockImplementation(() => performance.timeOrigin + performance.now() - 3_600_000);
    try { expect(await b.api("acme/two")).toBe("first-acme/two"); } finally { back.mockRestore(); }
    letGo();
    await forgetting;
    who = "second";
    await b.access.forgetSignIns();
    expect(b.forgets()).toBe(2);
    expect(await b.api("acme/two")).toBe("second-acme/two");
  }, 60_000);

  it("is in no file of the sandbox", async () => {
    const b = await box({ signInHoldMs: 30_000, answer: () => own("a-token-nobody-may-find") });
    b.access.activate({ ...scope, runId: "run-1" });
    expect(await b.api()).toBe("a-token-nobody-may-find");
    expect(await b.api()).toBe("a-token-nobody-may-find");
    const found: string[] = [];
    await expect.poll(async () => {
      found.length = 0;
      for (const entry of await readdir(b.root, { recursive: true, withFileTypes: true })) {
        if (!entry.isFile()) continue;
        const file = path.join(entry.parentPath, entry.name);
        if ((await readFile(file, "utf8").catch(() => "")).includes("a-token-nobody-may-find")) found.push(file);
      }
      return found;
    }, { timeout: 5_000 }).toEqual([]);
    expect(b.asked).toHaveLength(1);
  }, 60_000);
});
