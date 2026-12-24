// Fork: a copy of the conversation's Runner state goes back into its empty place. The script runs for real, on files of its own.
import { createHash } from "node:crypto";
import { execFile, spawn } from "node:child_process";
import { mkdir, mkdtemp, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { putBackStateSetAside } from "./runner-authority-collision.fork.js";

type Input = Parameters<typeof putBackStateSetAside>[0];

describe.skipIf(process.platform !== "linux")("the Runner state that a stopped start put aside", () => {
  const prior = { runnerInstanceId: "runner", environmentLeaseId: "lease", runId: "run", normalizedSessionId: "session", turnId: "turn", itemId: "item" } as Input["prior"];
  const state = JSON.stringify({ schema: "paperclip.runner.durable.state.v1", lifecycle: "suspended", ...prior });
  let root = "", place = "", aside = "", commands = 0;
  const run = (args: string[]) => new Promise<{ exitCode: number; stdout: string }>(done => execFile("node", args, (error, stdout) =>
    done({ exitCode: error ? Number(error.code) || 1 : 0, stdout })));
  const runner = (execute = run): Input["runner"] => ({ execute: async ({ args }) => {
    commands++;
    return { ...await execute(args ?? []), signal: null, timedOut: false, stderr: "", pid: null, startedAt: null } as never;
  } });
  const putBack = (execute?: typeof run) => putBackStateSetAside({ runner: runner(execute), stateDirectory: join(root, "runner"), prior });

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), "put-back-"));
    commands = 0;
    const epoch = join(root, "authority-epochs", `epoch-${createHash("sha256").update(JSON.stringify(prior)).digest("hex").slice(0, 24)}`);
    await mkdir(join(root, "runner"));
    await mkdir(epoch, { recursive: true });
    place = join(root, "runner", "runner-state.json");
    aside = join(epoch, "runner-state.json");
    await writeFile(aside, state);
  });
  afterEach(() => rm(root, { recursive: true, force: true }));
  const left = async () => ({ place: await readFile(place, "utf8").catch(() => null), aside: await readFile(aside, "utf8"), files: await readdir(join(root, "runner")) });

  it("is copied into the empty place, and the one aside stays a file of its own", async () => {
    // Half a copy that an earlier try left behind doesn't matter.
    await writeFile(join(root, "runner", "runner-state.put-back-earlier"), state.slice(0, 9));
    expect(await putBack()).toBe("back");
    expect(await left()).toEqual({ place: state, aside: state, files: ["runner-state.json", "runner-state.put-back-earlier"] });
    expect((await stat(place)).ino).not.toBe((await stat(aside)).ino);
    expect((await stat(place)).nlink).toBe(1);
  });

  it("never replaces a file that lies in the place by now", async () => {
    expect(await putBack(async args => {
      // It appears between the look aside and the copy.
      if (commands === 2) await writeFile(place, "a new Runner's own");
      return run(args);
    })).toBe("taken");
    expect(await left()).toEqual({ place: "a new Runner's own", aside: state, files: ["runner-state.json"] });
  });

  it("is written once when two do it together", async () => {
    expect((await Promise.all([putBack(), putBack()])).sort()).toEqual(["back", "taken"]);
    expect(await left()).toEqual({ place: state, aside: state, files: ["runner-state.json"] });
  });

  it("stays aside when it changed since it was read", async () => {
    expect(await putBack(async args => {
      if (commands === 2) await writeFile(aside, `${state} `);
      return run(args);
    })).toBe(false);
    expect(await left()).toMatchObject({ place: null, files: [] });
  });

  it.each([["another run's", state.replace('"run"', '"other"')], ["another conversation's", state.replace('"session"', '"other"')],
    ["cut off", state.slice(0, -5)], ["not settled", state.replace("suspended", "active")]])("stays aside when it is %s", async (_what, bytes) => {
    await writeFile(aside, bytes);
    expect(await putBack()).toBe(false);
    expect(await left()).toEqual({ place: null, aside: bytes, files: [] });
    expect(commands).toBe(1);
  });

  it("stays aside while a Runner works on the folder", async () => {
    const alive = spawn("node", ["-e", "console.log(1); setInterval(() => {}, 1000)", join(root, "runner")], { argv0: "paperclip-runnerd", stdio: ["ignore", "pipe", "ignore"] });
    try {
      await new Promise(ready => alive.stdout.once("data", ready));
      expect(await putBack()).toBe(false);
      expect(await left()).toEqual({ place: null, aside: state, files: [] });
    } finally { alive.kill(); }
  });

  it("is not written a second time when the sandbox doesn't say that it was", async () => {
    expect(await putBack(async args => {
      const result = await run(args);
      return commands === 2 ? { ...result, exitCode: 1 } : result;
    })).toBe(false);
    expect(commands).toBe(2);
  });
});
