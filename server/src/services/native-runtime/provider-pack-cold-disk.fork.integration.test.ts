// Fork: a box that slept reads its files back slowly. The check of the provider pack comes before anything of the run
// starts, so a slow answer must cost the person neither the start nor the conversation.
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { agents } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { prepareVerifiedRemoteProviderPack, useVerifiedPreinstalledRemoteProviderPack } from "./remote-provider-pack.js";
import { canonicalProviderPackJson, verifyRemoteProviderPack } from "./remote-provider-pack-verification.js";

describeEmbeddedPostgres("a kept conversation on a box whose pack is read back slowly", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded", errorCode: null }, saved = { closed: 1, busy: 0, failed: 0 };

  /** Both boxes below are boxes that the provider kept: there every try has the longer time from the start. */
  const KEPT = 120_000;

  /** One finished turn whose conversation was saved. Then the box sleeps, and another server process works for the task. */
  async function slept() {
    t = await sandboxConversation(fixture);
    const first = await t.startController();
    expect(await first.wake()).toMatchObject(succeeded);
    expect(await first.pause()).toMatchObject(saved);
    await first.kill();
    t.stopRunner();
    return t.startController();
  }

  boxIt.each([["longer than a usual try", 40_000], ["longer than two usual tries", 80_000]] as const)(
    "goes on in one start when the check takes %s", async (_name, needs) => {
      const controller = await slept();
      t.coolPack(needs);
      expect(await controller.say("Check April too.")).toMatchObject(succeeded);
      const thread = (await t.opens())[0]!.thread;
      expect(await t.opens()).toEqual([{ event: "start", thread }, { event: "resume", thread }]);
      expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
      expect(t.packChecks()).toEqual([KEPT]);
    }, 240_000);

  boxIt("does not ask twice about a pack that is not the released one, and stages it again", async () => {
    const controller = await slept();
    t.coolPack(0);
    await t.spoilPack();
    expect(await controller.say("Check April too.")).toMatchObject(succeeded);
    expect((await t.turns()).map(({ before }) => before)).toEqual([0, 1]);
    expect(new Set(t.packChecks())).toEqual(new Set([KEPT]));
  }, 240_000);

  /** One finished turn whose Runner the server still keeps, and then another model for the agent: the next message starts a new Runner. */
  async function changed() {
    t = await sandboxConversation(fixture);
    const controller = await t.startController();
    expect(await controller.wake()).toMatchObject(succeeded);
    await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/second", lifecycleMode: "warm", idleTimeoutMs: 600_000 } })
      .where(eq(agents.id, t.agentId));
    return controller;
  }

  boxIt.each([["on a server that starts the conversation anew", slept], ["on the server that ends the Runner of the turn before", changed]] as const)(
    "ends at once when the person stops it during the check: %s", async (_name, before) => {
      const controller = await before();
      t.coolPack(80_000);
      t.silencePack(1);
      const run = controller.say("Check April too.");
      await expect.poll(() => t.packChecks(), { timeout: 60_000 }).toEqual([KEPT]);
      const pressed = Date.now();
      expect(await controller.stop()).toMatchObject({ status: "cancelled" });
      expect(await run).toMatchObject({ status: "cancelled" });
      expect(Date.now() - pressed).toBeLessThan(20_000);
      expect(await t.turns()).toHaveLength(1);
    }, 240_000);
});

describe("the check of a provider pack in a sandbox", () => {
  let root: string;
  beforeEach(async () => { root = await mkdtemp(join(tmpdir(), "slow-pack-")); });
  afterEach(() => rm(root, { recursive: true, force: true }));
  const sha = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;

  /** A real pack, and a runner that runs each command in a real process whose clock says it has been reading for so long. */
  async function check(readFor: (check: number) => number, sandbox: boolean) {
    const put = async (path: string, text: string) => {
      await mkdir(dirname(join(root, path)), { recursive: true });
      await writeFile(join(root, path), text);
      return { path, sha256: sha(text) };
    };
    const node = join(root, "node_modules/node/bin/node");
    await mkdir(dirname(node), { recursive: true });
    await symlink(process.execPath, node);
    const nodeCommand = { path: "node_modules/node/bin/node", sha256: "" };
    nodeCommand.sha256 = `sha256:${spawnSync("sha256sum", [process.execPath], { encoding: "utf8" }).stdout.split(" ")[0]}`;
    const productionLock = await put("pnpm-lock.yaml", "lock\n"), driver = await put("dist/driver.js", "// driver\n");
    const payload = { compatibility: { pi_rpc: 1 }, contractDigest: sha("contracts"), pins: { nodeMinimum: "24.11.0" },
      target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "a".repeat(40),
      artifacts: { nodeCommand, productionLock }, distDigest: sha(`file\0driver.js\0${driver.sha256}\n`) };
    const manifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: sha(canonicalProviderPackJson(payload)) };
    await put("provider-pack.json", JSON.stringify(manifest));
    const given: { timeoutMs?: number; exitCode: number | null }[] = [];
    const execute = async ({ command, args = [], timeoutMs }: { command: string; args?: string[]; timeoutMs?: number }) => {
      const clock = `process.uptime=()=>${readFor(given.length + 1)};`;
      const done = spawnSync(command, args[0] === "-e" ? ["-e", clock + args[1], ...args.slice(2)] : args, { cwd: root, encoding: "utf8" });
      given.push({ timeoutMs, exitCode: done.status });
      return { exitCode: done.status, signal: done.signal, timedOut: false, stdout: done.stdout, stderr: done.stderr, pid: null, startedAt: null };
    };
    const result = await verifyRemoteProviderPack({ runner: { execute } as never, cwd: root, packRoot: root, manifest: manifest as never, sandbox })
      .then(found => ({ found }), (error: Error) => ({ error: error.message }));
    return { result, given, manifest };
  }

  it("ends itself before its time is over, and then gets 90 seconds", async () => {
    const { result, given, manifest } = await check(number => number === 1 ? 26 : 60, true);
    expect(given).toEqual([{ timeoutMs: 30_000, exitCode: 75 }, { timeoutMs: 90_000, exitCode: 0 }]);
    expect(result).toEqual({ found: manifest });
  });

  it("has no answer about a pack that is still being read after both tries", async () => {
    const { result, given } = await check(() => 86, true);
    expect(given).toEqual([{ timeoutMs: 30_000, exitCode: 75 }, { timeoutMs: 90_000, exitCode: 75 }]);
    expect(result).toEqual({ error: "runner_remote_provider_verification_unavailable: provider pack verification unconfirmed (the pack was still being read after 85 s)" });
  });

  it("keeps its time everywhere else", async () => {
    const { result, given, manifest } = await check(() => 86, false);
    expect(given).toEqual([{ timeoutMs: 30_000, exitCode: 0 }]);
    expect(result).toEqual({ found: manifest });
  });

  it.each(["checks the staged pack", "looks for an image pack", "checks an image pack"])("searches and writes nothing more once a Stop comes while it %s", async when => {
    const stop = new AbortController(), stopped = new Error("stopped"), did: string[] = [];
    const step = (name: string) => { did.push(name); if (name === when) { stop.abort(stopped); throw stopped; } };
    await expect(prepareVerifiedRemoteProviderPack({
      signal: stop.signal,
      verifyStaged: async () => { step("checks the staged pack"); throw new Error("missing"); },
      usePreinstalled: async onRejected => {
        did.push("looks for an image pack");
        if (when === "looks for an image pack") { stop.abort(stopped); return false; }
        return useVerifiedPreinstalledRemoteProviderPack({ candidates: ["/opt/one", "/opt/two"], signal: stop.signal, onRejected,
          verifyAndLink: async () => step("checks an image pack") });
      },
      stageAndVerify: async () => { did.push("uploads"); },
    })).rejects.toBe(stopped);
    expect(did.at(-1)).toBe(when);
    expect(new Set(did).size).toBe(did.length);
  });
});
