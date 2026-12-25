import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

async function collect(): Promise<void> {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  for (let round = 0; round < 4; round += 1) { gc(); await new Promise<void>(resolveTick => setImmediate(resolveTick)); }
}

/**
 * Ours: one warm Runner serves run after run on one transport, and the transport lives as long as the conversation.
 * Each run attaches in its own async scope, with a registration that holds what the run loaded. Once a later run has
 * attached, the transport must let the earlier one go; it must not collect every run the conversation ever had.
 */
it("keeps no earlier run of a warm session in memory", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-finished-runs-"));
  const binary = defaultCapabilityRunnerdBinary();
  const scope = new AsyncLocalStorage<object>();
  const runs: WeakRef<object>[] = [];
  const started = new WeakSet<object>();
  const handle = createCapabilityRunnerdCodexTransport({
    runnerArtifact: { version: "0.3.0", digest: `sha256:${createHash("sha256").update(await readFile(binary)).digest("hex")}` },
    runnerProcessLauncher: spec => {
      const child = spawn(binary, [...spec.args], { env: spec.environment, stdio: "ignore" });
      return { child, completion: new Promise((resolveExit, reject) => {
        child.once("error", reject);
        child.once("exit", (code, signal) => resolveExit({ code, signal, stdout: "", stderr: "" }));
      }) };
    },
    codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(root),
    stateDirectory: root,
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    controlPlaneRegistration: async authority => {
      if (!started.has(authority)) { started.add(authority); await authority.start(); }
      const run = scope.getStore();
      return { ready: async () => { void run; }, release: () => { void run; } };
    },
  });
  /** What the server does for each run: it attaches inside the run's own scope. */
  const inRun = async (work: () => Promise<unknown>) => {
    const run = { thread: new Array(50_000).fill("comment") };
    runs.push(new WeakRef(run));
    await scope.run(run, work);
  };
  try {
    await inRun(() => handle.transport.request("thread/start", { cwd: root, model: "selected-model", dynamicTools: [] }));
    for (const n of [2, 3, 4, 5, 6]) {
      await inRun(() => handle.transport.attachRun!({ runId: `run-${n}`, turnId: `turn-${n}`, itemId: `item-${n}` }));
    }
    await collect();
    const kept = runs.flatMap((run, index) => run.deref() ? [index + 1] : []);
    // Run 1 opened the Runner's own connection and handles, which live in its scope for the whole session.
    expect(kept.filter(run => run !== 1)).toEqual([6]);
  } finally {
    await handle.transport.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
