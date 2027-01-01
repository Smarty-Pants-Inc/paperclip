// Fork: a new conversation needs longer than usual to begin, because Pi, its driver and its extensions are read from a slow disk. The
// controller waits 60 seconds for that and says so in the command that starts Pi, as it does for a saved conversation. A Runner that isn't
// told ends Pi after 25 seconds. Real runnerd and controller, the fake app server as Pi's and Codex's command, synthetic ids only.
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs, runnerKnowsStartWait } from "../../test/support/runnerd-transport.js";

/** An older Runner doesn't know the wait and ends Pi after 25 seconds, as before. */
const knowsWait = runnerKnowsStartWait();

const WAIT_MS = 60_000;
const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const seconds = (from: number) => (performance.now() - from) / 1_000;

/** A new conversation, in a sandbox that never held one. Its provider's command does this first. */
async function newConversation(provider: "pi_rpc" | "codex", first: string) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-slow-start-")), command = join(root, "provider-command"), calls = join(root, "calls.log");
  await writeFile(command, `#!/bin/sh\n${first}\nexec ${[fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids")].map(quoted).join(" ")}\n`, { mode: 0o700 });
  const bundle = createCapabilityRunnerdCodexTransport({ provider, stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command, codexArgs: [],
    ...(provider === "pi_rpc" ? { piProxyPath: command, piRpcModel: "example/model" } : {}), lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    prpIdentity: { runnerInstanceId: "slow-runner", environmentLeaseId: "slow-lease", runId: "slow-run", normalizedSessionId: "slow-session", turnId: "slow-turn", itemId: "slow-item" } });
  type Command = { type: string; payload: Record<string, unknown>; result?: { result?: { classification?: string } } };
  return {
    begin: async () => (await bundle.transport.request("thread/start", { cwd: root, model: "example/model" })).thread as { id: string },
    opening: async () => (JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8")) as { commands: Command[] })
      .commands.filter(({ type }) => type === "session.open"),
    begun: async () => (await readFile(calls, "utf8")).split("\n").filter(line => line === "thread/start").length,
    async cleanup() {
      await bundle.transport.close().catch(() => undefined);
      try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
      await rm(root, { recursive: true, force: true });
    },
  };
}

it.concurrent("a new conversation with a 35 second startup uses the Runner's supported wait", async () => {
  const conversation = await newConversation("pi_rpc", "sleep 35");
  try {
    const since = performance.now();
    if (!knowsWait) {
      await expect(conversation.begin()).rejects.toThrow(/initialize response timed out/);
      expect(seconds(since)).toBeGreaterThan(24);
      expect(seconds(since)).toBeLessThan(35);
      return;
    }
    const thread = await conversation.begin();
    expect(thread.id).toEqual(expect.any(String));
    expect(seconds(since)).toBeGreaterThan(34);
    expect((await conversation.opening()).map(command => command.payload.providerStartWaitMs)).toEqual([WAIT_MS]);
    expect(await conversation.begun()).toBe(1);
  } finally { await conversation.cleanup(); }
}, 120_000);

it.concurrent("a Pi that never answers is ended by the Runner, inside the controller's wait", async () => {
  const conversation = await newConversation("pi_rpc", "sleep 600");
  try {
    const since = performance.now();
    await expect(conversation.begin()).rejects.toThrow(knowsWait ? /provider_start_no_answer/ : /initialize response timed out/);
    expect(seconds(since)).toBeGreaterThan(knowsWait ? 47 : 24);
    expect(seconds(since)).toBeLessThan(knowsWait ? WAIT_MS / 1_000 : 35);
    expect((await conversation.opening()).map(command => command.result?.result?.classification)).toEqual([knowsWait ? "provider_start_no_answer" : undefined]);
  } finally { await conversation.cleanup(); }
}, 120_000);

it.concurrent("Codex, for which the controller waits only 30 seconds here, isn't promised more", async () => {
  const conversation = await newConversation("codex", "true");
  try {
    await conversation.begin();
    expect((await conversation.opening()).map(command => command.payload)).toEqual([{ reuse: "same_session" }]);
  } finally { await conversation.cleanup(); }
}, 120_000);
