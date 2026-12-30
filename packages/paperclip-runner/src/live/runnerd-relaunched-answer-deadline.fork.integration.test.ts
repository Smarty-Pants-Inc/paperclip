// Fork: run.attach is not the only command that reopens a saved conversation. When the Runner of a run is relaunched, the
// conversation is reopened behind a barrier (runner.drain) that carried no wait: Codex had 30 s and Pi 25 s, and the
// controller gave Codex up after 30 s without the Runner's word. Real runnerd and controller, the fake app server as Codex
// and as Pi's command.
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs, runnerKnowsStartWait } from "../../test/support/runnerd-transport.js";

/** An older Runner doesn't know the wait and ends Pi after 25 seconds, as before. */
const startIt = it.skipIf(!runnerKnowsStartWait());

const identity = (run: string) => ({ runnerInstanceId: "relaunched-runner", environmentLeaseId: "relaunched-lease", runId: `${run}-run`,
  normalizedSessionId: "relaunched-session", turnId: `${run}-turn`, itemId: `${run}-item` });
type Journal = { committedEvents?: { eventType: string }[]; commands?: { type: string; status: string; payload: Record<string, unknown> }[] };
const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;

/** A run with one finished turn. The provider's second start answers thread/resume as `second` says. */
async function finishedTurn(provider: "codex" | "pi_rpc", second: string) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-relaunched-")), calls = join(root, "calls.log");
  const command = join(root, "provider-command"), starts = join(root, "starts.log");
  const fake = [fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids")].map(quoted).join(" ");
  await writeFile(command, `#!/bin/sh\necho start >> ${quoted(starts)}\nif [ "$(wc -l < ${quoted(starts)})" -eq 2 ]; then exec ${fake} ${second}\nelse exec ${fake}\nfi\n`, { mode: 0o700 });
  const journal = async () => JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8")) as Journal;
  const count = async (method: string) => (await readFile(calls, "utf8")).split(/\r?\n/).filter(line => line === method).length;
  const bundles: ReturnType<typeof createCapabilityRunnerdCodexTransport>[] = [];
  const open = (run: string, session?: { driverSessionId: string; providerSessionId: string }) => {
    const bundle = createCapabilityRunnerdCodexTransport({ provider, stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(),
      codexCommand: command, codexArgs: [], ...(provider === "pi_rpc" ? { piProxyPath: command, piRpcModel: "example/model" } : {}),
      lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 600_000 }, runnerReconnectGraceMs: 2_000, prpIdentity: identity(run),
      ...(session ? { resumeProviderSession: session } : {}) });
    bundles.push(bundle);
    return bundle;
  };
  const first = open("first");
  const thread = (await first.transport.request("thread/start", { cwd: root, model: "example/model" })).thread as { id: string; sessionId: string };
  await first.transport.request("turn/start", { input: [{ type: "text", text: "Answer the person." }] });
  await vi.waitFor(async () => expect((await journal()).committedEvents?.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 15_000 });
  return { first, thread, journal, count, starts: async () => (await readFile(starts, "utf8")).trim().split("\n").length,
    again: () => open("first", { driverSessionId: thread.id, providerSessionId: thread.sessionId }),
    async cleanup() {
      await Promise.allSettled(bundles.map(bundle => bundle.transport.close()));
      try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
      await rm(root, { recursive: true, force: true });
    } };
}
const SLOW = "--thread-resume-delay-ms 35000", NEVER = "--thread-resume-delay-ms 600000";

startIt.concurrent.each(["pi_rpc"] as const)("a relaunched Runner of the same run reopens the conversation although %s needs 35 seconds", async provider => {
  const run = await finishedTurn(provider, SLOW);
  try {
    await run.first.transport.close();
    const since = performance.now(), again = run.again();
    expect((await again.transport.request("thread/read", {})).thread).toMatchObject({ id: run.thread.id });
    expect(performance.now() - since).toBeGreaterThan(34_000);
    expect((await run.journal()).commands!.filter(command => command.type === "run.attach"), "no attachment: the barrier alone").toEqual([]);
    expect([await run.count("thread/start"), await run.count("thread/resume")]).toEqual([1, 1]);
  } finally { await run.cleanup(); }
}, 180_000);

startIt.concurrent.each(["pi_rpc"] as const)("a silent %s ends the reopening inside the controller's wait, with the Runner's own word for it", async provider => {
  const run = await finishedTurn(provider, NEVER);
  try {
    await run.first.transport.close();
    const since = performance.now();
    const error = await run.again().transport.request("thread/read", {}).then(() => null, (reason: unknown) => reason);
    const ms = performance.now() - since;
    expect(String(error)).toContain('"classification":"provider_start_no_answer"');
    expect(String(error)).toContain("thread/resume");
    expect(ms).toBeGreaterThan(40_000);
    expect(ms).toBeLessThan(60_000);
  } finally { await run.cleanup(); }
}, 180_000);
