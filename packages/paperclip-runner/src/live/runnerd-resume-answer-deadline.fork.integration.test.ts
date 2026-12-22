import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCodexTaskEnvelope } from "../contracts/codex.js";
import { CodexAppServerDriver } from "../drivers/codex/codex-app-server-driver.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Fork: a saved Codex conversation reopens slowly on a machine that has just woken. A cold Runner reopens it inside
 * run.attach and waits up to 30 s for each answer, so the controller's own wait for that command has to be longer than
 * one answer. Real runnerd and controller, the fake app server as Codex, synthetic ids only.
 */

const identity = (run: string) => ({ runnerInstanceId: "deadline-runner", environmentLeaseId: "deadline-lease", runId: `${run}-run`,
  normalizedSessionId: "deadline-session", turnId: `${run}-turn`, itemId: `${run}-item` });

type Journal = { committedEvents?: Array<{ eventType: string }> };

const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
/** A conversation whose first run ended. Its second provider start answers after 15 s and then after 20 s. */
async function savedConversation() {
  const root = await mkdtemp(join(tmpdir(), "runnerd-resume-deadline-"));
  const calls = join(root, "calls.log");
  const command = join(root, "provider-command"), starts = join(root, "starts.log");
  const fake = [fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids")].map(quoted).join(" ");
  await writeFile(command, `#!/bin/sh\necho start >> ${quoted(starts)}\nif [ "$(wc -l < ${quoted(starts)})" -eq 2 ]; then sleep 15; exec ${fake} --thread-resume-delay-ms 20000\nelse exec ${fake}\nfi\n`, { mode: 0o700 });
  const journal = async () => JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8")) as Journal;
  const count = async (method: string) => (await readFile(calls, "utf8")).split(/\r?\n/).filter(line => line === method).length;
  const bundles: Array<ReturnType<typeof createCapabilityRunnerdCodexTransport>> = [];
  const open = (run: string, session?: { driverSessionId: string; providerSessionId: string }) => {
    const bundle = createCapabilityRunnerdCodexTransport({
      provider: "codex", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command, codexArgs: [],
      lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 2_000,
      prpIdentity: identity(run), ...(session ? { resumeProviderSession: session } : {}),
    });
    bundles.push(bundle);
    return bundle;
  };
  const first = open("first");
  const thread = (await first.transport.request("thread/start", { cwd: root, model: "example/model" })).thread as { id: string; sessionId: string };
  await first.transport.request("turn/start", { input: [{ type: "text", text: "Answer the person." }] });
  await vi.waitFor(async () => expect((await journal()).committedEvents?.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 15_000 });
  await first.transport.close();
  const saved = { driverSessionId: thread.id, providerSessionId: thread.sessionId };
  /** The next run's driver on a cold Runner, as the server recovers a saved conversation. */
  const recover = async (run: string) => {
    const driver = new CodexAppServerDriver({ conversationMode: "direct",
      taskEnvelope: createCodexTaskEnvelope({ objective: "Answer the person", contractRevision: "fixture", criteria: [] }),
      transportFactory: () => open(run, saved).transport, workingDirectoryAuthority: "remote_runner", environment: { PAPERCLIP_WORKSPACE_CWD: root } });
    const startedAt = performance.now();
    const result = await driver.recoverSession({ driverKind: "codex_app_server", ...saved, runId: identity(run).runId,
      normalizedSessionId: identity(run).normalizedSessionId });
    return { result, elapsedMs: performance.now() - startedAt };
  };
  const cleanup = async () => {
    await Promise.allSettled(bundles.map(bundle => bundle.transport.close()));
    try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
    await rm(root, { recursive: true, force: true });
  };
  return { root, thread, journal, count, recover, cleanup };
}

it("a Codex that needs 35 seconds in all goes on in its conversation", async () => {
  const conversation = await savedConversation();
  try {
    const { result, elapsedMs } = await conversation.recover("second");
    expect(result.recovered, `after ${Math.round(elapsedMs)} ms: ${result.reason}`).toBe(true);
    expect(elapsedMs).toBeGreaterThanOrEqual(35_000);
    expect(result.session!.ids().driverSessionId).toBe(conversation.thread.id);
    expect(await conversation.count("thread/start")).toBe(1);
    expect(await conversation.count("thread/resume")).toBe(1);
    await result.session!.close({ reason: "test complete" });
  } finally {
    await conversation.cleanup();
  }
}, 180_000);
