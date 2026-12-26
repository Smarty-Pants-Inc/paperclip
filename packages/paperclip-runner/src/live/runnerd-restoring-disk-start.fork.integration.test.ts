// Fork: a sandbox is handed over while its own disk is still being brought back, and Pi, its driver and the conversation
// are read through a stand-in: starts of up to three minutes were seen. The controller then waits 162 s instead of 60, and
// says so in the command that starts Pi. Only a Runner that hears a Stop meanwhile takes the longer number, so a person never
// waits for such a start. Real runnerd and controller, the fake app server as Pi's command, synthetic ids only.
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCodexTaskEnvelope } from "../contracts/codex.js";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { CodexAppServerDriver } from "../drivers/codex/codex-app-server-driver.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

const PLAIN_MS = 60_000, RESTORING_MS = 162_000;
const identity = (run: string) => ({ runnerInstanceId: "restoring-runner", environmentLeaseId: "restoring-lease", runId: `${run}-run`,
  normalizedSessionId: "restoring-session", turnId: `${run}-turn`, itemId: `${run}-item` });
const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const seconds = (from: number) => (performance.now() - from) / 1_000;
/** Passes the Runner's connections on, and can cut them off. */
async function line(target: string) {
  const { hostname, port } = new URL(target), open = new Set<Socket>();
  let connections = 0;
  const server = createServer(client => {
    connections += 1;
    const controller = connect(Number(port), hostname);
    client.pipe(controller).pipe(client);
    for (const [one, other] of [[client, controller], [controller, client]] as const) {
      open.add(one); one.on("close", () => { open.delete(one); other.destroy(); }); one.on("error", () => other.destroy());
    }
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const cut = () => { for (const socket of open) socket.destroy(); };
  return { url: target.replace(`:${port}`, `:${(server.address() as { port: number }).port}`), cut, connections: () => connections, close: () => { cut(); server.close(); } };
}

/** Pi's command: its start number `slow` does what `then` says, every other start is quick. */
async function sandbox(slow: number, then: (fake: string) => string) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-restoring-")), calls = join(root, "calls.log");
  const command = join(root, "provider-command"), starts = join(root, "starts.log");
  const fake = [fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids")].map(quoted).join(" ");
  await writeFile(command, `#!/bin/sh\necho start >> ${quoted(starts)}\nif [ "$(wc -l < ${quoted(starts)})" -eq ${slow} ]; then ${then(fake)}\nelse exec ${fake}\nfi\n`, { mode: 0o700 });
  const read = async (path: string) => readFile(path, "utf8").catch(() => "");
  const bundles: ReturnType<typeof createCapabilityRunnerdCodexTransport>[] = [], lines: Awaited<ReturnType<typeof line>>[] = [];
  const open = (run: string, session?: { driverSessionId: string; providerSessionId: string }, diskRestoring = false) => {
    let core: DurablePrpControlPlane | null = null;
    const bundle = createCapabilityRunnerdCodexTransport({
      provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command, codexArgs: [],
      piProxyPath: command, piRpcModel: "example/model", lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 600_000 },
      runnerReconnectGraceMs: 420_000, prpIdentity: identity(run), sandboxDiskRestoring: () => diskRestoring,
      ...(session ? { resumeProviderSession: session } : {}),
      controlPlaneRegistration: async registered => {
        core = registered;
        await registered.start();
        lines.push(await line(registered.connectUrl));
        return { connectUrl: lines.at(-1)!.url, release: () => undefined };
      },
    });
    bundles.push(bundle);
    /** The next run's driver on a cold Runner, as the server recovers a saved conversation. */
    const recover = () => new CodexAppServerDriver({ conversationMode: "direct",
      taskEnvelope: createCodexTaskEnvelope({ objective: "Answer the person", contractRevision: "fixture", criteria: [] }),
      transportFactory: () => bundle.transport, workingDirectoryAuthority: "remote_runner", environment: { PAPERCLIP_WORKSPACE_CWD: root },
    }).recoverSession({ driverKind: "codex_app_server", ...session!, runId: identity(run).runId, normalizedSessionId: identity(run).normalizedSessionId });
    return { ...bundle, recover, core: () => core!, line: () => lines.at(-1)!, commands: (type: string) => core!.store.state.commands.filter(command => command.type === type) };
  };
  return {
    root, open, count: async (method: string) => (await read(calls)).split("\n").filter(line => line === method).length,
    /** The first run, with one finished turn; its Runner is still there. */
    async finishedTurn() {
      const first = open("first");
      const thread = (await first.transport.request("thread/start", { cwd: root, model: "example/model" })).thread as { id: string; sessionId: string };
      await first.transport.request("turn/start", { input: [{ type: "text", text: "Answer the person." }] });
      await vi.waitFor(() => expect(first.core().store.state.committedEvents.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 15_000 });
      await first.transport.close();
      return { driverSessionId: thread.id, providerSessionId: thread.sessionId };
    },
    async cleanup() {
      await Promise.allSettled(bundles.map(bundle => bundle.transport.close()));
      for (const opened of lines) opened.close();
      try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
      await rm(root, { recursive: true, force: true });
    },
  };
}
const waits = (payload: Record<string, unknown>) => [payload.providerStartWaitMs, payload.providerStartRestoringWaitMs];
const RESUME_AFTER_70 = (fake: string) => `exec ${fake} --thread-resume-delay-ms 70000`;
const SILENT = (fake: string) => `exec ${fake} --thread-resume-delay-ms 600000`;

it.concurrent("a saved conversation goes on although Pi needs 70 seconds while the disk comes back, and the next run waits as always", async () => {
  const box = await sandbox(2, RESUME_AFTER_70);
  try {
    const saved = await box.finishedTurn(), since = performance.now(), second = box.open("second", saved, true);
    const result = await second.recover();
    expect(result.recovered, `after ${Math.round(seconds(since))} s: ${result.reason}`).toBe(true);
    expect(seconds(since)).toBeGreaterThan(69);
    expect(result.session!.ids().driverSessionId).toBe(saved.driverSessionId);
    expect(second.commands("run.attach").map(command => waits(command.payload))).toEqual([[PLAIN_MS, RESTORING_MS]]);
    await result.session!.close({ reason: "test complete" });
    const third = box.open("third", saved), next = await third.recover();
    expect(next.recovered, next.reason).toBe(true);
    expect(third.commands("run.attach").at(-1)!.payload).not.toHaveProperty("providerStartRestoringWaitMs");
    expect([await box.count("thread/start"), await box.count("thread/resume")]).toEqual([1, 2]);
  } finally { await box.cleanup(); }
}, 180_000);

it.concurrent("the longer wait stays when the connection breaks during such a start: the Runner signs in again when Pi is there", async () => {
  const box = await sandbox(2, RESUME_AFTER_70);
  try {
    const saved = await box.finishedTurn(), since = performance.now(), second = box.open("second", saved, true);
    const opening = second.recover();
    await vi.waitFor(() => expect(second.commands("run.attach").map(command => command.status)).toEqual(["pending"]), { timeout: 20_000 });
    await vi.waitFor(async () => expect(await box.count("thread/resume")).toBe(1), { timeout: 20_000 });
    second.line().cut();
    const result = await opening;
    expect(result.recovered, `after ${Math.round(seconds(since))} s: ${result.reason}`).toBe(true);
    expect(seconds(since)).toBeGreaterThan(69);
    expect(second.line().connections()).toBe(2);
    expect(result.session!.ids().driverSessionId).toBe(saved.driverSessionId);
  } finally { await box.cleanup(); }
}, 180_000);

it.concurrent("a relaunched Runner of the same run, which gets no attachment, has the same wait", async () => {
  const box = await sandbox(2, RESUME_AFTER_70);
  try {
    const saved = await box.finishedTurn(), since = performance.now(), again = box.open("first", saved, true);
    expect((await again.transport.request("thread/read", {})).thread).toMatchObject({ id: saved.driverSessionId });
    expect(seconds(since)).toBeGreaterThan(69);
    expect(again.commands("run.attach")).toEqual([]);
    expect([await box.count("thread/start"), await box.count("thread/resume")]).toEqual([1, 1]);
  } finally { await box.cleanup(); }
}, 180_000);

it.concurrent("a new conversation begins although Pi's program needs 70 seconds to load", async () => {
  const box = await sandbox(1, fake => `sleep 70; exec ${fake}`);
  try {
    const since = performance.now(), first = box.open("first", undefined, true);
    const opened = await first.transport.request("thread/start", { cwd: box.root, model: "example/model" });
    expect((opened.thread as { id: string }).id).toEqual(expect.any(String));
    expect(seconds(since)).toBeGreaterThan(69);
    expect(first.commands("session.open").map(command => waits(command.payload))).toEqual([[PLAIN_MS, RESTORING_MS]]);
    expect(await box.count("thread/start")).toBe(1);
  } finally { await box.cleanup(); }
}, 180_000);

it.concurrent("a Stop 65 seconds into such a start ends it at once, and the next run goes on in the conversation", async () => {
  const box = await sandbox(2, SILENT);
  try {
    const saved = await box.finishedTurn(), second = box.open("second", saved, true), since = performance.now();
    const opening = second.recover().then(result => result.recovered, () => false);
    await new Promise(resolve => setTimeout(resolve, 65_000));
    expect(second.commands("run.attach").map(command => command.status), `after ${Math.round(seconds(since))} s`).toEqual(["pending"]);
    const stopped = performance.now();
    await second.transport.close();
    expect(seconds(stopped)).toBeLessThan(3);
    expect(await opening).toBe(false);
    expect(second.evidence()).toMatchObject({ runnerExited: true, runnerExitCode: 0, runnerSignal: null });
    expect((second.commands("run.attach")[0]!.result as { result?: { classification?: string } }).result?.classification).toBe("provider_start_stopped");
    const next = await box.open("third", saved).recover();
    expect(next.recovered, next.reason).toBe(true);
    expect(next.session!.ids().driverSessionId).toBe(saved.driverSessionId);
    expect(await box.count("thread/start")).toBe(1);
  } finally { await box.cleanup(); }
}, 180_000);
