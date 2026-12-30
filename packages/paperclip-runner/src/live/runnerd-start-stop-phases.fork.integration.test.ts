// Fork: starting a saved conversation can take as long as the controller waits, and until it ended the Runner read
// nothing. A person's Stop waited for it, was enforced by a kill, and left a conversation the next run could not go on
// with. Now a stop that arrives during a start ends the start, the Runner ends itself in order, and the next run goes on
// in the same conversation. Real runnerd and controller, the fake app server as Pi's command, synthetic ids only.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCodexTaskEnvelope } from "../contracts/codex.js";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { CodexAppServerDriver } from "../drivers/codex/codex-app-server-driver.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs, runnerKnowsStartWait } from "../../test/support/runnerd-transport.js";

/** An older Runner doesn't know the wait and ends Pi after 25 seconds, as before. */
const startIt = it.skipIf(!runnerKnowsStartWait());

const identity = (run: string) => ({ runnerInstanceId: "stop-runner", environmentLeaseId: "stop-lease", runId: `${run}-run`,
  normalizedSessionId: "stop-session", turnId: `${run}-turn`, itemId: `${run}-item` });
const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };

/** What a controller does first when it closes during a start. A controller without this message has nothing to call. */
const endStart = (core: DurablePrpControlPlane) => (core as { endRunningStart?(): boolean }).endRunningStart?.();

/** A stop takes well under a second on a quiet machine. This leaves room for a full one, and stays under the ten seconds after which
 * a close ends the Runner by a kill, and far under the 48 seconds of the start's own limit. */
const ENDS_WITHIN_MS = 9_000;

/** What the second start does; every start writes the requests it gets into requests.log. */
type Second = { never: "initialize" | "thread/resume" | "thread/read" } | { resumeAfterMs: number };

/** Passes a connection on, and can send the controller's last message a second time, as it was or with one digit changed. */
async function lineBetween(target: string) {
  const { hostname, port } = new URL(target);
  let last: Buffer | null = null, runner: Socket | null = null, connections = 0;
  const server = createServer(client => {
    connections += 1;
    runner = client;
    const controller = connect(Number(port), hostname);
    client.pipe(controller);
    controller.on("data", chunk => { last = chunk; client.write(chunk); });
    for (const [one, other] of [[client, controller], [controller, client]] as const) { one.on("close", () => other.destroy()); one.on("error", () => other.destroy()); }
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const address = server.address() as { port: number };
  return {
    url: target.replace(`:${port}`, `:${address.port}`),
    connections: () => connections,
    again(change: boolean) {
      const frame = Buffer.from(last!);
      if (change) { const at = frame.length - 12; frame[at] = frame[at] === 0x30 ? 0x31 : 0x30; }
      runner!.write(frame);
    },
    close: () => { runner?.destroy(); server.close(); },
  };
}

async function savedConversation(second: Second) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-start-stop-"));
  const calls = join(root, "calls.log"), requests = join(root, "requests.log"), command = join(root, "provider-command"), starts = join(root, "starts.log");
  const fake = (...args: string[]) => [fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids", ...args)].map(quoted).join(" ");
  const onSecond = "never" in second ? `tee ${quoted(requests)} | grep --line-buffered -v '"${second.never}"' | ${fake()}`
    : `tee ${quoted(requests)} | ${fake("--thread-resume-delay-ms", String(second.resumeAfterMs))}`;
  await writeFile(command, `#!/bin/sh\necho $$ >> ${quoted(starts)}\nif [ "$(wc -l < ${quoted(starts)})" -eq 2 ]; then ${onSecond}\nelse exec ${fake()}\nfi\n`, { mode: 0o700 });
  const read = async (path: string) => readFile(path, "utf8").catch(() => "");
  const lines: Array<Awaited<ReturnType<typeof lineBetween>>> = [];
  const open = (run: string, session?: { driverSessionId: string; providerSessionId: string }) => {
    let core: DurablePrpControlPlane | null = null;
    const bundle = createCapabilityRunnerdCodexTransport({
      provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command, codexArgs: [],
      piProxyPath: command, piRpcModel: "example/model", lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
      runnerReconnectGraceMs: 10_000, prpIdentity: identity(run), ...(session ? { resumeProviderSession: session } : {}),
      controlPlaneRegistration: async registered => {
        core = registered;
        await registered.start();
        const line = await lineBetween(registered.connectUrl);
        lines.push(line);
        return { connectUrl: line.url, release: () => undefined };
      },
    });
    /** The next run's driver on a cold Runner, as the server recovers a saved conversation. */
    const recover = () => new CodexAppServerDriver({ conversationMode: "direct",
      taskEnvelope: createCodexTaskEnvelope({ objective: "Answer the person", contractRevision: "fixture", criteria: [] }),
      transportFactory: () => bundle.transport, workingDirectoryAuthority: "remote_runner", environment: { PAPERCLIP_WORKSPACE_CWD: root },
    }).recoverSession({ driverKind: "codex_app_server", ...session!, runId: identity(run).runId, normalizedSessionId: identity(run).normalizedSessionId });
    return { ...bundle, recover, core: () => core!, line: () => lines.at(-1)! };
  };
  const pids: number[] = [];
  const cleanup = async () => {
    for (const line of lines) line.close();
    for (const pid of pids) if (alive(pid)) process.kill(pid, "SIGKILL");
    await rm(root, { recursive: true, force: true });
  };
  const first = open("first");
  const thread = (await first.transport.request("thread/start", { cwd: root, model: "example/model" })).thread as { id: string; sessionId: string };
  await first.transport.request("turn/start", { input: [{ type: "text", text: "Answer the person." }] });
  await vi.waitFor(() => expect(first.core().store.state.committedEvents.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 15_000 });
  await first.transport.close();
  const saved = { driverSessionId: thread.id, providerSessionId: thread.sessionId };
  /** The next run's start, or a relaunched Runner's of the same run, once Pi has got the given request. */
  const starting = async (request: string, of = "second") => {
    const run = open(of, saved);
    const opening = run.recover().then(result => result.recovered, () => false);
    await vi.waitFor(async () => expect(await read(requests)).toContain(`"${request}"`), { timeout: 20_000 });
    const started = [run.evidence().runnerPid!, Number((await read(starts)).trim().split("\n")[1])];
    pids.push(...started);
    return { ...run, opening, gone: () => vi.waitFor(() => expect(started.filter(alive)).toEqual([]), { timeout: 60_000, interval: 5 }) };
  };
  /** The conversation is as it was: the run after goes on in the same thread and has its turn. */
  const expectNextRunGoesOn = async () => {
    const next = open("third", saved);
    try {
      const reopened = await next.recover();
      expect(reopened.recovered, reopened.reason).toBe(true);
      expect(reopened.session!.ids().driverSessionId).toBe(thread.id);
    } finally { await next.transport.close().catch(() => undefined); }
    const called = (await read(calls)).split("\n");
    expect(called.filter(method => method === "thread/start")).toHaveLength(1);
    expect(called.filter(method => method === "turn/start")).toHaveLength(1);
  };
  return { starting, expectNextRunGoesOn, cleanup };
}

const attachOf = (core: DurablePrpControlPlane) => core.store.state.commands.filter(command => command.type === "run.attach");
const attachFailure = (core: DurablePrpControlPlane) => (attachOf(core)[0]!.result as { result?: { classification?: string } } | null)?.result?.classification;

startIt.concurrent.each(["initialize", "thread/resume", "thread/read"] as const)("a Stop ends a start in which Pi never answers %s", async request => {
  const conversation = await savedConversation({ never: request });
  try {
    const run = await conversation.starting(request);
    const at = performance.now();
    endStart(run.core());
    await run.transport.close();
    await run.gone();
    expect(performance.now() - at).toBeLessThan(ENDS_WITHIN_MS);
    // The start ended because of the stop, not by its own limit, and the Runner ended itself.
    expect(attachFailure(run.core())).toBe("provider_start_stopped");
    expect(run.evidence()).toMatchObject({ runnerExited: true, runnerExitCode: 0, runnerSignal: null });
    expect(await run.opening).toBe(false);
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

// A Runner that is relaunched for its run gets no run.attach: it opens the conversation again behind a barrier.
startIt.concurrent.each(["initialize", "thread/resume", "thread/read"] as const)("a Stop ends the start of a relaunched Runner in which Pi never answers %s", async request => {
  const conversation = await savedConversation({ never: request });
  try {
    const run = await conversation.starting(request, "first");
    const at = performance.now();
    endStart(run.core());
    await run.transport.close();
    await run.gone();
    expect(performance.now() - at).toBeLessThan(ENDS_WITHIN_MS);
    const commands = run.core().store.state.commands;
    expect(commands.filter(command => command.type === "run.attach")).toEqual([]);
    const opening = commands.find(command => command.type === "runner.drain" && command.payload.providerStartWaitMs !== undefined);
    expect(opening).toMatchObject({ status: "failed", result: { result: { classification: "provider_start_stopped" } } });
    expect(run.evidence()).toMatchObject({ runnerExited: true, runnerExitCode: 0, runnerSignal: null });
    expect(await run.opening).toBe(false);
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

startIt.concurrent("two Stops end the start once", async () => {
  const conversation = await savedConversation({ never: "thread/resume" });
  try {
    const run = await conversation.starting("thread/resume");
    for (const id of ["one", "two"]) endStart(run.core()), run.core().queueCommand("turn.stop", { reason: "a person's stop" }, `command_stop_${id}`, true);
    await vi.waitFor(() => expect(run.core().store.state.commands.filter(command => command.type === "turn.stop").map(command => command.status)).toEqual(["completed", "completed"]), { timeout: ENDS_WITHIN_MS });
    expect(endStart(run.core())).toBe(false);
    expect(attachOf(run.core()).map(command => command.status)).toEqual(["failed"]);
    await run.transport.close();
    await run.gone();
    expect(run.evidence()).toMatchObject({ runnerExitCode: 0, runnerSignal: null });
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

// Pi answers 1 s after the request. The stops arrive around that moment, one after it for certain.
startIt.concurrent.each([900, 960, 990, 1_000, 1_010, 1_040, 1_200])("a Stop %i ms after the request, about when Pi answers, leaves one outcome", async afterMs => {
  const conversation = await savedConversation({ resumeAfterMs: 1_000 });
  try {
    const run = await conversation.starting("thread/resume");
    await new Promise(resolve => setTimeout(resolve, afterMs));
    endStart(run.core());
    run.core().queueCommand("turn.stop", { reason: "a person's stop" }, "command_stop_race", true);
    await vi.waitFor(() => expect(run.core().getCommand("command_stop_race")?.status).toBe("completed"), { timeout: 5_000 });
    const [attach, ...others] = attachOf(run.core());
    expect(others).toEqual([]);
    expect(["completed", "failed"]).toContain(attach!.status);
    expect(attachFailure(run.core())).toBe(attach!.status === "failed" ? "provider_start_stopped" : undefined);
    await run.transport.close();
    await run.gone();
    expect(run.evidence()).toMatchObject({ runnerExitCode: 0, runnerSignal: null });
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

startIt.concurrent.each([["sent again", false], ["with one digit changed", true]] as const)("a controller's message %s during a start is no Stop, and is refused after it", async (_name, change) => {
  const conversation = await savedConversation({ resumeAfterMs: 3_000 });
  try {
    const run = await conversation.starting("thread/resume");
    run.line().again(change);
    // The start goes on to its end; then the Runner refuses the message, leaves that connection and signs in again.
    expect(await run.opening).toBe(true);
    expect(attachOf(run.core()).map(command => command.status)).toEqual(["completed"]);
    await vi.waitFor(() => expect(run.line().connections()).toBe(2), { timeout: 10_000 });
    await run.transport.close();
    await run.gone();
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);
