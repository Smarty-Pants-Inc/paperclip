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
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

const identity = (run: string) => ({ runnerInstanceId: "stop-runner", environmentLeaseId: "stop-lease", runId: `${run}-run`,
  normalizedSessionId: "stop-session", turnId: `${run}-turn`, itemId: `${run}-item` });
const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };

/** What a controller does first when it closes during a start. A controller without this message has nothing to call. */
const endStart = (core: DurablePrpControlPlane) => (core as { endRunningStart?(): boolean }).endRunningStart?.();

/** What the second start does, and with `later` every one after it; each such start writes the requests it gets into requests.log. */
type Second = { never: "initialize" | "thread/resume" | "thread/read" } | { resumeAfterMs: number; later?: true };

/**
 * Passes a connection on, and can send the controller's last message a second time, as it was or with one digit changed.
 * `together`: what the controller sends in one go arrives in one go.
 */
async function lineBetween(target: string, together = false) {
  const { hostname, port } = new URL(target);
  let last: Buffer | null = null, runner: Socket | null = null, connections = 0, deaf = false;
  const server = createServer(client => {
    connections += 1;
    runner = client;
    const controller = connect(Number(port), hostname);
    client.on("data", chunk => { if (!deaf) controller.write(chunk); });
    client.on("end", () => controller.end());
    let gathered: Buffer[] = [];
    controller.on("data", chunk => {
      last = chunk;
      if (!together) return void client.write(chunk);
      if (gathered.push(chunk) === 1) setTimeout(() => { client.write(Buffer.concat(gathered)); gathered = []; }, 50);
    });
    for (const [one, other] of [[client, controller], [controller, client]] as const) { one.on("close", () => other.destroy()); one.on("error", () => other.destroy()); }
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const address = server.address() as { port: number };
  return {
    url: target.replace(`:${port}`, `:${address.port}`),
    connections: () => connections,
    /** From now on nothing the Runner says arrives. */
    loseAnswers() { deaf = true; },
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
  await writeFile(command, `#!/bin/sh\necho $$ >> ${quoted(starts)}\nif [ "$(wc -l < ${quoted(starts)})" ${"later" in second ? "-ge" : "-eq"} 2 ]; then ${onSecond}\nelse exec ${fake()}\nfi\n`, { mode: 0o700 });
  const read = async (path: string) => readFile(path, "utf8").catch(() => "");
  const lines: Array<Awaited<ReturnType<typeof lineBetween>>> = [];
  const open = (run: string, session?: { driverSessionId: string; providerSessionId: string }, beforeSignIn?: (core: DurablePrpControlPlane) => void) => {
    let core: DurablePrpControlPlane | null = null;
    const bundle = createCapabilityRunnerdCodexTransport({
      provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command, codexArgs: [],
      piProxyPath: command, piRpcModel: "example/model", lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
      runnerReconnectGraceMs: 10_000, prpIdentity: identity(run), ...(session ? { resumeProviderSession: session } : {}),
      controlPlaneRegistration: async registered => {
        core = registered;
        await registered.start();
        beforeSignIn?.(registered);
        const line = await lineBetween(registered.connectUrl, beforeSignIn !== undefined);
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
  /** The next run's start, once Pi has got the given request. */
  const starting = async (request: string) => {
    const run = open("second", saved);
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
  /** The start is over in the Runner, its answer is lost, and that Runner is gone. The same run gets another one. */
  const answerLost = async (beforeSignIn: (core: DurablePrpControlPlane) => void) => {
    const run = await starting("thread/resume");
    run.line().loseAnswers();
    const [attach] = attachOf(run.core());
    await vi.waitFor(async () => expect(JSON.parse(await read(join(root, "runner", "runner-state.json"))).processedCommands[attach!.commandId].status).toBe("completed"), { timeout: 15_000 });
    for (const pid of pids) if (alive(pid)) process.kill(pid, "SIGKILL");
    await run.gone();
    await run.transport.close().catch(() => undefined);
    expect(attachOf(run.core()).map(command => command.status), "the controller never heard it").toEqual(["pending"]);
    const again = open("second", saved, beforeSignIn);
    const reopened = await again.recover().then(result => [result.recovered, result.reason ?? null], error => [false, String(error)]);
    pids.push(again.evidence().runnerPid!);
    return { ...again, reopened };
  };
  return { starting, answerLost, expectNextRunGoesOn, cleanup };
}

const attachOf = (core: DurablePrpControlPlane) => core.store.state.commands.filter(command => command.type === "run.attach");
const attachFailure = (core: DurablePrpControlPlane) => (attachOf(core)[0]!.result as { result?: { classification?: string } } | null)?.result?.classification;

it.concurrent.each(["initialize", "thread/resume", "thread/read"] as const)("a Stop ends a start in which Pi never answers %s", async request => {
  const conversation = await savedConversation({ never: request });
  try {
    const run = await conversation.starting(request);
    const at = performance.now();
    endStart(run.core());
    await run.transport.close();
    await run.gone();
    expect(performance.now() - at).toBeLessThan(3_000);
    // The start ended because of the stop, not by its own limit, and the Runner ended itself.
    expect(attachFailure(run.core())).toBe("provider_start_stopped");
    expect(run.evidence()).toMatchObject({ runnerExited: true, runnerExitCode: 0, runnerSignal: null });
    expect(await run.opening).toBe(false);
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

it.concurrent("two Stops end the start once", async () => {
  const conversation = await savedConversation({ never: "thread/resume" });
  try {
    const run = await conversation.starting("thread/resume");
    for (const id of ["one", "two"]) endStart(run.core()), run.core().queueCommand("turn.stop", { reason: "a person's stop" }, `command_stop_${id}`, true);
    await vi.waitFor(() => expect(run.core().store.state.commands.filter(command => command.type === "turn.stop").map(command => command.status)).toEqual(["completed", "completed"]), { timeout: 3_000 });
    expect(endStart(run.core())).toBe(false);
    expect(attachOf(run.core()).map(command => command.status)).toEqual(["failed"]);
    await run.transport.close();
    await run.gone();
    expect(run.evidence()).toMatchObject({ runnerExitCode: 0, runnerSignal: null });
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

// Pi answers 1 s after the request. The stops arrive around that moment, one after it for certain.
it.concurrent.each([900, 960, 990, 1_000, 1_010, 1_040, 1_200])("a Stop %i ms after the request, about when Pi answers, leaves one outcome", async afterMs => {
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

// The other Runner is sent the same command again, with the Stop right behind it. It answers from its records and starts
// nothing, so that Stop is over with the command. It must not end the start that the next command brings.
it.concurrent("a Stop for a start whose answer was lost ends no later start", async () => {
  const conversation = await savedConversation({ resumeAfterMs: 500, later: true });
  try {
    let asked: boolean | undefined;
    const run = await conversation.answerLost(core => { asked = endStart(core); });
    expect(asked, "the Stop is waiting for the Runner").toBe(true);
    expect(run.reopened).toEqual([true, null]);
    expect(run.core().store.state.commands.filter(command => JSON.stringify(command.result ?? null).includes("provider_start_stopped"))).toEqual([]);
    await run.transport.close();
    await vi.waitFor(() => expect(run.evidence()).toMatchObject({ runnerExitCode: 0, runnerSignal: null }), { timeout: 10_000 });
    await conversation.expectNextRunGoesOn();
  } finally { await conversation.cleanup(); }
}, 120_000);

it.concurrent.each([["sent again", false], ["with one digit changed", true]] as const)("a controller's message %s during a start is no Stop, and is refused after it", async (_name, change) => {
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
