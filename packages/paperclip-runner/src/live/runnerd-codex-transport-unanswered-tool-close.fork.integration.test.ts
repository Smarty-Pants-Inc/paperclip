import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { NativeSessionCloseUnrecoverableError } from "../contracts/native-session-backend.js";
import type { DurablePrpControlPlane, RunnerProcessResult } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Fork: a provider turn can end while a Paperclip tool call it made is still unanswered (a script inside the turn gives
 * up on the call and the turn goes on to finish). Nothing can use that answer any more, but the close waited its whole
 * preparation budget for it, never asked for the drain, and refused a Runner that had suspended cleanly. The next run on
 * that sandbox then failed with "the previous run's session on this sandbox could not be retired".
 * Real runnerd on a launcher-owned process, the Pi provider kind, the fake app server as the Pi proxy.
 */

type Reply = { success: boolean; contentItems: Array<{ type: string; text: string }> };
const answered: Reply = { success: true, contentItems: [{ type: "inputText", text: JSON.stringify({ status: "accepted" }) }] };
const never = () => new Promise<Reply>(() => undefined);
const tools = [{ name: "get_task_context", description: "Read the current task.", inputSchema: { type: "object", properties: {}, additionalProperties: true } }];
const sha = async (path: string) => createHash("sha256").update(await readFile(path)).digest("hex");
let sessions = 0;

/** The fake app server; with `calls` > 1 a shim ends the turn once that many tool calls are out, whatever their answers. */
async function writeProxy(root: string, calls: number, holdTurn: boolean) {
  const path = join(root, "pi-proxy");
  const args = [fakeCodex, ...fakeCodexArgs(root, "--durable-turn-ids", "--durable-tool-ids",
    ...(calls > 1 ? ["--tool-burst-count", String(calls)] : ["--emit-tool-call", ...(holdTurn ? ["--hold-turn"] : ["--finish-turn-with-pending-tool"])]))];
  await writeFile(path, calls === 1 ? `#!/bin/sh\nexec ${args.map(arg => `'${arg}'`).join(" ")}\n` : `#!${process.execPath}
const { spawn } = require("node:child_process");
const { createInterface } = require("node:readline");
const child = spawn(${JSON.stringify(args[0])}, ${JSON.stringify(args.slice(1))}, { stdio: ["pipe", "pipe", "inherit"] });
let seen = 0;
const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
createInterface({ input: child.stdout }).on("line", line => {
  process.stdout.write(line + "\\n");
  const { method, params } = JSON.parse(line);
  if (method !== "item/tool/call" || ++seen !== ${calls}) return;
  const { threadId, turnId } = params;
  send({ method: "item/completed", params: { threadId, turnId, item: { id: "message-1", type: "agentMessage", status: "completed", text: "Done." } } });
  send({ method: "turn/completed", params: { threadId, turnId, turn: { id: turnId, status: "completed", error: null } } });
});
process.stdin.pipe(child.stdin);
child.on("exit", code => process.exit(code ?? 1));
`, { mode: 0o700 });
  return path;
}

async function warmSession(input: { handler: (call: number) => Promise<Reply>; calls?: number; holdTurn?: boolean }) {
  const id = ++sessions;
  const root = await mkdtemp(join(tmpdir(), "runnerd-unanswered-tool-"));
  const sessionFile = join(root, "fake-codex-state.json");
  const server = createServer();
  let authority: DurablePrpControlPlane | null = null;
  server.on("upgrade", (request, socket, head) => authority ? authority.handleUpgrade(request, socket, "/runner", head) : socket.destroy());
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  const { port } = server.address() as { port: number };
  const children: ReturnType<typeof spawn>[] = [];
  const sealed: string[] = [];
  const runnerState = async () => JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")) as Record<string, unknown>;
  let handled = 0;
  const bundle = createCapabilityRunnerdCodexTransport({
    provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), piRpcModel: "example/model",
    piProxyPath: await writeProxy(root, input.calls ?? 1, input.holdTurn === true),
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 }, runnerReconnectGraceMs: 30_000, closeGraceMs: 6_000,
    prpIdentity: { runnerInstanceId: `runner-unanswered-${id}`, environmentLeaseId: `lease-unanswered-${id}`, runId: `run-unanswered-${id}`,
      normalizedSessionId: `session-unanswered-${id}`, turnId: `turn-unanswered-${id}`, itemId: `item-unanswered-${id}` },
    readRunnerState: runnerState,
    controlPlaneRegistration: async next => {
      authority = next;
      return { connectUrl: `ws://127.0.0.1:${port}/runner`, release: () => undefined, checkpoint: async () => { sealed.push(await sha(sessionFile)); } };
    },
    runnerProcessLauncher: spec => {
      const child = spawn(spec.command, [...spec.args], { cwd: spec.cwd, env: spec.environment as NodeJS.ProcessEnv, stdio: "ignore", detached: true });
      children.push(child);
      return { child, isExitConfirmed: () => child.exitCode !== null || child.signalCode !== null,
        completion: new Promise<RunnerProcessResult>((done, fail) => {
          child.once("error", fail);
          child.once("exit", (code, signal) => done({ code, signal, stdout: "", stderr: "" }));
        }) };
    },
  });
  bundle.transport.setServerRequestHandler(() => input.handler(++handled));
  const ended = (runId: string) => authority!.store.state.committedEvents.some(event => event.eventType === "turn.completed" && event.envelope.runId === runId);
  const turn = async (runId: string, handledCalls: number, finishes = true) => {
    await bundle.transport.request("turn/start", { input: [{ type: "text", text: "Work." }] });
    await vi.waitFor(() => { expect(handled).toBe(handledCalls); expect(ended(runId)).toBe(finishes); }, { timeout: 15_000, interval: 5 });
  };
  await bundle.transport.request("thread/start", { cwd: root, model: "example/model", dynamicTools: tools });
  return {
    runId: `run-unanswered-${id}`, core: () => authority!, turn, runnerState, sealed, handled: () => handled,
    sessionBytes: () => sha(sessionFile), runnerPid: () => children[0]!.pid!,
    attach: (runId: string) => (bundle.transport as unknown as { attachRun(next: { runId: string; turnId: string; itemId: string }): Promise<void> })
      .attachRun({ runId, turnId: `${runId}-turn`, itemId: `${runId}-item` }),
    close: () => bundle.transport.close("managed agent files changed").then(() => null, (error: unknown) => error),
    toolResults: () => authority!.store.state.commands.filter(command => command.type === "semantic_tool.result")
      .map(command => ({ status: command.status, isError: command.payload.isError, code: (command.payload.result as { error?: { code?: string } }).error?.code ?? null })),
    dispose: async () => {
      for (const child of children) for (const name of ["SIGCONT", "SIGKILL"] as const) try { process.kill(-child.pid!, name); } catch { /* already gone */ }
      await bundle.transport.close().catch(() => undefined);
      server.closeAllConnections();
      await new Promise<void>(done => server.close(() => done()));
      await rm(root, { recursive: true, force: true });
    },
  };
}

it.each([{ calls: 1 }, { calls: 4 }])("closes a finished turn that left $calls tool call(s) unanswered, with the outcome recorded as unknown", async ({ calls }) => {
  const session = await warmSession({ handler: never, calls });
  try {
    await session.turn(session.runId, calls);
    const before = await session.sessionBytes();
    expect(await session.close()).toBeNull();
    expect(session.toolResults()).toEqual(Array.from({ length: calls }, () => ({ status: "completed", isError: true, code: "semantic_tool_result_expired" })));
    expect(session.core().store.state.commands.filter(command => command.type === "runner.drain").map(command => command.status)).toContain("completed");
    expect(await session.runnerState()).toMatchObject({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null });
    // Never run again, and the provider's session file is the one that was sealed.
    expect(session.handled()).toBe(calls);
    expect(session.sealed).toEqual([before]);
    expect(await session.sessionBytes()).toBe(before);
  } finally { await session.dispose(); }
}, 60_000);

it("records the real answer when it comes while the close still waits for it", async () => {
  let answer!: (reply: Reply) => void;
  const session = await warmSession({ handler: () => new Promise<Reply>(resolve => { answer = resolve; }) });
  try {
    await session.turn(session.runId, 1);
    setTimeout(() => answer(answered), 300);
    expect(await session.close()).toBeNull();
    expect(session.toolResults()).toEqual([{ status: "completed", isError: false, code: null }]);
  } finally { await session.dispose(); }
}, 60_000);

it("closes when the unanswered call fails right after the close recorded it", async () => {
  let fail!: (error: Error) => void;
  const session = await warmSession({ handler: () => new Promise<Reply>((_, reject) => { fail = reject; }) });
  let failed = false;
  const poll = setInterval(() => { if (!failed && session.toolResults().length > 0) { failed = true; fail(new Error("too late")); } }, 1);
  try {
    await session.turn(session.runId, 1);
    expect(await session.close()).toBeNull();
    expect(failed).toBe(true);
    expect(session.toolResults()).toEqual([{ status: "completed", isError: true, code: "semantic_tool_result_expired" }]);
  } finally { clearInterval(poll); await session.dispose(); }
}, 60_000);

it.each([{ late: "never" }, { late: "answers" }, { late: "fails" }])("does not hold the next run on the same warm Runner to the earlier run's unanswered call (late: $late)", async ({ late }) => {
  let answer!: (reply: Reply) => void;
  let fail!: (error: Error) => void;
  const session = await warmSession({ handler: call => call === 1
    ? new Promise<Reply>((resolve, reject) => { answer = resolve; fail = reject; }) : Promise.resolve(answered) });
  try {
    await session.turn(session.runId, 1);
    const next = `${session.runId}-next`;
    await session.attach(next);
    await session.turn(next, 2);
    await vi.waitFor(() => expect(session.toolResults()).toEqual([{ status: "completed", isError: false, code: null }]), { timeout: 5_000 });
    if (late === "answers") answer(answered);
    if (late === "fails") fail(new Error("too late"));
    if (late !== "never") await new Promise(done => setTimeout(done, 100));
    expect(session.core().activeRunnerConnectionCount()).toBe(1);
    const startedAt = Date.now();
    expect(await session.close()).toBeNull();
    // Nothing is owed, so nothing is waited for; the earlier run's answer never enters this run's journal.
    expect(Date.now() - startedAt).toBeLessThan(1_500);
    expect(session.toolResults()).toEqual([{ status: "completed", isError: false, code: null }]);
  } finally { await session.dispose(); }
}, 60_000);

it("never records an outcome for a call whose turn is still open: a Stop in the middle of a turn is refused and says why", async () => {
  const session = await warmSession({ handler: never, holdTurn: true });
  try {
    await session.turn(session.runId, 1, false);
    const refusal = await session.close();
    expect(refusal).toBeInstanceOf(NativeSessionCloseUnrecoverableError);
    expect(session.toolResults()).toEqual([]);
    expect((refusal as NativeSessionCloseUnrecoverableError).semanticToolsSettled).toBe(false);
    expect((refusal as NativeSessionCloseUnrecoverableError).missingProof).toMatch(/^(suspended|tool_results_settled)$/);
  } finally { await session.dispose(); }
}, 60_000);

it("still refuses a Runner that is stuck, and names the missing proof", async () => {
  const session = await warmSession({ handler: async () => answered });
  try {
    await session.turn(session.runId, 1);
    await vi.waitFor(() => expect(session.toolResults()).toEqual([{ status: "completed", isError: false, code: null }]), { timeout: 5_000 });
    process.kill(session.runnerPid(), "SIGSTOP");
    expect(execFileSync("ps", ["-o", "stat=", "-p", String(session.runnerPid())], { encoding: "utf8" })).toMatch(/^T/);
    expect(await session.close()).toMatchObject({ code: "native_session_close_unrecoverable", missingProof: "suspended",
      message: "provider_transport_failed: runner did not durably suspend before checkpoint" });
  } finally { await session.dispose(); }
}, 60_000);
