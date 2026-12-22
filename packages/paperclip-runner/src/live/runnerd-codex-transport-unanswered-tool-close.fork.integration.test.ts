import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, readFileSync, renameSync, rmdirSync } from "node:fs";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { expect, it, vi } from "vitest";
import { NativeSessionCloseUnrecoverableError } from "../contracts/native-session-backend.js";
import { DurablePrpControlPlane, type RunnerProcessResult } from "../control-plane/durable-prp-control-plane.js";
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

type Options = NonNullable<Parameters<typeof createCapabilityRunnerdCodexTransport>[0]>;

async function warmSession(input: { handler: (call: number) => Promise<Reply>; calls?: number; holdTurn?: boolean; closeGraceMs?: number }) {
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
  const traceFile = join(root, "provider-trace.ndjson");
  const options: Options = {
    environment: { ...process.env, PAPERCLIP_PROVIDER_TRACE_PATH: traceFile },
    provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), piRpcModel: "example/model",
    piProxyPath: await writeProxy(root, input.calls ?? 1, input.holdTurn === true),
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 }, runnerReconnectGraceMs: 30_000, closeGraceMs: input.closeGraceMs ?? 10_000,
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
  };
  let bundle = createCapabilityRunnerdCodexTransport(options);
  bundle.transport.setServerRequestHandler(() => input.handler(++handled));
  const ended = (runId: string) => authority!.store.state.committedEvents.some(event => event.eventType === "turn.completed" && event.envelope.runId === runId);
  const turn = async (runId: string, handledCalls: number, finishes = true) => {
    await bundle.transport.request("turn/start", { input: [{ type: "text", text: "Work." }] });
    await vi.waitFor(() => { expect(handled).toBe(handledCalls); expect(ended(runId)).toBe(finishes); }, { timeout: 15_000, interval: 5 });
  };
  const opened = (await bundle.transport.request("thread/start", { cwd: root, model: "example/model", dynamicTools: tools })).thread as { id: string; sessionId: string };
  return {
    runId: `run-unanswered-${id}`, core: () => authority!, stateFile: join(root, "control-plane", "control-plane-state.json"), traceFile, turn, runnerState, sealed, handled: () => handled,
    sessionBytes: () => sha(sessionFile), runnerPid: () => children[0]!.pid!,
    runnerEnded: () => children[0]!.exitCode !== null || children[0]!.signalCode !== null,
    /** What a new controller finds in the saved journal. It refuses a file that is not valid. */
    reloadedCommands: () => new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), identity: authority!.store.state.identity,
      expectedRunnerVersion: "0.0.0", expectedRunnerDigest: `sha256:${"0".repeat(64)}` }).store.state.commands.map(({ type, status }) => ({ type, status })),
    attach: (runId: string) => (bundle.transport as unknown as { attachRun(next: { runId: string; turnId: string; itemId: string }): Promise<void> })
      .attachRun({ runId, turnId: `${runId}-turn`, itemId: `${runId}-item` }),
    /** The controller goes away; a new one adopts the same Runner and looks up the receipts of the earlier one's calls. */
    restart: async (recoverSemanticToolInput: NonNullable<Options["recoverSemanticToolInput"]>) => {
      const { startedAt } = bundle.transport.processInfo!();
      const pid = children[0]!.pid!;
      await bundle.detachControllerForRestart();
      bundle = createCapabilityRunnerdCodexTransport({
        ...options, recoverSemanticToolInput, resumeDynamicTools: tools,
        resumeProviderSession: { driverSessionId: opened.id, providerSessionId: opened.sessionId },
        runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
        adoptExistingRunner: { pid, processGroupId: pid, startedAt, signal: () => true,
          isAlive: () => children[0]!.exitCode === null && children[0]!.signalCode === null },
      });
      bundle.transport.setServerRequestHandler(() => input.handler(++handled));
      await bundle.transport.request("thread/read", {});
    },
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
    // The callback has no timer or I/O after its handler, so one turn of the event loop ends it; the count proves it.
    await new Promise(done => setImmediate(done));
    const beforeClose = { ...session.core().semanticToolSettlementDiagnostics(), settled: session.core().semanticToolResultsSettled(),
      connections: session.core().activeRunnerConnectionCount() };
    expect(await session.close()).toBeNull();
    // The new run owes nothing when its close starts, whether the earlier run's callback still runs or has just ended.
    expect(beforeClose).toMatchObject({ settled: true, callbacksRunning: 0, earlierRunCallbacksRunning: late === "never" ? 1 : 0,
      persistenceFailed: false, failures: [], connections: 1 });
    // The earlier run's answer never enters this run's journal, and the drain follows this run's own result.
    expect(session.toolResults()).toEqual([{ status: "completed", isError: false, code: null }]);
    const order = session.core().store.state.commands.map(command => command.type).filter(type => ["semantic_tool.result", "runner.drain", "runner.suspend"].includes(type));
    expect([...new Set(order)]).toEqual(["semantic_tool.result", "runner.drain", "runner.suspend"]);
  } finally { await session.dispose(); }
}, 60_000);

it("keeps the real result of an earlier controller's call when the close starts while its receipt is still looked up", async () => {
  // 12 s of grace: an unanswered call is given up 7 s into the close, and the preparation ends at 9.5 s.
  const session = await warmSession({ handler: never, closeGraceMs: 12_000 });
  let found!: (outcome: { result: unknown }) => void;
  const lookups: Array<string | undefined> = [];
  try {
    await session.turn(session.runId, 1);
    await session.restart(call => { lookups.push(call.admission); return new Promise(resolve => { found = resolve; }); });
    await vi.waitFor(() => expect(lookups).toEqual(["earlier_controller"]), { timeout: 5_000 });
    const closing = session.close();
    await new Promise(done => setTimeout(done, 8_000));
    const whileLookedUp = session.toolResults();
    found({ result: { status: "accepted" } });
    expect(await closing).toBeNull();
    expect(whileLookedUp).toEqual([]);
    expect(session.toolResults()).toEqual([{ status: "completed", isError: false, code: null }]);
    expect(session.handled()).toBe(1);
    expect(await session.runnerState()).toMatchObject({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null });
  } finally { await session.dispose(); }
}, 60_000);

it("goes on to suspend and refuse when the journal has no room for every unanswered call", async () => {
  const session = await warmSession({ handler: never, calls: 4 });
  try {
    await session.turn(session.runId, 4);
    // Fill the journal up to one free slot with drains that the Runner acknowledged, which it never evicts. The first write
    // takes that slot, the second takes the place of the one evictable command (session.open), and the third finds no room.
    const core = session.core();
    while (core.store.state.commands.length < 499) {
      const { commandId } = core.queueCommand("runner.drain", {}, undefined, true);
      await vi.waitFor(() => expect(core.commandOutcome(commandId)?.status).toBe("completed"), { timeout: 10_000, interval: 1 });
    }
    const before = await session.sessionBytes();
    const refusal = await session.close();
    expect(refusal).toMatchObject({ code: "native_session_close_unrecoverable", semanticToolsSettled: false, missingProof: "tool_results_settled",
      settlement: { runnerSuspended: true, semanticTools: { persistenceFailed: true, callbacksRunning: 2,
        failures: [{ stage: "persist_result", code: "command_journal_full", operationId: "get_task_context" }] } } });
    expect(session.toolResults()).toEqual(Array.from({ length: 2 }, () => ({ status: "completed", isError: true, code: "semantic_tool_result_expired" })));
    expect(session.reloadedCommands().slice(-3)).toEqual([{ type: "semantic_tool.result", status: "completed" },
      { type: "semantic_tool.result", status: "completed" }, { type: "runner.suspend", status: "completed" }]);
    // The rest of the close still ran: the Runner suspended, and its unsettled state and session file were sealed.
    expect(await session.runnerState()).toMatchObject({ lifecycle: "suspended" });
    expect(session.sealed).toEqual([before]);
    expect(session.handled()).toBe(4);
  } finally { await session.dispose(); }
}, 120_000);

it.each([
  { fault: "the new file cannot be made", block: (file: string) => renameSync(dirname(file), `${dirname(file)}.away`),
    clear: (file: string) => renameSync(`${dirname(file)}.away`, dirname(file)) },
  { fault: "the new file cannot take the old one's place", block: (file: string) => { renameSync(file, `${file}.away`); mkdirSync(file); },
    clear: (file: string) => { rmdirSync(file); renameSync(`${file}.away`, file); } },
])("suspends, seals and refuses after a write that failed for a moment at close ($fault)", async ({ block, clear }) => {
  const session = await warmSession({ handler: never, calls: 4 });
  const file = session.stateFile;
  let blocked = false;
  const unblock = () => { if (blocked) { blocked = false; clear(file); } };
  const settlement = () => session.core().semanticToolSettlementDiagnostics() as { persistenceFailed: boolean };
  // The close gives the calls up 5 s after its start. The fault ends as soon as a write has failed, or at 6 s when none was tried.
  const poll = setInterval(() => { if (settlement().persistenceFailed) unblock(); }, 1);
  const limit = setTimeout(unblock, 6_000);
  try {
    await session.turn(session.runId, 4);
    const before = await session.sessionBytes();
    const saved = session.reloadedCommands();
    block(file);
    blocked = true;
    const refusal = await session.close();
    // The failed result is in neither the journal nor its file, and the later commands of the close are in both.
    expect(refusal).toMatchObject({ code: "native_session_close_unrecoverable", semanticToolsSettled: false, missingProof: "tool_results_settled",
      settlement: { runnerSuspended: true, semanticTools: { persistenceFailed: true, callbacksRunning: 4,
        failures: [{ stage: "persist_result", operationId: "get_task_context" }] } } });
    expect(session.reloadedCommands()).toEqual([...saved, { type: "runner.suspend", status: "completed" }]);
    expect(session.toolResults()).toEqual([]);
    // The Runner suspended, its unsettled state was sealed, and both trace files end with their closing record.
    expect(await session.runnerState()).toMatchObject({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null });
    expect(session.sealed).toEqual([before]);
    expect(await session.sessionBytes()).toBe(before);
    for (const trace of [session.traceFile, `${session.traceFile}.rehydration`]) {
      expect(JSON.parse(readFileSync(trace, "utf8").trimEnd().split("\n").at(-1)!)).toMatchObject({ kind: "trace_status", status: "complete" });
    }
    expect(session.handled()).toBe(4);
  } finally { clearInterval(poll); clearTimeout(limit); unblock(); await session.dispose(); }
}, 60_000);

it.each([
  // The new file is in place, but the directory entry cannot be synced: nobody knows which file a crash would leave.
  { fault: "it is unknown which file is saved", clearsAfterFailure: true, saved: [{ type: "semantic_tool.result", status: "pending" }],
    block: (file: string) => chmodSync(dirname(file), 0o300), clear: (file: string) => chmodSync(dirname(file), 0o700) },
  { fault: "no write works until the close is over", clearsAfterFailure: false, saved: [],
    block: (file: string) => chmodSync(dirname(file), 0o500), clear: (file: string) => chmodSync(dirname(file), 0o700) },
])("stops the Runner, finishes the trace and seals nothing when the suspend cannot be journaled ($fault)", async ({ clearsAfterFailure, saved, block, clear }) => {
  const session = await warmSession({ handler: never, calls: 4 });
  const file = session.stateFile;
  const settlement = () => session.core().semanticToolSettlementDiagnostics() as { persistenceFailed: boolean };
  const poll = setInterval(() => { if (clearsAfterFailure && settlement().persistenceFailed) clear(file); }, 1);
  try {
    await session.turn(session.runId, 4);
    const before = await session.sessionBytes();
    const journal = session.reloadedCommands();
    block(file);
    const refusal = await session.close();
    clear(file);
    expect(refusal).toMatchObject({ code: "native_session_close_unrecoverable", semanticToolsSettled: false, missingProof: "suspended",
      settlement: { runnerSuspended: false, runnerRetained: false, semanticTools: { persistenceFailed: true, callbacksRunning: 4 } } });
    // The Runner is stopped, and nothing new is sealed: the last good checkpoint stays.
    expect(session.runnerEnded()).toBe(true);
    expect(session.sealed).toEqual([]);
    expect(await session.sessionBytes()).toBe(before);
    // This controller closes its own trace file. The Runner's has no closing record, so the trace never passes as complete.
    const lastRecord = (trace: string) => (JSON.parse(readFileSync(trace, "utf8").trimEnd().split("\n").at(-1)!) as { kind: string }).kind;
    expect(lastRecord(`${session.traceFile}.rehydration`)).toBe("trace_status");
    expect(lastRecord(session.traceFile)).not.toBe("trace_status");
    // A new controller can load the journal, and it holds no outcome as delivered.
    expect(session.reloadedCommands()).toEqual([...journal, ...saved]);
    expect(session.handled()).toBe(4);
  } finally { clearInterval(poll); clear(file); await session.dispose(); }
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
