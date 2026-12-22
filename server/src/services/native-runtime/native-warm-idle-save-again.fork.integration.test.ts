// Fork: the save after an answer is tried again while its box is still warm. The server's own release, save, publication
// and close code runs on a directory that stands for the retained box; the provider's turn is a stand-in. Only the three
// waits before a further try, and the idle timeout, are held back and fired by the test.
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as macrotask } from "node:timers/promises";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import * as runnerPackage from "../../vendor/paperclip-runner/index.js";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { createSandboxExecution, createSharedSandboxDb, makeIdlePiSandbox, prepareWarmPiCustody } from "./native-warm-pi-custody.fork.test-support.js";

const IDLE_TIMEOUT_MS = 777_000;
const FIRST = 30_000, SECOND = 120_000, THIRD = 300_000;
/** A sandbox plug-in's failed transfer, as it reaches the server. */
const refused = (diagnostic: Record<string, unknown> = { httpStatus: 522 }) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
  message: "the transfer was refused", data: { schema: "paperclip/environment-sync-error/v1", diagnostic: { errorCode: "unknown", ...diagnostic } } });

describe("a failed save after an answer, on a box that is still warm", () => {
  let root = "";
  let held: Array<{ ms: number; fire: () => void }> = [];
  let count = 0;
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false");
    root = await mkdtemp(join(tmpdir(), "paperclip-idle-save-"));
    held = [];
    const start = globalThis.setTimeout;
    vi.spyOn(globalThis, "setTimeout").mockImplementation(((run: () => void, ms?: number, ...args: unknown[]) => {
      if (![IDLE_TIMEOUT_MS, FIRST, SECOND, THIRD].includes(ms ?? 0)) return start(run, ms, ...args);
      // A timer that never comes by itself; the test runs it.
      const timer = start(() => undefined, 2 ** 31 - 1);
      timer.unref();
      held.push({ ms: ms!, fire: run });
      return timer;
    }) as typeof setTimeout);
  });
  afterEach(async () => {
    registerRunStartHandover(null);
    await closeIdleWarmNativeSessionsForRestart();
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    await rm(root, { recursive: true, force: true });
  });

  async function warmBox() {
    const { packRoot, fakeRunnerBinary } = await prepareWarmPiCustody(root);
    const suffix = `idle-save-${++count}`, providerLeaseId = `box-${count}`;
    const turns = [1, 2].map(n => {
      const execution = createSandboxExecution(root, suffix, `run-${suffix}-${n}`);
      execution.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: IDLE_TIMEOUT_MS };
      return execution;
    }) as [NativeExecutionInput, NativeExecutionInput];
    let current = turns[0];
    const box = makeIdlePiSandbox({ runnerInstanceId: `runner-${suffix}`, normalizedSessionId: current.session.normalizedSessionId! }, () => current.binding.runId);
    // What the box answers to the next saves: a refusal of the reading command (the first thing a save asks for), a reading
    // without the provider's state, or a refusal of the archive; nothing listed means it works.
    const refusals: Array<{ at: "reading" | "provider state" | "archive"; error?: Error }> = [];
    let archives = 0;
    const read = box.execute.getMockImplementation()!, copy = box.syncOut.getMockImplementation()!;
    box.execute.mockImplementation(async input => {
      const script = input.args?.[1] ?? "";
      if (!script.includes("base64 <") || !script.includes("runner-state.json") || !["reading", "provider state"].includes(refusals[0]?.at ?? "")) return read(input);
      const { at, error } = refusals.shift()!;
      const answer = await read(input);
      if (at === "reading") throw error!;
      return { ...answer, stdout: answer.stdout.split("\n")[0] + "\n" };
    });
    box.syncOut.mockImplementation(async operations => {
      archives++;
      if (refusals[0]?.at === "archive") throw refusals.shift()!.error!;
      return copy(operations);
    });
    const session = { close: vi.fn(async () => undefined) };
    let duringTurn: () => Promise<void> = async () => undefined;
    vi.spyOn(runnerPackage, "executeNativeSession").mockImplementation((async (options: { input: NativeExecutionInput; onSession?: (value: unknown) => Promise<void> }) => {
      const { binding, session: { normalizedSessionId } } = options.input;
      const stateRoot = scopedRunnerdStateRoot(options.input);
      await mkdir(join(stateRoot, "control-plane"), { recursive: true });
      const identity = { ...binding, sessionId: normalizedSessionId, normalizedSessionId, runnerInstanceId: `runner-${suffix}`, environmentLeaseId: binding.executionWorkspaceId };
      await writeFile(join(stateRoot, "control-plane", "control-plane-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1", identity,
        commands: [{ status: "completed" }], committedEvents: [{ eventType: "run.terminal", envelope: identity }] }), "utf8");
      await options.onSession?.(session);
      await duringTurn();
      return { result: { summary: "done" }, terminal: { runTerminalState: "succeeded" }, turnId: `turn-${binding.runId}`, normalizedSessionId,
        providerSessionId: "provider-session-1", driverKind: "pi_rpc", driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    }) as never);
    const db = createSharedSandboxDb(turns.map((turn, index) => ({ id: `lease-${index + 1}`, companyId: turn.binding.companyId, heartbeatRunId: turn.binding.runId,
      provider: "paperclip-sandbox", providerLeaseId, metadata: {} })));
    const answer = async (n: 1 | 2, meanwhile?: () => Promise<void>) => {
      const execution = turns[n - 1]!, leaseId = `lease-${n}`;
      duringTurn = meanwhile ?? (async () => undefined);
      current = execution;
      db.setActiveTurn(execution, leaseId, n === 2 ? turns[0] : undefined);
      await executePaperclipNativeSession({ runnerInstanceId: `runner-${suffix}`, useRunnerd: true, runnerRemoteProviderPackPath: packRoot,
        runnerRemoteBinaryPath: fakeRunnerBinary, runnerIngressAuthorized: true, toolRefreshOnResume: true,
        runnerEnvironment: { PAPERCLIP_NATIVE_MCP_URL: "https://control.paperclip.test/mcp/gateways/gw_pi", PAPERCLIP_NATIVE_MCP_NAME: "paperclip",
          PAPERCLIP_NATIVE_MCP_TOKEN: "tok_pi_v1" },
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId: "env-pi-sandbox", remoteCwd: "/workspace", leaseId, reusableLeaseConfigured: true,
          sandboxLeaseAcquisition: { outcome: n === 1 ? "created" : "resumed", providerLeaseId }, runner: box as never },
        db: db.db, execution } as never);
    };
    /** The run whose settled turn the restorable copy holds. */
    const savedRun = async () => {
      try {
        const saved = JSON.parse(await readFile(join(scopedRunnerdStateRoot(turns[0]), "failover-backups", "current", "runner", "runner-state.json"), "utf8"));
        return saved.lifecycle === "suspended" ? saved.runId as string : null;
      } catch { return null; }
    };
    return { answer, refusals, savedRun, session, runs: turns.map(turn => turn.binding.runId), readings: () => [...box.idleReads], archives: () => archives };
  }
  const waits = () => held.filter(timer => timer.ms !== IDLE_TIMEOUT_MS);
  const waiting = (...expected: number[]) => vi.waitFor(() => expect(waits().map(timer => timer.ms)).toEqual(expected), { timeout: 8_000 });
  /** Lets work that a fired timer might have started reach the box. */
  const settle = async () => { for (let i = 0; i < 50; i++) await macrotask(); };

  it.each([
    ["the archive is refused once", { at: "archive", error: refused() }],
    ["the reading before the archive is refused once", { at: "reading", error: refused() }],
    ["one reading comes without the provider's state", { at: "provider state" }],
    ["one refusal asks for no more than the next wait", { at: "archive", error: refused({ httpStatus: 429, retryAfterMs: 30_000 }) }],
  ] as const)("%s: the next try saves the finished answer, and no message is needed", async (_name, refusal) => {
    const t = await warmBox();
    t.refusals.push(refusal);
    await t.answer(1);
    await waiting(FIRST);
    expect(await t.savedRun()).toBeNull();
    waits()[0]!.fire();
    await vi.waitFor(async () => expect(await t.savedRun()).toBe(t.runs[0]), { timeout: 8_000 });
    await settle();
    expect(waits()).toHaveLength(1);
    expect(t.session.close).not.toHaveBeenCalled();
  });

  it("a save that works at first is not tried again", async () => {
    const t = await warmBox();
    await t.answer(1);
    await vi.waitFor(async () => expect(await t.savedRun()).toBe(t.runs[0]), { timeout: 8_000 });
    await settle();
    expect(waits()).toEqual([]);
  });

  it("four refusals: three more tries, then quiet", async () => {
    const t = await warmBox();
    for (let i = 0; i < 4; i++) t.refusals.push({ at: "archive", error: refused() });
    await t.answer(1);
    await waiting(FIRST);
    waits()[0]!.fire();
    await waiting(FIRST, SECOND);
    waits()[1]!.fire();
    await waiting(FIRST, SECOND, THIRD);
    waits()[2]!.fire();
    await vi.waitFor(() => expect(t.refusals).toEqual([]), { timeout: 8_000 });
    await settle();
    expect(waits()).toHaveLength(3);
    expect(t.archives()).toBe(4);
    expect(await t.savedRun()).toBeNull();
  });

  it.each([
    ["at first", 0, 900_000, []],
    ["at the second try", 1, 200_000, [FIRST]],
  ] as const)("a refusal that asks for a longer wait than the next one ends the row, %s", async (_name, before, retryAfterMs, expected) => {
    const t = await warmBox();
    for (let i = 0; i < before; i++) t.refusals.push({ at: "archive", error: refused() });
    t.refusals.push({ at: "archive", error: refused({ httpStatus: 429, retryAfterMs }) });
    await t.answer(1);
    if (before) { await waiting(FIRST); waits()[0]!.fire(); }
    await vi.waitFor(() => expect(t.refusals).toEqual([]), { timeout: 8_000 });
    await settle();
    expect(waits().map(timer => timer.ms)).toEqual(expected);
  });

  it("a message during the wait: no save beside its turn, and the turn saves by itself", async () => {
    const t = await warmBox();
    t.refusals.push({ at: "archive", error: refused() });
    await t.answer(1);
    await waiting(FIRST);
    await t.answer(2, async () => {
      const before = t.readings().length;
      waits()[0]!.fire();
      await settle();
      expect(t.readings()).toHaveLength(before);
    });
    await vi.waitFor(async () => expect(await t.savedRun()).toBe(t.runs[1]), { timeout: 8_000 });
    const after = t.archives();
    waits()[0]!.fire();
    await settle();
    expect(t.archives()).toBe(after);
    expect(waits()).toHaveLength(1);
    expect(t.session.close).not.toHaveBeenCalled();
  });

  it.each(["the idle close", "a hand-over to a new server"])("%s during the wait: no late save after it", async how => {
    const t = await warmBox();
    t.refusals.push({ at: "archive", error: refused() });
    await t.answer(1);
    await waiting(FIRST);
    const before = t.readings().length;
    if (how === "the idle close") held.find(timer => timer.ms === IDLE_TIMEOUT_MS)!.fire();
    else {
      let changed: () => void = () => undefined;
      registerRunStartHandover({ isLeavingRunStarts: () => true, isActive: () => true, isYielding: () => true, dispatchGuards: null,
        subscribe: (listener: () => void) => { changed = listener; return () => undefined; } } as unknown as Parameters<typeof registerRunStartHandover>[0]);
      changed();
    }
    await vi.waitFor(() => expect(t.session.close).toHaveBeenCalledTimes(1), { timeout: 8_000 });
    waits()[0]!.fire();
    await settle();
    expect(t.readings()).toHaveLength(before);
    expect(waits()).toHaveLength(1);
  });
});
