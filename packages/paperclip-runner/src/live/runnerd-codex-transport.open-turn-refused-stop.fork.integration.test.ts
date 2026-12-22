// Fork-only: the Runner could not carry out the stop of a turn a replaced Runner left open, and a later turn was started
// all the same. That old refusal must not answer for the later turn: not its interrupt, and not the watch after another loss.
import { mkdirSync, renameSync, rmdirSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "./runnerd-codex-transport.js";

const fixture = resolve(import.meta.dirname, "../../test/fixtures/fake-late-accounting-codex-app-server.mjs");
const RESTORED = "runner process restored its durable PRP session";

it.each(["is interrupted", "loses its Runner"])("does not answer with the old refusal when the next turn %s", async event => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-open-turn-refused-stop-"));
  const providerState = join(root, "provider.json"), runnerState = join(root, "runner", "codex-provider-state.json");
  const diagnostics: string[] = [], ends: string[] = [];
  let core!: DurablePrpControlPlane;
  const bundle = createRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: process.execPath, codexArgs: [fixture, providerState, "next-turn"],
    stateDirectory: root, runnerReconnectGraceMs: 10_000, onDiagnostic: message => { diagnostics.push(message); },
    prpIdentity: { runnerInstanceId: "runner-refused-stop", environmentLeaseId: "lease-refused-stop", runId: "run-refused-stop",
      normalizedSessionId: "session-refused-stop", turnId: "turn-refused-stop", itemId: "item-refused-stop" },
    controlPlaneRegistration: async registered => {
      core = registered;
      const queue = registered.queueCommand.bind(registered);
      registered.queueCommand = (type, payload, commandId, immediately) => {
        if (commandId?.startsWith("command_open_turn_stop_")) {
          // A directory in the place of its state file: the Runner cannot save, and refuses the stop.
          renameSync(runnerState, `${runnerState}.aside`);
          mkdirSync(runnerState);
          const settled = registered.onReadableStateChange(() => {
            if (registered.getCommand(commandId)?.status !== "failed") return;
            settled();
            rmdirSync(runnerState);
            renameSync(`${runnerState}.aside`, runnerState);
          });
        }
        return queue(type, payload, commandId, immediately);
      };
      await registered.start();
      return { connectUrl: registered.connectUrl, release: () => undefined };
    },
  });
  const { transport } = bundle;
  const start = () => transport.request("turn/start", { input: [{ type: "text", text: "Check the outcome." }] });
  const interrupt = (turn: number) => transport.request("turn/interrupt", { threadId: "late-accounting-thread", turnId: `late-turn-${turn}` });
  const restored = (times: number) => vi.waitFor(() => {
    expect(diagnostics.filter(message => message === RESTORED)).toHaveLength(times);
  }, { timeout: 20_000 });
  const questions = () => core.store.state.commands.filter(command => command.type === "session.snapshot");
  try {
    await transport.request("initialize", {});
    await transport.request("thread/start", { cwd: root });
    void (async () => {
      for await (const { method, params } of transport.notifications()) {
        const turn = params.turn as { id: string; status: string };
        if (method === "turn/completed") ends.push(`${turn.id} ${turn.status}`);
      }
    })().catch(() => undefined);
    await start();
    await restored(1);
    await expect(interrupt(1)).rejects.toThrow("explicit reconciliation");
    expect(core.store.state.commands.find(command => command.type === "turn.stop")).toMatchObject({ status: "failed" });
    await start();
    if (event === "loses its Runner") {
      const asked = questions().length;
      process.kill(bundle.evidence().runnerPid!, "SIGKILL");
      await restored(2);
      // The new Runner says that a provider runs this turn, and the transport goes on.
      await vi.waitFor(() => expect(questions().slice(asked).some(command => command.status === "completed")).toBe(true), { timeout: 20_000 });
    }
    await interrupt(2);
    await vi.waitFor(() => expect(ends).toContain("late-turn-2 interrupted"), { timeout: 20_000 });
    expect(JSON.parse(await readFile(providerState, "utf8")).turns["late-turn-2"]).toBe("interrupted");
  } finally {
    await transport.close().catch(() => undefined);
    const { runnerPid, providerPid } = bundle.evidence();
    for (const pid of [runnerPid, providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
