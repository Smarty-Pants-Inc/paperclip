// Fork: a server takes over the second turn of a kept (warm) Runner while it works. It goes on after what the run's
// transcript holds, as it does for a first turn. Real Runner process, real PRP connection, scripted provider.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport, readRunnerdArtifactBinding } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

type Transport = ReturnType<typeof createCapabilityRunnerdCodexTransport>;

it.each([["everything", 40], ["half", 40], ["nothing", 40]] as const)(
  "delivers a later turn only from what the transcript holds: %s of %i pieces", async (held, count) => {
    const root = await mkdtemp(join(tmpdir(), "runnerd-later-turn-")), stateDirectory = join(root, "state");
    const gate = join(root, "write-now"), server = createServer();
    let authority: DurablePrpControlPlane | null = null, generation = 0;
    server.on("upgrade", (request, socket, head) => authority ? authority.handleUpgrade(request, socket, "/runner", head) : socket.destroy());
    await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
    const port = (server.address() as { port: number }).port;
    const identity = { runnerInstanceId: "runner-later", environmentLeaseId: "lease-later", runId: "run-first",
      normalizedSessionId: "session-later", turnId: "turn-first", itemId: "item-first" };
    const options = { runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, stateDirectory, prpIdentity: identity,
      codexArgs: fakeCodexArgs(root, "--durable-turn-ids", "--hold-turn", "--held-output", "--held-output-count", String(count), "--held-output-release-file", gate),
      environment: { ...process.env, PAPERCLIP_RUN_EVENT_COALESCE_MS: "0" }, lifecyclePolicy: { mode: "per_turn" as const, idleTimeoutMs: null },
      controlPlaneRegistration: async (core: DurablePrpControlPlane) => {
        authority = core;
        const current = ++generation;
        return { connectUrl: `ws://127.0.0.1:${port}/runner`, release: async () => { if (generation === current) authority = null; } };
      } };
    const pieces = (transport: Transport["transport"], into: string[], ends: string[] = []) => void (async () => {
      for await (const { method, params } of transport.notifications()) {
        if (method === "item/agentMessage/delta") into.push(String((params as { delta: string }).delta));
        if (method === "turn/completed") ends.push(method);
      }
    })().catch(error => { into.push(`fell: ${String(error)}`); });
    const first = createCapabilityRunnerdCodexTransport(options), text = (value: string) => ({ input: [{ type: "text", text: value }] });
    let second: Transport | undefined, next: Transport | undefined, runnerPid: number | null = null, providerPid: number | null = null;
    try {
      const { id: threadId } = (await first.transport.request("thread/start", { cwd: tmpdir() })).thread as { id: string };
      const before: string[] = [], ends: string[] = [];
      pieces(first.transport, before, ends);
      await writeFile(gate, "");
      const one = (await first.transport.request("turn/start", text("first"))).turn as { id: string };
      await vi.waitFor(() => expect(before).toHaveLength(count), { timeout: 20_000 });
      await first.transport.request("turn/interrupt", { threadId, turnId: one.id });
      await vi.waitFor(() => expect(ends).toHaveLength(1), { timeout: 20_000 });
      await first.transport.close();
      before.length = 0;
      await rm(gate);
      // The next message: its run is attached to the kept Runner, and its turn is at work when the server goes.
      const later = { ...identity, runId: "run-later", turnId: "turn-later", itemId: "item-later" };
      second = createCapabilityRunnerdCodexTransport({ ...options, prpIdentity: later });
      await second.transport.request("thread/read", {});
      pieces(second.transport, before);
      const two = (await second.transport.request("turn/start", text("second"))).turn as { id: string };
      ({ runnerPid, codexPid: providerPid } = second.evidence());
      await writeFile(gate, "");
      await vi.waitFor(() => expect(before).toHaveLength(count), { timeout: 20_000 });
      const { state } = (authority as unknown as DurablePrpControlPlane).store;
      expect(state.commands.filter(command => command.type === "run.attach")).toMatchObject([{ status: "completed" }]);
      const deltas = state.committedEvents.filter(event => event.eventType === "item.delta" && event.envelope.runId === later.runId);
      const applied = held === "nothing" ? null : deltas[held === "half" ? deltas.length - count / 2 - 1 : deltas.length - 1]!;
      const startedAt = second.transport.processInfo!().startedAt, noSpawn = vi.fn(() => { throw new Error("Duplicate Runner launch"); });
      await second.detachControllerForRestart();
      next = createCapabilityRunnerdCodexTransport({ ...options, prpIdentity: later, resumeActiveTurnId: two.id,
        runnerArtifact: readRunnerdArtifactBinding(options.runnerBinary), runnerStateDirectory: join(stateDirectory, "runner"),
        readRunnerState: async () => JSON.parse(await readFile(join(stateDirectory, "runner/runner-state.json"), "utf8")),
        prepareExternalRunnerState: async () => {}, archiveExternalRunnerState: async () => { throw new Error("Active authority must not rotate"); },
        applicationFrontier: async () => applied ? { sourceEventId: applied.sourceEventId, sourceSeq: applied.sourceSeq, committed: [] }
          : { sourceEventId: "", sourceSeq: 0, committed: [] },
        runnerProcessLauncher: noSpawn, adoptExistingRunner: { pid: runnerPid!, processGroupId: runnerPid, startedAt,
          isAlive: () => { try { process.kill(runnerPid!, 0); return true; } catch { return false; } },
          signal: (signal: NodeJS.Signals) => { try { process.kill(runnerPid!, signal); return true; } catch { return false; } } } });
      const read = await next.transport.request("thread/read", {});
      expect((read.thread as { turns: unknown[] }).turns).toMatchObject([{ id: two.id, status: "inProgress" }]);
      // The server reads nothing before it has saved the conversation.
      await new Promise(resolve => setTimeout(resolve, 200));
      const after: string[] = [], stopped: string[] = [];
      pieces(next.transport, after, stopped);
      await next.transport.request("turn/interrupt", { threadId, turnId: two.id });
      await vi.waitFor(() => expect(stopped, after.at(-1)).toHaveLength(1), { timeout: 20_000 });
      // The event the transcript holds last comes once more: the driver drops what is recorded of it.
      expect(after).toEqual(before.slice(held === "nothing" ? 0 : held === "half" ? count / 2 - 1 : count - 1));
      expect(noSpawn).not.toHaveBeenCalled();
    } finally {
      await next?.transport.close().catch(() => undefined);
      await second?.transport.close().catch(() => undefined);
      await first.transport.close().catch(() => undefined);
      for (const pid of [providerPid, runnerPid && -runnerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch { /* it has ended */ } }
      await (authority as DurablePrpControlPlane | null)?.stop();
      server.closeAllConnections();
      await new Promise<void>(done => server.close(() => done()));
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
