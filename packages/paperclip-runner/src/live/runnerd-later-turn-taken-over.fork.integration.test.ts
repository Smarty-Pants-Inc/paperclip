// Fork: a server takes over the second turn of a kept (warm) Runner while it works. It goes on after what the run's
// transcript holds, as it does for a first turn. Real Runner process, real PRP connection, scripted provider.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpCheckpoint, DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport, readRunnerdArtifactBinding } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

type Transport = ReturnType<typeof createCapabilityRunnerdCodexTransport>;

it.each([["everything", 40], ["everything", 3_000], ["half", 40], ["nothing", 40]] as const)(
  "delivers a later turn only from what the transcript holds: %s of %i pieces", async (held, count) => {
    const root = await mkdtemp(join(tmpdir(), "runnerd-later-turn-")), firstRoot = join(root, "first"), nextRoot = join(root, "next");
    const gate = join(root, "write-now"), server = createServer();
    let authority: DurablePrpControlPlane | null = null, checkpoint: DurablePrpCheckpoint | undefined, generation = 0;
    const seen = new WeakSet<DurablePrpControlPlane>();
    server.on("upgrade", (request, socket, head) => authority ? authority.handleUpgrade(request, socket, "/runner", head) : socket.destroy());
    await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
    const port = (server.address() as { port: number }).port;
    const identity = { runnerInstanceId: "runner-later", environmentLeaseId: "lease-later", runId: "run-first",
      normalizedSessionId: "session-later", turnId: "turn-first", itemId: "item-first" };
    const options = { runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, stateDirectory: firstRoot, prpIdentity: identity,
      codexArgs: fakeCodexArgs(root, "--hold-turn", "--held-output", "--held-output-count", String(count), "--held-output-release-file", gate),
      environment: { ...process.env, PAPERCLIP_RUN_EVENT_COALESCE_MS: "0" }, lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
      controlPlaneRegistration: async (core: DurablePrpControlPlane) => {
        if (!seen.has(core)) { core.setCheckpointPersistence(async value => { checkpoint = value; }); seen.add(core); }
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
    const first = createCapabilityRunnerdCodexTransport(options);
    let next: Transport | undefined, runnerPid: number | null = null, providerPid: number | null = null;
    try {
      const opened = (await first.transport.request("thread/start", { cwd: tmpdir() })).thread as { id: string; sessionId: string };
      ({ runnerPid, codexPid: providerPid } = first.evidence());
      const before: string[] = [], ends: string[] = [];
      pieces(first.transport, before, ends);
      // The first turn ends at once. The Runner stays, and the second run is attached to it.
      await writeFile(gate, "");
      const one = (await first.transport.request("turn/start", { input: [{ type: "text", text: "first" }] })).turn as { id: string };
      await first.transport.request("turn/interrupt", { threadId: opened.id, turnId: one.id });
      await vi.waitFor(() => expect(ends).toHaveLength(1), { timeout: 20_000 });
      before.length = 0;
      await rm(gate);
      await first.transport.attachRun!({ runId: "run-second", turnId: `turn_${randomUUID()}`, itemId: `item_${randomUUID()}` });
      const two = (await first.transport.request("turn/start", { input: [{ type: "text", text: "second" }] })).turn as { id: string };
      await writeFile(gate, "");
      await vi.waitFor(() => expect(before).toHaveLength(count), { timeout: 20_000 });
      const core = authority as unknown as DurablePrpControlPlane, saved = { ...core.store.state.identity };
      const deltas = core.store.state.committedEvents.filter(event => event.eventType === "item.delta" && event.envelope.runId === "run-second");
      expect(deltas).toHaveLength(count);
      const applied = held === "nothing" ? null : deltas[held === "half" ? count / 2 - 1 : count - 1]!;
      await core.flushCheckpoint();
      await first.detachControllerForRestart();
      checkpoint!.restoreSessionDirectory(nextRoot);
      const startedAt = first.transport.processInfo!().startedAt, noSpawn = vi.fn(() => { throw new Error("Duplicate Runner launch"); });
      next = createCapabilityRunnerdCodexTransport({ ...options, stateDirectory: nextRoot, prpIdentity: saved,
        resumeProviderSession: { driverSessionId: opened.id, providerSessionId: opened.sessionId }, resumeActiveTurnId: two.id,
        runnerArtifact: readRunnerdArtifactBinding(options.runnerBinary), runnerStateDirectory: join(firstRoot, "runner"),
        readRunnerState: async () => JSON.parse(await readFile(join(firstRoot, "runner/runner-state.json"), "utf8")),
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
      await next.transport.request("turn/interrupt", { threadId: opened.id, turnId: two.id });
      await vi.waitFor(() => expect(stopped, after.at(-1)).toHaveLength(1), { timeout: 20_000 });
      // The event the transcript holds last comes once more: the driver drops what is recorded of it.
      const from = held === "nothing" ? 0 : held === "half" ? count / 2 - 1 : count - 1;
      expect(after).toEqual(before.slice(from));
      expect(noSpawn).not.toHaveBeenCalled();
    } finally {
      await next?.transport.close().catch(() => undefined);
      await first.transport.close().catch(() => undefined);
      for (const pid of [providerPid, runnerPid && -runnerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch { /* it has ended */ } }
      await (authority as DurablePrpControlPlane | null)?.stop();
      server.closeAllConnections();
      await new Promise<void>(done => server.close(() => done()));
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
