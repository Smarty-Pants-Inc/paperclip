// Fork-only: a controller that restarts can meet a Runner whose replaced
// predecessor left the run's turn open: the Runner names the turn as active
// and has no provider for it. The controller that adopts it must end that turn.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, it, vi } from "vitest";
import { createRunnerdNativeSessionBackend } from "../backends/codex-native-backend.js";
import type { NativeExecutionInputV1 } from "../contracts/native-execution.js";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { executeNativeSession } from "../native-session-runtime.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "./runnerd-codex-transport.js";

const fixture = resolve(import.meta.dirname, "../../test/fixtures/fake-late-accounting-codex-app-server.mjs");
const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };

it.each([
  ["codex", "result"], ["codex", "no-result"], ["pi_rpc", "result"], ["pi_rpc", "no-result"],
] as const)("ends the open %s turn of an adopted Runner (%s)", async (provider, firstTurn) => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-adopted-open-turn-"));
  const identity = { runnerInstanceId: "runner-adopted-open", environmentLeaseId: "lease-adopted-open", runId: "run-adopted-open",
    normalizedSessionId: "session-adopted-open", turnId: "turn-adopted-open", itemId: "item-adopted-open" };
  const session = { runId: identity.runId, sessionId: identity.normalizedSessionId, companyId: "company-adopted-open", issueId: "issue-adopted-open", agentId: "agent-adopted-open" };
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1",
    binding: { runId: session.runId, companyId: session.companyId, issueId: session.issueId, agentId: session.agentId, executionWorkspaceId: "workspace-adopted-open" },
    session: { normalizedSessionId: session.sessionId, driverKind: provider === "codex" ? "codex_app_server" : "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    task: { identifier: "TEST-1", title: "Finish checks", description: null, prompt: "Finish the request.", workMode: "standard" },
    workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
    provider: provider === "codex" ? { kind: "codex", model: null } : { kind: "pi_rpc", model: "fixture/no-model" },
    completionContract: { id: "contract-adopted-open", sha256: "digest", schemaVersion: "paperclip.completion-contract.v1", contract: {
      revision: "1", objective: "Finish checks", criteria: [{ id: "checks", requirement: "Check the outcome" }],
    } },
    interactionResponses: [], credentialBindings: [],
  };
  // The Runner starts a Pi proxy by its path alone.
  const providerState = join(root, "provider.json"), piProxyPath = join(root, "pi-proxy");
  if (provider === "pi_rpc") {
    const command = [process.execPath, fixture, providerState, firstTurn].map(part => `'${part.replaceAll("'", "'\\''")}'`).join(" ");
    await writeFile(piProxyPath, `#!/bin/sh\nexec ${command}\n`, { mode: 0o700 });
  }
  // The Runner reconnects to one address, whichever controller answers there.
  let authority: DurablePrpControlPlane | null = null;
  const server = createServer();
  server.on("upgrade", (request, socket, head) => {
    if (authority) authority.handleUpgrade(request, socket, "/runner", head);
    else socket.destroy();
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const connectUrl = `ws://127.0.0.1:${(server.address() as AddressInfo).port}/runner`;
  const diagnostics: string[] = [];
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: process.execPath, codexArgs: [fixture, providerState, firstTurn],
    ...(provider === "pi_rpc" ? { provider, piProxyPath } : {}),
    stateDirectory: root, prpIdentity: identity, runnerReconnectGraceMs: 10_000,
    onDiagnostic: (message: string) => { diagnostics.push(message); },
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      authority = next;
      return { connectUrl, release: () => { if (authority === next) authority = null; } };
    },
  };
  const durable: PrpEvent[] = [];
  const first = createRunnerdCodexTransport({ ...options, replacedRunnerTurnQuietMs: 600_000 });
  let second: ReturnType<typeof createRunnerdCodexTransport> | undefined;
  let runnerPid = 0;
  try {
    // The first controller is lost while the replacement stands ready with the open turn.
    const opened = await createRunnerdNativeSessionBackend(execution, { runnerInstanceId: identity.runnerInstanceId, transportFactory: () => first.transport })
      .openSession({ identity: session, workingDirectory: root });
    void (async () => { for await (const event of opened.events()) durable.push(event); })().catch(() => undefined);
    await opened.startTurn({ message: { role: "user", text: execution.task.prompt } });
    await vi.waitFor(() => {
      expect(diagnostics).toContain("runner process restored its durable PRP session");
      expect(durable.some(event => event.payload.text === "Answer of late-turn-1.")).toBe(true);
    }, { timeout: 20_000 });
    const persisted = await opened.snapshot();
    expect(persisted.activeTurnId).toBe("late-turn-1");
    const runner = first.transport.processInfo!();
    runnerPid = runner.pid!;
    await first.detachControllerForRestart();
    const recorded = durable.filter(event => event.sourceSeq <= Number(persisted.cursor));
    second = createRunnerdCodexTransport({ ...options, replacedRunnerTurnQuietMs: 300, resumeDynamicTools: [], resumeActiveTurnId: persisted.activeTurnId,
      adoptExistingRunner: { pid: runnerPid, processGroupId: runner.processGroupId, startedAt: runner.startedAt!, isAlive: () => alive(runnerPid) } });
    const events = [...recorded];
    const completed = await executeNativeSession({
      input: execution, persistedSession: persisted, resumeInterruptedTurn: true, timeoutMs: 25_000,
      backend: createRunnerdNativeSessionBackend(execution, { runnerInstanceId: identity.runnerInstanceId, transportFactory: () => second!.transport }),
      runnerInstanceId: identity.runnerInstanceId, controlPlaneInstanceId: "controller-adopted-open",
      controlPlane: {
        async openRun() {}, async checkpointSession() {}, async completeRun() {},
        async appendEvent(event) {
          if (!("sourceSeq" in event)) throw new Error("Expected a durable PRP event");
          events.push(event);
          return { cursor: events.length, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" };
        },
        async replayEvents(request) {
          const source = events.filter(event => event.sourceInstanceId === request.sourceInstanceId);
          return { events: source.filter(event => event.sourceSeq > request.afterSourceSeq), highestContiguousSourceSeq: source.at(-1)?.sourceSeq ?? 0 };
        },
      },
    });
    const turn = firstTurn === "result" ? "late-turn-1" : "late-turn-2";
    expect(completed).toMatchObject({ turnId: turn, result: { summary: `Result of ${turn}.` }, terminal: { runTerminalState: "succeeded" } });
    // A turn that has its result is not run again; one without continues in the same conversation.
    expect(JSON.parse(await readFile(providerState, "utf8"))).toMatchObject(firstTurn === "result"
      ? { processes: 1, resumed: [], turns: { "late-turn-1": "completed" } }
      : { processes: 2, resumed: ["late-accounting-thread"], turns: { "late-turn-1": "completed", "late-turn-2": "completed" } });
    expect(events.filter(event => event.payload.text === "Answer of late-turn-1.")).toHaveLength(1);
  } finally {
    await second?.transport.close().catch(() => undefined);
    for (const pid of [runnerPid, second?.evidence().runnerPid, second?.evidence().providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
    server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
