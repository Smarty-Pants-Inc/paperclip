// Fork: a turn's end does not wait for the turn's accounts. A provider that still reports usage after its turn completed
// used to end the Runner before the end was written, and the Runner started after it stood ready and said nothing, so the
// run never ended. Real runnerd, controller, driver and session runtime; the provider is a fixture; synthetic ids only.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, it, vi } from "vitest";
import { createRunnerdNativeSessionBackend } from "../backends/codex-native-backend.js";
import type { NativeExecutionInputV1 } from "../contracts/native-execution.js";
import { executeNativeSession } from "../native-session-runtime.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "./runnerd-codex-transport.js";

const fixture = resolve(import.meta.dirname, "../../runner/crates/runner-core/tests/fixtures/late-accounting.fork.mjs");
const RESTORED = "runner process restored its durable PRP session";
type Provider = "codex" | "pi_rpc";

const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;

/** The real Runner. Its second start first finds the state the earlier program left: the turn open, no provider, and a
 * lifecycle that asks for a reconciliation. */
async function runnerAfterTheEarlierProgram(root: string): Promise<string> {
  const path = join(root, "runner-after-the-earlier-program"), starts = join(root, "runner-starts");
  await writeFile(path, [
    "#!/bin/sh",
    `echo start >> ${quoted(starts)}`,
    `if [ "$(wc -l < ${quoted(starts)})" -eq 2 ]; then`,
    "  previous=; for argument; do [ \"$previous\" = --state-dir ] && directory=$argument; previous=$argument; done",
    `  sed -i 's/"lifecycle":"turn_active"/"lifecycle":"reconciliation_required"/' "$directory/codex-provider-state.json"`,
    `  grep -q '"lifecycle":"reconciliation_required"' "$directory/codex-provider-state.json" || exit 9`,
    "fi",
    `exec ${quoted(defaultCapabilityRunnerdBinary())} "$@"`, "",
  ].join("\n"), { mode: 0o700 });
  return path;
}

async function run(provider: Provider, words: string[], options: { leftOpen?: boolean } = {},
  during: (run: { events: PrpEvent[]; diagnostics: string[]; killRunner(): void }) => Promise<void> = async () => undefined) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-turn-end-"));
  const identity = { runnerInstanceId: "runner-turn-end", environmentLeaseId: "lease-turn-end", runId: "run-turn-end",
    normalizedSessionId: "session-turn-end", turnId: "turn-turn-end", itemId: "item-turn-end" };
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1",
    binding: { runId: identity.runId, companyId: "company-turn-end", issueId: "issue-turn-end", agentId: "agent-turn-end", executionWorkspaceId: "workspace-turn-end" },
    session: { normalizedSessionId: identity.normalizedSessionId, driverKind: provider === "codex" ? "codex_app_server" : "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    task: { identifier: "TEST-1", title: "Finish checks", description: null, prompt: "Finish the request.", workMode: "standard" },
    workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
    provider: provider === "codex" ? { kind: "codex", model: null } : { kind: "pi_rpc", model: "fixture/no-model" },
    completionContract: { id: "contract-turn-end", sha256: "digest", schemaVersion: "paperclip.completion-contract.v1", contract: {
      revision: "1", objective: "Finish checks", criteria: [{ id: "checks", requirement: "Check the outcome" }],
    } },
    interactionResponses: [], credentialBindings: [],
  };
  const providerState = join(root, "provider.json"), command = join(root, "provider-command");
  await writeFile(command, `#!/bin/sh\nexec ${[process.execPath, fixture, providerState, ...words].map(quoted).join(" ")}\n`, { mode: 0o700 });
  const events: PrpEvent[] = [], diagnostics: string[] = [];
  const bundle = createRunnerdCodexTransport({
    runnerBinary: options.leftOpen ? await runnerAfterTheEarlierProgram(root) : defaultCapabilityRunnerdBinary(),
    codexCommand: command, codexArgs: [], ...(provider === "pi_rpc" ? { provider, piProxyPath: command } : {}),
    stateDirectory: root, prpIdentity: identity, runnerReconnectGraceMs: 10_000,
    onDiagnostic: message => { diagnostics.push(message); },
  });
  const completion = executeNativeSession({
    input: execution,
    backend: createRunnerdNativeSessionBackend(execution, { runnerInstanceId: identity.runnerInstanceId, transportFactory: () => bundle.transport }),
    runnerInstanceId: identity.runnerInstanceId, controlPlaneInstanceId: "controller-turn-end", timeoutMs: 60_000,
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
  completion.catch(() => undefined);
  try {
    await during({ events, diagnostics, killRunner: () => { process.kill(bundle.evidence().runnerPid!, "SIGKILL"); } });
    const completed = await completion;
    return { completed, events, replaced: diagnostics.filter(message => message === RESTORED).length,
      provider: JSON.parse(await readFile(providerState, "utf8")) as { processes: number; resumed: number; turns: Record<string, string> } };
  } finally {
    await bundle.transport.close().catch(() => undefined);
    const { runnerPid, providerPid } = bundle.evidence();
    for (const pid of [runnerPid, providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch { /* gone */ } }
    await completion.catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}

const count = (events: readonly PrpEvent[], eventType: string) => events.filter(event => event.eventType === eventType).length;
const answers = (events: readonly PrpEvent[]) => events
  .filter(event => event.eventType === "item.completed" && event.payload.kind === "agentMessage").map(event => event.payload.text);

it.each(["codex", "pi_rpc"] as const)("a %s turn whose usage keeps coming ends the run, in the same Runner", async provider => {
  const { completed, events, replaced, provider: seen } = await run(provider, ["finish", "late"]);
  expect(completed).toMatchObject({ turnId: "late-turn-1", result: { reportedWorkDisposition: "done", summary: "Result of late-turn-1." },
    terminal: { runTerminalState: "succeeded" } });
  expect(replaced).toBe(0);
  expect(answers(events)).toEqual(["Answer of late-turn-1."]);
  expect([count(events, "turn.completed"), count(events, "turn.failed"), count(events, "run.terminal")]).toEqual([1, 0, 1]);
  expect(seen).toMatchObject({ processes: 1, turns: { "late-turn-1": "completed" } });
}, 120_000);

it.each(["codex", "pi_rpc"] as const)("a %s turn without a result ends the same way with and without late usage", async provider => {
  const outcome = async (words: string[]) => {
    const { completed, events, replaced, provider: seen } = await run(provider, words);
    return { replaced, turnId: completed.turnId, terminal: completed.terminal, result: completed.result, turns: seen.turns, answers: answers(events),
      ends: events.map(event => event.eventType).filter(type => /^(turn|run)\./.test(type)) };
  };
  expect(await outcome(["late"])).toEqual(await outcome([]));
}, 180_000);

it.each(["codex", "pi_rpc"] as const)("a %s turn the earlier program left open with its result ends the run, once", async provider => {
  const { completed, events, replaced, provider: seen } = await run(provider, ["finish", "hold"], { leftOpen: true }, async ({ events, diagnostics, killRunner }) => {
    await vi.waitFor(() => expect(answers(events)).toHaveLength(1), { timeout: 20_000 });
    killRunner();
    await vi.waitFor(() => expect(diagnostics.filter(message => message === RESTORED)).toHaveLength(1), { timeout: 20_000 });
  });
  expect(replaced).toBe(1);
  expect(completed).toMatchObject({ turnId: "late-turn-1", result: { summary: "Result of late-turn-1." }, terminal: { runTerminalState: "succeeded" } });
  expect(answers(events)).toEqual(["Answer of late-turn-1."]);
  expect([count(events, "turn.completed"), count(events, "turn.failed"), count(events, "run.terminal")]).toEqual([1, 0, 1]);
  // No provider was started for the finished turn.
  expect(seen).toMatchObject({ processes: 1, resumed: 0 });
}, 120_000);

it.each(["codex", "pi_rpc"] as const)("a %s turn the earlier program left open without a result ends the run as lost", async provider => {
  const { completed, events, replaced, provider: seen } = await run(provider, ["hold"], { leftOpen: true }, async ({ events, killRunner }) => {
    await vi.waitFor(() => expect(answers(events)).toHaveLength(1), { timeout: 20_000 });
    killRunner();
  });
  expect(replaced).toBe(1);
  const lost = events.filter(event => event.eventType === "turn.failed");
  expect(lost).toHaveLength(1);
  expect(lost[0]).toMatchObject({ payload: { error: { code: "provider_turn_lost_on_restore", recoverable: false } } });
  expect(completed).toMatchObject({ turnId: "late-turn-1", terminal: { runTerminalState: "failed" } });
  expect([count(events, "turn.completed"), count(events, "run.terminal")]).toEqual([0, 1]);
  expect(answers(events)).toEqual(["Answer of late-turn-1."]);
  // The earlier program's mark does not say why it was left, so its conversation is not opened again.
  expect(seen).toMatchObject({ processes: 1, resumed: 0 });
}, 120_000);
