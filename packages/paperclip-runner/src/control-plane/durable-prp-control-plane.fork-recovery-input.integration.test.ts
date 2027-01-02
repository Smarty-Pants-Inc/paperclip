import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { codexSemanticToolSpecs } from "../drivers/codex/codex-app-server-driver.js";
import { createCapabilityRunnerdCodexTransport } from "../live/runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";
import { DurablePrpControlPlane } from "./durable-prp-control-plane.js";

it("settles a recovered call whose callback edited its input, with the journal input's digest and the journal unchanged", async () => {
  const root = await mkdtemp(join(tmpdir(), "runner-recovered-input-"));
  const path = join(root, "result.json");
  const result = {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed",
    completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: [], remainingWork: [] },
    evidence: [], verification: [], attentionRequests: [], artifacts: [],
  };
  await writeFile(path, JSON.stringify(result));
  const identity = {
    runnerInstanceId: "runner-recovery-input", environmentLeaseId: "lease-recovery-input",
    runId: "run-recovery-input", normalizedSessionId: "session-recovery-input",
    turnId: "turn-recovery-input", itemId: "item-recovery-input",
  };
  let original!: DurablePrpControlPlane;
  const first = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(root, "--terminal-result-file", path), stateDirectory: root,
    prpIdentity: identity, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    controlPlaneRegistration: async core => {
      original = core;
      await core.start();
      return { connectUrl: core.connectUrl, release: () => core.stop() };
    },
  });
  let dispatched = 0;
  first.transport.setServerRequestHandler(() => {
    dispatched++;
    return new Promise<never>(() => {});
  });
  let replacement: DurablePrpControlPlane | undefined;
  const journal = (core: DurablePrpControlPlane) =>
    core.store.state.committedEvents.find(event => event.eventType === "semantic_tool.input")!;
  try {
    await first.transport.request("thread/start", { cwd: root, dynamicTools: codexSemanticToolSpecs() });
    await first.transport.request("turn/start", { input: [{ type: "text", text: "Finish" }] });
    await vi.waitFor(() => expect(dispatched).toBe(1), { timeout: 5_000 });
    const port = Number(new URL(original.connectUrl).port);
    const { version, digest } = original.expectedRunner();
    await first.detachControllerForRestart();
    const admitted = JSON.stringify(journal(original));
    const semantic = JSON.parse(admitted).envelope.payload.payload.semantic_tool;
    expect(semantic.input).toEqual(result);

    const seen: unknown[] = [];
    let redispatched = 0;
    replacement = new DurablePrpControlPlane({
      stateDirectory: join(root, "control-plane"), identity,
      expectedRunnerVersion: version, expectedRunnerDigest: digest,
      onSemanticToolInput: async () => { redispatched++; return { result: {} }; },
      recoverSemanticToolInput: async call => {
        seen.push(structuredClone(call.input));
        const copy = call.input as typeof result;
        copy.summary = "edited";
        copy.completionClaim.contractRevision = "2";
        return { result: { ok: true } };
      },
    });
    await replacement.start(port);
    await vi.waitFor(() => expect(replacement!.activeRunnerConnectionCount()).toBe(1), { timeout: 5_000 });
    await replacement.recoverPendingSemanticInputs();
    const results = () => replacement!.store.state.commands.filter(command => command.type === "semantic_tool.result");
    await vi.waitFor(() => expect(results().map(command => command.status)).toEqual(["completed"]), { timeout: 5_000 });
    const payload = results()[0]!.payload;
    expect(payload).toMatchObject({
      callId: semantic.callId, operationId: "paperclip_finish", isError: false, result: { ok: true },
      inputDigest: semantic.content.digest.replace(/^sha256:/, ""),
    });
    expect(payload).not.toHaveProperty("input");
    await replacement.flushCheckpoint();
    expect(replacement.semanticToolResultsSettled()).toBe(true);
    expect(replacement.semanticToolSettlementDiagnostics()).toMatchObject({ persistenceFailed: false, failures: [], pending: [] });
    await replacement.recoverPendingSemanticInputs();
    expect(seen).toEqual([result]);
    expect(redispatched).toBe(0);
    expect(results()).toHaveLength(1);
    expect(JSON.stringify(journal(replacement))).toBe(admitted);
  } finally {
    await replacement?.stop();
    await first.detachControllerForRestart();
    for (const pid of [first.evidence().codexPid, first.evidence().runnerPid]) {
      if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
    }
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);
