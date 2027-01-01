// Fork-only. A control plane that keeps acknowledged tool answers as digests in memory writes every record whole to the database, and a
// controller that restarts reads them back. This runs that on a REAL database through the server's real checkpoint writer and its record
// read-back: the answers are acknowledged and compacted in memory, a write fails and the full rewrite that follows reads the records back,
// and a restart from the stored checkpoint finds every record whole, is settled, and takes the next event.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";

describeEmbeddedPostgres("a restart from a checkpoint the control plane wrote after compacting its answers", () => {
  const environment = nativeRestartFixture();

  it("finds every stored record whole, is settled, and takes the next event", async () => {
    const { db, runId, issueId, native } = await environment.seedRun("COMPACTED-RESTART");
    const { companyId, successor, runtimeRoot } = environment.current;
    const leaseOwner = randomUUID();
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1, leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const identity = { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId, runId,
      normalizedSessionId: native.normalizedSessionId, turnId: native.turnId, itemId: native.itemId };
    const build = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
    const binding = { companyId, issueId, runId };
    // Three answers well past the size under which nothing is compacted, each different.
    const answers = new Map(["call-a", "call-b", "call-c"].map((callId, index) => [callId,
      { rows: Array.from({ length: 40 }, (_, row) => ({ id: row, note: `${callId} row ${row} ${"x".repeat(100)}` })), marker: index }]));
    const options = { identity, expectedRunnerVersion: build.version, expectedRunnerDigest: build.digest,
      onSemanticToolInput: async (call: { callId: string }) => ({ result: structuredClone(answers.get(call.callId)) }) };
    const first = new DurablePrpControlPlane({ ...options, stateDirectory: join(runtimeRoot, runId) });
    let sourceSeq = 0;
    try {
      await registerNativeRunnerCheckpoint({ db, authority: first, bootId: successor.bootId, binding, authorityRunId: runId });
      await first.start();
      const runner = await connectSyntheticRunner(first.connectUrl, first.issueBootstrapTicket(), identity, build);
      for (const callId of answers.keys()) {
        sourceSeq += 1;
        const input = runner.sendEvent(identity, sourceSeq, "semantic_tool.input", { semantic_tool: { schema: "paperclip.prp.semantic_tool.v1",
          schemaVersion: 1, phase: "input", callId, operationId: "get_task_context", correlation: { runId, normalizedSessionId: identity.normalizedSessionId,
            turnId: identity.turnId, itemId: identity.itemId }, idempotencyKey: null,
          content: { digest: "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a", redactionDisposition: "digest_only", references: [] }, input: {} } });
        const delivery = await runner.nextCommand();
        runner.answer(delivery, { status: "delivered", callId });
        await input;
        const commandId = (delivery.payload as { commandId: string }).commandId;
        await expect.poll(() => first.commandOutcome(commandId)?.status, { timeout: 5_000 }).toBe("completed");
        await first.flushCheckpoint();
      }
      // In memory every answer is a digest.
      const journaled = first.store.state.commands.filter(command => command.type === "semantic_tool.result");
      expect(journaled).toHaveLength(3);
      expect(journaled.every(command => (command.payload as { result: { compacted?: boolean } }).result.compacted === true)).toBe(true);

      // A write fails, and the full rewrite that follows it reads every compacted record back from the database.
      await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID() }).where(eq(nativeRunFinalizations.runId, runId));
      first.queueCommand("request.resolve", { requestId: "later", turnId: identity.turnId, resolution: { action: "decline" } });
      await expect(first.flushCheckpoint()).rejects.toThrow("native_runner_checkpoint_owner_lost");
      await db.update(nativeRunFinalizations).set({ leaseOwner }).where(eq(nativeRunFinalizations.runId, runId));
      await first.flushCheckpoint();
      runner.close();
    } finally {
      await first.stop();
    }

    // What the database holds: every record decodes, and no answer is a digest.
    const stored = await loadNativeRunnerCheckpoint(db, binding);
    expect(stored).not.toBeNull();
    const results = [...stored!.records].filter(([key]) => key.startsWith("command:"))
      .map(([, text]) => JSON.parse(text) as { type: string; payload: { result?: unknown; callId?: string; payloadDigest?: unknown } })
      .filter(command => command.type === "semantic_tool.result");
    expect(results).toHaveLength(3);
    for (const command of results) {
      expect(command.payload.payloadDigest).toBeUndefined();
      expect(command.payload.result).toEqual(answers.get(command.payload.callId!));
    }
    expect([...stored!.records.values()].some(text => text.includes('"compacted":true'))).toBe(false);

    // A restart from it: the stored checkpoint is restored into a new directory and a new plane starts from it.
    const restartRoot = mkdtempSync(join(tmpdir(), "paperclip-compacted-restart-"));
    try {
      const restored = await restoreNativeRunnerCheckpoint(db, binding, restartRoot, identity.normalizedSessionId);
      expect(restored).not.toBeNull();
      const second = new DurablePrpControlPlane({ ...options, stateDirectory: join(restartRoot, "control-plane") });
      try {
        await second.start();
        expect(second.semanticToolResultsSettled()).toBe(true);
        expect(second.store.state.commands.filter(command => command.type === "semantic_tool.result")).toHaveLength(3);
        // The runner kept what the controller acknowledged before it went away, and sends the next event.
        const runner = await connectSyntheticRunner(second.connectUrl, second.issueBootstrapTicket(), identity, build, sourceSeq);
        await runner.sendEvent(identity, sourceSeq + 1, "harness.diagnostic", { text: "after restart" });
        expect(second.store.state.ackedSourceSeq).toBe(sourceSeq + 1);
        runner.close();
      } finally {
        await second.stop();
      }
    } finally {
      rmSync(restartRoot, { recursive: true, force: true });
    }
  }, 120_000);
});
