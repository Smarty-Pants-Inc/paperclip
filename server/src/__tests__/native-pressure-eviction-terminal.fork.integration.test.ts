// Fork-only. A full command journal makes room by evicting its oldest settled commands, and each eviction deletes that
// command's stored record from the database at the next checkpoint write. A completed terminal tool answer, paperclip_finish
// or paperclip_block, is never evicted: a restart that remaps a settled terminal call needs its command and its input, and
// the retained-session check reads its body. This runs a full journal on a REAL database through the server's real
// checkpoint writer, then restarts from the stored checkpoint.
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";

/** The journal's command capacity before it evicts (durable-prp-control-plane.ts, maxCommands). */
const JOURNAL_CAPACITY = 500;

type StoredCommand = { type: string; status: string; commandId: string; payload: { operationId?: string; callId?: string; result?: unknown } };
type StoredEvent = { eventType: string; envelope?: { payload?: { payload?: { semantic_tool?: { callId?: string } } } } };

describeEmbeddedPostgres("a full command journal on a real database", () => {
  const environment = nativeRestartFixture();

  it.each(["paperclip_block", "paperclip_finish"])("keeps a completed %s answer and its input through eviction and a restart", async operationId => {
    const { db, runId, issueId, native } = await environment.seedRun(`PRESSURE-${operationId}`);
    const { companyId, successor, runtimeRoot } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1, leaseOwner: randomUUID(),
      leaseExpiresAt: new Date(Date.now() + 300_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const identity = { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId, runId,
      normalizedSessionId: native.normalizedSessionId, turnId: native.turnId, itemId: native.itemId };
    const build = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
    const binding = { companyId, issueId, runId };
    const answer = { accepted: true, note: `${operationId} ${"x".repeat(2_000)}` };
    const options = { identity, expectedRunnerVersion: build.version, expectedRunnerDigest: build.digest,
      onSemanticToolInput: async () => ({ result: structuredClone(answer) }) };
    const first = new DurablePrpControlPlane({ ...options, stateDirectory: join(runtimeRoot, runId) });
    const callId = `call-${operationId}`;
    let sourceSeq = 0;
    let terminalCommandId = "";
    try {
      await registerNativeRunnerCheckpoint({ db, authority: first, bootId: successor.bootId, binding, authorityRunId: runId });
      await first.start();
      const runner = await connectSyntheticRunner(first.connectUrl, first.issueBootstrapTicket(), identity, build);
      // The terminal call is the oldest command of the journal.
      sourceSeq += 1;
      const input = runner.sendEvent(identity, sourceSeq, "semantic_tool.input", { semantic_tool: { schema: "paperclip.prp.semantic_tool.v1",
        schemaVersion: 1, phase: "input", callId, operationId, correlation: { runId, normalizedSessionId: identity.normalizedSessionId,
          turnId: identity.turnId, itemId: identity.itemId }, idempotencyKey: null,
        content: { digest: "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a", redactionDisposition: "digest_only", references: [] }, input: {} } });
      const delivery = await runner.nextCommand();
      runner.answer(delivery, { status: "delivered", callId });
      await input;
      terminalCommandId = (delivery.payload as { commandId: string }).commandId;
      await expect.poll(() => first.commandOutcome(terminalCommandId)?.status, { timeout: 5_000 }).toBe("completed");
      // Fill the journal with settled commands, then queue one more: the journal must evict to take it.
      const settle = async (index: number) => {
        const queued = first.queueCommand("request.resolve", { requestId: `request-${index}`, turnId: identity.turnId,
          resolution: { action: "decline" } }, undefined, true);
        runner.answer(await runner.nextCommand(), { status: "resolved" });
        await expect.poll(() => first.commandOutcome(queued.commandId)?.status, { timeout: 5_000, interval: 5 }).toBe("completed");
        return queued.commandId;
      };
      const fillers: string[] = [];
      for (let index = 1; index < JOURNAL_CAPACITY; index += 1) fillers.push(await settle(index));
      expect(first.store.state.commands).toHaveLength(JOURNAL_CAPACITY);
      await first.flushCheckpoint();
      await settle(JOURNAL_CAPACITY);
      await first.flushCheckpoint();
      // The terminal answer stays. Pressure eviction still makes room, from the oldest settled command that is not one.
      expect(first.store.state.commands.filter(command => command.commandId === terminalCommandId)).toHaveLength(1);
      expect(first.store.state.commands).toHaveLength(JOURNAL_CAPACITY);
      expect(first.store.state.commands.some(command => command.commandId === fillers[0])).toBe(false);
      expect(first.store.state.compactedThroughControllerSeq).toBeGreaterThan(0);
      runner.close();
    } finally {
      await first.stop();
    }

    // What the database holds: the terminal answer whole, and its input.
    const stored = await loadNativeRunnerCheckpoint(db, binding);
    expect(stored).not.toBeNull();
    const records = [...stored!.records];
    const commands = records.filter(([key]) => key.startsWith("command:")).map(([, text]) => JSON.parse(text) as StoredCommand);
    expect(commands.filter(command => command.commandId === terminalCommandId)).toMatchObject([{ type: "semantic_tool.result",
      status: "completed", payload: { operationId, callId, result: answer } }]);
    const hasInput = (events: readonly StoredEvent[]) => events.some(event => event.eventType === "semantic_tool.input"
      && event.envelope?.payload?.payload?.semantic_tool?.callId === callId);
    const storedEvents = records.filter(([key]) => key.startsWith("event:")).map(([, text]) => JSON.parse(text) as StoredEvent);
    expect(hasInput(storedEvents)).toBe(true);

    // A restart from it: the stored checkpoint is restored into a new directory and a new plane starts from it.
    const restartRoot = mkdtempSync(join(tmpdir(), "paperclip-pressure-restart-"));
    try {
      expect(await restoreNativeRunnerCheckpoint(db, binding, restartRoot, identity.normalizedSessionId)).not.toBeNull();
      const second = new DurablePrpControlPlane({ ...options, stateDirectory: join(restartRoot, "control-plane") });
      try {
        await second.start();
        expect(second.semanticToolResultsSettled()).toBe(true);
        expect(second.store.state.commands.filter(command => command.commandId === terminalCommandId))
          .toMatchObject([{ status: "completed", payload: { operationId, callId, result: answer } }]);
        expect(hasInput(second.store.state.committedEvents as unknown as StoredEvent[])).toBe(true);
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
  }, 300_000);
});
