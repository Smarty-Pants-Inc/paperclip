// Fork-only. The Kimi end-to-end run proves a get_task_context answer by reading the run's stored checkpoint through the server's
// decoder and its own projection (tests/runner-e2e/kimi-context-checkpoint.ts). No CI lane has a live model, so this runs that same
// reader on the checkpoint a REAL control plane wrote to a REAL database after it kept the answer as a digest in memory:
// first right after the answer was acknowledged, then after a failed write and the full rewrite that follows it.
import { createHash, randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { canonicalJson } from "../../../packages/shared/src/portability-hash.js";
import { projectKimiContextCheckpoint } from "../../../tests/runner-e2e/kimi-context-checkpoint.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";

const sha = (text: string) => createHash("sha256").update(text).digest("hex");
const hash = (value: unknown) => `sha256:${sha(canonicalJson(value))}`;

describeEmbeddedPostgres("Kimi context checkpoint after the control plane compacts the answer", () => {
  const environment = nativeRestartFixture();

  it("reads the whole get_task_context answer from the stored checkpoint, and again after a full rewrite that follows a failed write", async () => {
    const { db, runId, issueId, native } = await environment.seedRun("KIMI-COMPACT");
    const { companyId, agentId, successor, runtimeRoot } = environment.current;
    const leaseOwner = randomUUID();
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1, leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const identity = { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId, runId,
      normalizedSessionId: native.normalizedSessionId, turnId: native.turnId, itemId: native.itemId };
    const runnerBuild = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };

    // What the Kimi turn is told about its task: an answer well past the 1 KB under which nothing is compacted.
    const description = `Read the context of this task and report what you were given. ${"The scope is the whole task. ".repeat(40)}`;
    const answer = { company: { id: companyId, name: "Kimi checkpoint" }, actor: { id: agentId, name: "Worker" },
      activeTask: { id: issueId, title: "Task", description, comments: Array.from({ length: 30 }, (_, index) => ({ id: `comment-${index}`, body: "c".repeat(120) })) } };
    expect(JSON.stringify(answer).length).toBeGreaterThan(4_000);
    const calls: string[] = [];
    const core = new DurablePrpControlPlane({ stateDirectory: join(runtimeRoot, runId), identity,
      expectedRunnerVersion: runnerBuild.version, expectedRunnerDigest: runnerBuild.digest,
      onSemanticToolInput: async call => { calls.push(call.operationId); return { result: structuredClone(answer) }; } });
    const binding = { companyId, issueId, runId };
    const providerTurnId = "native-turn-kimi";
    const publication = { schema: "paperclip.e2e.kimi-context-publication.v1", observerLeaseId: "observer-lease", companyId, agentId, issueId,
      environmentId: "environment", runId, sessionId: identity.normalizedSessionId, sourceInstanceId: identity.runnerInstanceId, turnId: providerTurnId,
      requestId: "context-request", toolCallId: "0:context-call", actionSha256: `sha256:${sha(description)}` } as never;
    const read = async () => {
      const stored = await loadNativeRunnerCheckpoint(db, binding);
      expect(stored).not.toBeNull();
      return { stored: stored!, authority: projectKimiContextCheckpoint(stored!, publication, identity.environmentLeaseId) };
    };
    try {
      await registerNativeRunnerCheckpoint({ db, authority: core, bootId: successor.bootId, binding, authorityRunId: runId });
      await core.start();
      const runner = await connectSyntheticRunner(core.connectUrl, core.issueBootstrapTicket(), identity, runnerBuild);

      // The conversation the e2e reader expects, through the controller's own paths: a turn, a permission request for the tool and
      // its approval, then the tool's input, which the controller answers by its tool callback and delivers as a command.
      core.queueCommand("turn.start", { text: "task", turnId: providerTurnId }, undefined, true);
      runner.answer(await runner.nextCommand(), { status: "accepted", providerTurnId });
      await runner.sendEvent(identity, 1, "turn.started", { turnId: providerTurnId });
      const request = { schema: "paperclip.runtime_request.v2", requestKind: "permission_approval", type: "permission", status: "pending",
        requestId: "context-request", turnId: identity.turnId, itemId: identity.itemId, prompt: "mcp__paperclip__get_task_context",
        origin: { adapter: "acpx-runtime-sidecar", provider: "kimi", method: "session/request_permission" },
        choices: [{ key: "accept", label: "Allow once" }, { key: "decline", label: "Reject" }, { key: "cancel", label: "Cancel" }],
        details: { toolCallId: "0:context-call" } };
      await runner.sendEvent(identity, 2, "runtime_request.created", { request });
      core.queueCommand("request.resolve", { requestId: "context-request", turnId: identity.turnId, resolution: { action: "accept" } }, undefined, true);
      runner.answer(await runner.nextCommand(), { status: "delivered", requestId: "context-request" });
      await runner.sendEvent(identity, 3, "runtime_request.resolved", { requestId: "context-request", requestKind: "permission_approval",
        turnId: identity.turnId, itemId: identity.itemId, action: "accept", status: "resolved", provider: "acpx" });
      const input = runner.sendEvent(identity, 4, "semantic_tool.input", { semantic_tool: { schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1,
        phase: "input", callId: "native-mcp-context-1", operationId: "get_task_context", correlation: { runId, normalizedSessionId: identity.normalizedSessionId,
          turnId: identity.turnId, itemId: identity.itemId }, idempotencyKey: null,
        content: { digest: hash({}), redactionDisposition: "digest_only", references: [] }, input: {} } });
      const delivery = await runner.nextCommand();
      expect(delivery.payload).toMatchObject({ type: "semantic_tool.result" });
      runner.answer(delivery, { status: "delivered", callId: "native-mcp-context-1" });
      await input;
      const commandId = (delivery.payload as { commandId: string }).commandId;
      await expect.poll(() => core.commandOutcome(commandId)?.status, { timeout: 5_000 }).toBe("completed");
      await core.flushCheckpoint();
      expect(calls).toEqual(["get_task_context"]);

      // The plane keeps the acknowledged answer as a digest in memory: the case is void if it does not.
      const inMemory = core.store.state.commands.find(command => command.commandId === commandId)!;
      expect((inMemory.payload as { result: { compacted?: boolean } }).result.compacted).toBe(true);

      // 1. The reader, on what the real plane stored once the answer was acknowledged.
      const first = await read();
      expect(first.authority).toBeDefined();
      const storedCommand = JSON.parse(first.stored.records.get(`command:${inMemory.controllerSeq}`)!) as { payload: { result: unknown } };
      expect(storedCommand.payload.result).toEqual(answer);
      expect(first.authority!.resultSha256).toBe(hash(answer));
      expect(first.authority!.commandSha256).toBe(hash(JSON.parse(first.stored.records.get(`command:${inMemory.controllerSeq}`)!)));

      // 2. A failed write (this controller no longer holds the lease), then the full rewrite that follows it. The plane holds only the
      // digest of the answer now, so it must read the whole record back to write it again.
      await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID() }).where(eq(nativeRunFinalizations.runId, runId));
      core.queueCommand("request.resolve", { requestId: "later-request", turnId: identity.turnId, resolution: { action: "decline" } });
      await expect(core.flushCheckpoint()).rejects.toThrow("native_runner_checkpoint_owner_lost");
      await db.update(nativeRunFinalizations).set({ leaseOwner }).where(eq(nativeRunFinalizations.runId, runId));
      await core.flushCheckpoint();
      expect(core.store.state.commands.find(command => command.commandId === commandId)!.payload).toMatchObject({ result: { compacted: true } });

      const second = await read();
      expect(second.authority).toEqual(first.authority);
      expect(second.stored.records.get(`command:${inMemory.controllerSeq}`)).toBe(first.stored.records.get(`command:${inMemory.controllerSeq}`));
      expect([...second.stored.records.keys()]).toContain(`command:${inMemory.controllerSeq + 1}`);
      runner.close();
    } finally { await core.stop(); }
  }, 120_000);
});
