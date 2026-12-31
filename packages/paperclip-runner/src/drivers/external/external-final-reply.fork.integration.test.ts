import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, it, vi } from "vitest";
import { externalOperationDigest, type ExternalProviderOperation } from "../../contracts/external-provider.js";
import { parseNativeExecutionInput } from "../../contracts/native-execution.js";
import {
  NATIVE_RUNTIME_ASSET_SCHEMA, PAPERCLIP_EXECUTION_PROMPT, PAPERCLIP_EXECUTION_PROMPT_REVISION,
  canonicalNativeRuntimeContextDigest, nativeRuntimePromptDigest,
} from "../../contracts/runtime-context.js";
import { RunnerdDotDriver } from "../dot/runnerd-dot-driver.js";
import { RunnerdMuseDriver } from "../muse/runnerd-muse-driver.js";

const drivers = { muse: "muse_external", openai_dot: "openai_dot_mcp", grok_bot: "grok_bot_mcp" };

function executionInput(root: string, kind: keyof typeof drivers) {
  const companyId = randomUUID(), agentId = randomUUID();
  const digest = "0".repeat(64);
  const context = {
    prompt: { revision: PAPERCLIP_EXECUTION_PROMPT_REVISION, text: PAPERCLIP_EXECUTION_PROMPT, digest: nativeRuntimePromptDigest() },
    instructions: { entryPath: "AGENTS.md", bundle: { schema: NATIVE_RUNTIME_ASSET_SCHEMA, digest, manifestDigest: digest, rootPath: root, fileCount: 1, totalBytes: 4 } },
    skills: [], mcp: { assignmentSetId: "none", digest, bindingId: null },
  };
  const input = parseNativeExecutionInput({
    schema: kind === "muse" ? "paperclip.native-execution-input.v8" : "paperclip.native-execution-input.v6",
    binding: { companyId, agentId, runId: randomUUID(), issueId: randomUUID(), executionWorkspaceId: randomUUID() },
    task: { identifier: "TEST-1", title: "Review", description: null, prompt: "Check the report.", workMode: "standard" },
    provider: { kind, model: null, ...(kind === "muse" ? { bridgeRevision: "muse-v1" } : {}),
      binding: { companyId, agentId, bindingId: randomUUID(), bindingGeneration: 1,
        acceptByUnixMs: Date.now() + 600_000, expiresAtUnixMs: Date.now() + 7_200_000 } },
    workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: randomUUID(), driverKind: drivers[kind], protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    executionMode: "default", planningContext: null,
    completionContract: { id: randomUUID(), sha256: `sha256:${digest}`, schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Review", criteria: [{ id: "objective", requirement: "Check the report" }] } },
    runtimeContext: { ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) }, interactionResponses: [], credentialBindings: [],
  });
  if (input.schema !== "paperclip.native-execution-input.v8" && input.schema !== "paperclip.native-execution-input.v6") {
    throw new Error("Expected an external provider");
  }
  return input;
}

// Exercise the debug Runner's command and event streams. Only the outside client is synthetic.
it.each(["muse", "openai_dot", "grok_bot"] as const)("keeps one whole %s final on repeated finish and preserves progress delivery", async kind => {
  const root = await mkdtemp(join(tmpdir(), "external-final-"));
  await writeFile(join(root, "AGENTS.md"), "Test");
  const execution = executionInput(root, kind);
  const runId = execution.binding.runId, normalizedSessionId = execution.session.normalizedSessionId!, turnId = randomUUID();
  let send!: (op: ExternalProviderOperation) => Promise<void>;
  let offered = false;
  const settlements = new Map<string, unknown>();
  const options = {
    stateDirectory: join(root, "state"), runnerBinary: resolve("runner/target/debug/paperclip-runnerd"),
    identity: { runnerInstanceId: randomUUID(), environmentLeaseId: randomUUID(), runId, normalizedSessionId, turnId, itemId: randomUUID() },
    port: {
      attach: async (callback: typeof send) => { send = callback; return async () => {}; },
      dispatch: async () => { offered = true; },
      inputAvailable: async () => {},
      settle: async ({ payload }: { payload: Record<string, unknown> }) => { settlements.set(String(payload.requestId), payload.outcome); },
    },
  };
  const driver = execution.schema === "paperclip.native-execution-input.v8"
    ? new RunnerdMuseDriver({ ...options, execution }) : new RunnerdDotDriver({ ...options, execution });
  const session = await driver.openSession({ runId, normalizedSessionId, workingDirectory: root });
  const operation = (action: ExternalProviderOperation["action"], input: Record<string, unknown>): ExternalProviderOperation => ({
    requestId: randomUUID(), bindingId: execution.provider.binding.bindingId, bindingGeneration: 1, runId, normalizedSessionId,
    turnId, assignmentRevision: 1, action, input, digest: externalOperationDigest(action, input),
  });
  try {
    await session.startTurn({ message: { role: "user", text: execution.task.prompt } });
    await vi.waitFor(() => expect(offered).toBe(true), { timeout: 10_000 });
    await send(operation("accept", {}));
    const note = "Checking the report.";
    await send(operation("progress", { text: note }));
    const summary = `${"Checked a section. ".repeat(400)}End of report.`;
    const result = {
      schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary,
      completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [],
    };
    const report = operation("tool", { name: "paperclip_finish", arguments: result });
    await send(report);
    await vi.waitFor(() => expect(settlements.get(report.requestId)).toMatchObject({ status: "completed", isError: false }), { timeout: 10_000 });
    const finish = operation("finish", { result });
    await send(finish);
    await send(finish);
    const messages = [];
    for await (const event of session.events()) {
      if (event.eventType === "item.completed") messages.push(event.payload);
    }
    expect(messages).toHaveLength(2);
    expect(messages[0]).toMatchObject(kind === "grok_bot"
      ? { kind: "agentMessage", channel: "progress", text: note }
      : { item: { type: "agentMessage", phase: "commentary", text: note } });
    expect(messages[1]).toMatchObject({ kind: "agentMessage", channel: "final", text: summary });
  } finally {
    await session.close({ reason: "Finished test", force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);
