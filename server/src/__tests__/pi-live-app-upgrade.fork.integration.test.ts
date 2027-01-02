import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fakeCodexAppServer, realProcessIt, stopOwnedProcessGroup } from "./helpers/native-restart.js";
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { agents, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { createRemoteMcpToolFixture, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres } from "./helpers/tool-gateway-service-harness.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { buildNativeRuntimeContext, resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { matchesRemoteWarmExecution, nativeControllerMigrationDescriptor, piPackPredecessorMatches } from "../services/native-runtime/native-session-executor.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { canonicalNativeRuntimeContextDigest, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, describeRunnerdNativeSessionBackend, type NativeRuntimeContextSnapshot } from "../vendor/paperclip-runner/index.js";
import { toolAccessService } from "../services/tool-access.js";
// Built by 8b07c495 buildNativeRuntimeContext for the agent below. The
// machine-local rootPath is replaced; it is not part of the aggregate.
import savedContext from "./fixtures/pi-v8-context.fork.json" with { type: "json" };
// Written by the updated buildNativeRuntimeContext, with only the local root replaced as above.
import liveContext from "./fixtures/pi-live-app-context.fork.json" with { type: "json" };

const agentId = "20000000-0000-4000-8000-000000000002";
const prior = savedContext as NativeRuntimeContextSnapshot;
const remoteV20 = "sha256:7ce92c779906bf108f198bfdaddb2a9f3f6be9a5c536c023cbb9eb5c5de826df";

describeToolGatewayEmbeddedPostgres("Pi moves from assigned tools to live discovery", () => {
  const h = createToolGatewayDbHarness();
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(() => {
    home = createIsolatedTestHome();
  });
  beforeEach(() => {
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false");
  });
  afterAll(() => { vi.unstubAllEnvs(); home.cleanup(); });

  async function prepare(changed = false) {
    const db = h.db;
    const companyId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), runId = randomUUID(), savedId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fixture", issuePrefix: "CTX" });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "paperclip/test-model" } }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep", assigneeAgentId: agentId, status: "in_progress" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "running", scopeKind: "issue", contextSnapshot: { issueId } });
    if (changed) {
      const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
      await toolAccessService(db).finishGalleryAppConnection(companyId, connection.id, {
        enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
      });
    }
    const binding = { db, agent, runId };
    const current = await buildNativeRuntimeContext({ ...binding, runtimeConfig: agent.adapterConfig, runtimeSkillEntries: [], appTools: "live" });
    const legacy = await resolveNativeRuntimeMcpSnapshot(binding);
    expect(legacy.digest === prior.mcp.digest).toBe(!changed);
    expect(canonicalNativeRuntimeContextDigest(prior)).toBe(prior.aggregateDigest);
    expect(nativeToolContractFingerprintForTarget("remote", "pi_rpc", { liveApps: true })).toBe(remoteV20);
    const execution = (id: string, runtimeContext: NativeRuntimeContextSnapshot, pi: boolean) => {
      const value = buildNativeExecutionInput({ companyId, agentId, runId: id, normalizedSessionId: sessionId, provider: "codex", runtimeContext,
        issue: { id: issueId, identifier: "CTX-1", title: "Keep", description: null, workMode: "standard" }, taskPrompt: "Continue",
        workspace: { id, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Test", criteria: [{ id: "keep", requirement: "Keep the thread" }] } } });
      if (pi) { value.provider = { kind: "pi_rpc", model: "paperclip/test-model" }; value.session.driverKind = "pi_rpc"; }
      return value;
    };
    const refresh = (await describeRunnerdNativeSessionBackend(execution(runId, current, true))).capabilities.toolRefreshOnResume === true;
    expect(refresh).toBe(true);
    type Lifecycle = ReturnType<typeof execution>["session"]["lifecyclePolicy"];
    function compare(options: { lifecycle?: [Lifecycle, Lifecycle]; from?: NativeRuntimeContextSnapshot; to?: NativeRuntimeContextSnapshot; pi?: boolean; refresh?: boolean; tool?: string; thread?: string;
      selection?: { model: string; level: "high" | "xhigh" } } = {}) {
      const old = execution(savedId, options.from ?? prior, options.pi ?? true);
      const next = execution(runId, options.to ?? current, options.pi ?? true);
      if (options.lifecycle) [old.session.lifecyclePolicy, next.session.lifecyclePolicy] = options.lifecycle;
      if (options.selection) {
        old.provider = { kind: "pi_rpc", model: "paperclip/test-model", piRpcThinkingLevel: "high" };
        next.provider = { kind: "pi_rpc", model: options.selection.model, piRpcThinkingLevel: options.selection.level };
        expect(nativeControllerMigrationDescriptor(old, remoteV20).configDigest)
          .not.toBe(nativeControllerMigrationDescriptor(next, remoteV20).configDigest);
        if (old.provider.model !== next.provider.model) {
          // A changed model must also prove the retained pack's exact predecessor.
          const assigned = old.runtimeContext.mcp.assignmentSetId.startsWith("sha256:");
          expect(piPackPredecessorMatches(old, next, savedId, refresh, undefined, false, false,
            { piLegacyMcpDigest: assigned ? prior.mcp.digest : undefined })).toBe(true);
          if (assigned) expect(piPackPredecessorMatches(old, next, savedId, refresh)).toBe(false);
        }
      }
      // Selection binds the comparison to the saved assignment, not the next run's grants.
      const authority = { toolRefreshOnResume: options.refresh ?? refresh,
        piLegacyMcpDigest: (options.from ?? prior).mcp.assignmentSetId.startsWith("sha256:") ? prior.mcp.digest : undefined };
      const previousRun = { id: savedId, companyId, agentId, nativeSessionId: sessionId, runnerProfileJson: {
        nativeExecutionInput: old, nativeToolContractFingerprint: options.tool ?? remoteV20,
        sessionCheckpoint: { backendKind: "runner", driverKind: old.session.driverKind, sessionId: options.thread ?? "kept", providerSessionId: options.thread ?? "kept",
          identity: { runId: savedId, agentId, companyId, issueId, sessionId }, cursor: "42", terminal: { schema: "paperclip.prp.terminal.v1",
            turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
          activeTurnId: null, pendingRuntimeRequests: [], terminalTurns: [], lineage: [{ threadId: "kept" }] },
      } };
      return { checkpoint: rebindNativeSessionCheckpoint({ previousRun, currentExecution: next, executionTargetKind: "remote", ...authority }),
        warm: matchesRemoteWarmExecution(old, next, { ...authority, recordedPreviousToolContractFingerprint: options.tool ?? remoteV20, codeModeEnabled: false }) };
    }
    return { compare, current, execution, savedId, runId, sessionId };
  }

  it("reads the new writer's live checkpoint without changing the original live digest", async () => {
    const { current, compare } = await prepare();
    const written = liveContext as NativeRuntimeContextSnapshot;
    const expected = "fae90c96463a63b1c7a4dd8560cf7b9398c40f3304521cfb2e610784b4cbc3a4";
    for (const context of [current, written]) {
      expect(context.aggregateDigest).toBe(expected);
      expect(canonicalNativeRuntimeContextDigest(context)).toBe(expected);
    }
    expect(compare({ from: written }).checkpoint?.sessionId).toBe("kept");
    expect(compare({ from: written, pi: false }).checkpoint?.sessionId).toBe("kept");
    expect(compare({ pi: false }).checkpoint).toBeNull();
  });

  it("selects the old Pi checkpoint and verifies its warm predecessor under the same tool set", async () => {
    const { compare } = await prepare();
    const result = compare();
    expect.soft(result.checkpoint?.sessionId).toBe("kept");
    expect(result.warm).toBe(true);
  });

  it("keeps the thread of a checkpoint that has the present prompt and still the assigned tools", async () => {
    const { compare, current } = await prepare();
    const parts = { ...prior, prompt: current.prompt };
    const saved = { ...parts, aggregateDigest: canonicalNativeRuntimeContextDigest(parts) } as NativeRuntimeContextSnapshot;
    expect(saved.prompt.revision).toBe("paperclip-execution.v9");
    const result = compare({ from: saved });
    expect.soft(result.checkpoint?.sessionId).toBe("kept");
    expect(result.warm).toBe(true);
    const later = { ...parts, prompt: { ...current.prompt, revision: "paperclip-execution.v10" } };
    expect(compare({ from: { ...later, aggregateDigest: canonicalNativeRuntimeContextDigest(later) } as NativeRuntimeContextSnapshot }).checkpoint).toBeNull();
  });

  it.each([["model", "high"], ["model and level", "xhigh"]] as const)(
    "keeps that thread and its provider pack when the agent's %s changed since its last run", async (_change, level) => {
    const { compare, current, execution, savedId, runId } = await prepare();
    const parts = { ...prior, prompt: current.prompt };
    const saved = { ...parts, aggregateDigest: canonicalNativeRuntimeContextDigest(parts) } as NativeRuntimeContextSnapshot;
    // compare() also asks the pack's predecessor match, with and without the saved assignment.
    expect(compare({ from: saved, selection: { model: "paperclip/second-model", level } }).checkpoint?.sessionId).toBe("kept");
    const old = execution(savedId, saved, true), next = execution(runId, current, true);
    next.provider = { kind: "pi_rpc", model: "paperclip/second-model" };
    const pack = (digest: string) => piPackPredecessorMatches(old, next, savedId, true, undefined, false, false, { piLegacyMcpDigest: digest });
    expect(pack(prior.mcp.digest)).toBe(true);
    expect(pack("a".repeat(64))).toBe(false);
  });

  realProcessIt.each(["declarations", "level", "model", "model and level", "model and idle", "model, idle and prompt", "model and per-turn to warm"])(
    "cold Pi rotation sends current declarations on thread/resume before the next turn: %s", async change => {
    const { compare, current, savedId, runId, sessionId } = await prepare();
    const root = join(home.home, `rotation-${runId}`), log = join(root, "requests"), proxy = join(root, "pi-proxy");
    const model = change.includes("model") ? "paperclip/second-model" : "paperclip/test-model";
    const level = change.includes("level") ? "xhigh" : "high";
    // Fork: the retained pack's model changes alongside the environment's policy.
    const policyChange = change.includes("idle") || change.includes("per-turn");
    const previousPolicy = change.includes("per-turn") ? { mode: "per_turn" as const, idleTimeoutMs: null }
      : { mode: "warm" as const, idleTimeoutMs: policyChange ? 300_000 : 60_000 };
    const currentPolicy = { mode: "warm" as const, idleTimeoutMs: policyChange ? 1_800_000 : 60_000 };
    await mkdir(root);
    const args = [fakeCodexAppServer, "--state-file", join(root, "provider"), "--request-log", log, "--durable-turn-ids"];
    await writeFile(proxy, `#!/bin/sh\nexec ${args.map(arg => `'${arg.replaceAll("'", "'\\''")}'`).join(" ")}\n`, { mode: 0o700 });
    const tool = (name: string) => ({ name, description: name, inputSchema: { type: "object" } });
    const open = (id: string, runtimeContext: NativeRuntimeContextSnapshot, resume = false) => createRunnerdCodexTransport({
      provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
      codexArgs: args.slice(1), piProxyPath: proxy, piRpcModel: resume ? model : "paperclip/test-model", runtimeContext,
      ...(change !== "declarations" ? { piRpcThinkingLevel: resume ? level : "high" } : {}),
      prpIdentity: { runnerInstanceId: "runner", environmentLeaseId: "lease", normalizedSessionId: sessionId,
        runId: id, turnId: `turn-${id}`, itemId: `item-${id}` }, lifecyclePolicy: resume ? currentPolicy : previousPolicy,
      ...(resume ? { resumeDynamicTools: [tool("call_api")] } : {}),
    });
    const turn = async (bundle: ReturnType<typeof open>) => {
      const events = bundle.transport.notifications()[Symbol.asyncIterator]();
      await bundle.transport.request("turn/start", { input: [{ type: "text", text: "Check this task" }] });
      for (;;) {
        const event = await events.next();
        if (event.done) throw new Error("Runner closed before turn/completed");
        if (event.value.method === "turn/completed") return;
      }
    };
    const before = policyChange && !change.includes("prompt") ? current : { ...prior, instructions: current.instructions };
    expect(canonicalNativeRuntimeContextDigest(before)).toBe(before.aggregateDigest);
    const first = open(savedId, before);
    let second: ReturnType<typeof open> | undefined;
    try {
      const thread = (await first.transport.request("thread/start", { cwd: root, model: "paperclip/test-model",
        dynamicTools: [tool("resolve_review")] })).thread as { id: string };
      await turn(first);
      await first.transport.close();
      const { checkpoint, warm } = compare({ thread: thread.id, from: before, lifecycle: [previousPolicy, currentPolicy],
        ...(change !== "declarations" ? { selection: { model, level } } : {}) });
      expect.soft(warm).toBe(true);
      expect(checkpoint?.sessionId).toBe(thread.id);
      second = open(runId, current, true);
      await second.transport.request("thread/read", { threadId: checkpoint!.sessionId });
      await turn(second);
      const frames = (await readFile(log, "utf8")).trim().split("\n").map(line => JSON.parse(line))
        .filter(frame => ["thread/start", "thread/resume", "turn/start"].includes(frame.method));
      expect(frames.map(frame => frame.method)).toEqual(["thread/start", "turn/start", "thread/resume", "turn/start"]);
      expect(frames[2].params.threadId).toBe(thread.id);
      if (change !== "declarations") {
        expect(second.evidence().runnerPid).not.toBe(first.evidence().runnerPid);
        // Runner names the model on thread/resume, then the level on turn/start.
        expect(frames[2].params.model).toBe(model);
        expect(frames[3].params).toMatchObject({ threadId: thread.id, effort: level });
      }
      const names = (i: number) => frames[i].params.dynamicTools.map((t: { name: string }) => t.name);
      expect(names(0)).toContain("resolve_review");
      expect(names(2)).toContain("call_api");
      expect(names(2)).not.toContain("resolve_review");
    } finally {
      for (const bundle of [second, first]) if (bundle) {
        await bundle.transport.close().catch(() => undefined);
        await stopOwnedProcessGroup(bundle.evidence().runnerPid, root);
      }
    }
  }, 90_000);

  it("permits an assignment change only with refresh, including for the warm predecessor", async () => {
    // The selection cases also check the granted declarations and refusal on revocation.
    const { compare } = await prepare(true);
    expect(compare()).toMatchObject({ checkpoint: { sessionId: "kept" }, warm: true });
    expect(compare({ refresh: false })).toEqual({ checkpoint: null, warm: false });
  });

  it("does not relax the direction, provider, tool contract, legacy shape or refresh requirement", async () => {
    const { compare, current } = await prepare();
    const denied = { checkpoint: null, warm: false };
    expect(compare({ pi: false })).toEqual(denied);
    expect(compare({ refresh: false })).toEqual(denied);
    expect(compare({ from: current, to: prior })).toEqual(denied);
    const lifecycle = [{ mode: "warm", idleTimeoutMs: 300_000 }, { mode: "warm", idleTimeoutMs: 1_800_000 }] as const;
    expect(compare({ from: current, lifecycle: [...lifecycle] })).toEqual({ checkpoint: expect.objectContaining({ sessionId: "kept" }), warm: true });
    expect(compare({ from: current, lifecycle: [...lifecycle], tool: "wrong-contract",
      selection: { model: "paperclip/second-model", level: "high" } })).toEqual(denied);
    expect(compare({ tool: "wrong-contract" })).toEqual(denied);
    const malformed = { ...prior, mcp: { ...prior.mcp, assignmentSetId: "other" } };
    malformed.aggregateDigest = canonicalNativeRuntimeContextDigest(malformed);
    expect(compare({ from: malformed })).toEqual(denied);
    const wrongRun = { ...prior, mcp: { ...prior.mcp, bindingId: `native-mcp:${randomUUID()}` } };
    expect(compare({ from: wrongRun })).toEqual(denied);
    const wrongDigest = { ...prior, mcp: { ...prior.mcp, digest: "a".repeat(64) } };
    wrongDigest.aggregateDigest = canonicalNativeRuntimeContextDigest(wrongDigest);
    expect(compare({ from: wrongDigest })).toEqual(denied);
    expect(compare({ from: current }).checkpoint?.sessionId).toBe("kept");
  });
});
