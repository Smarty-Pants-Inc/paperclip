import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { agents, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { createRemoteMcpToolFixture, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres } from "./helpers/tool-gateway-service-harness.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { buildNativeRuntimeContext, resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { matchesRemoteWarmExecution } from "../services/native-runtime/native-session-executor.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { canonicalNativeRuntimeContextDigest, describeRunnerdNativeSessionBackend, type NativeRuntimeContextSnapshot } from "../vendor/paperclip-runner/index.js";
import { toolAccessService } from "../services/tool-access.js";
// Built by 8b07c495 buildNativeRuntimeContext for the agent below. The
// machine-local rootPath is replaced; it is not part of the aggregate.
import savedContext from "./fixtures/pi-v8-context.fork.json" with { type: "json" };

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
    function compare(options: { from?: NativeRuntimeContextSnapshot; to?: NativeRuntimeContextSnapshot; pi?: boolean; refresh?: boolean; tool?: string } = {}) {
      const old = execution(savedId, options.from ?? prior, options.pi ?? true);
      const next = execution(runId, options.to ?? current, options.pi ?? true);
      const authority = { toolRefreshOnResume: options.refresh ?? refresh, piLegacyMcpDigest: legacy.digest };
      const previousRun = { id: savedId, companyId, agentId, nativeSessionId: sessionId, runnerProfileJson: {
        nativeExecutionInput: old, nativeToolContractFingerprint: options.tool ?? remoteV20,
        sessionCheckpoint: { backendKind: "runner", driverKind: old.session.driverKind, sessionId: "kept", providerSessionId: "kept",
          identity: { runId: savedId, agentId, companyId, issueId, sessionId }, cursor: "42", terminal: { schema: "paperclip.prp.terminal.v1",
            turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
          activeTurnId: null, pendingRuntimeRequests: [], terminalTurns: [], lineage: [{ threadId: "kept" }] },
      } };
      return { checkpoint: rebindNativeSessionCheckpoint({ previousRun, currentExecution: next, executionTargetKind: "remote", ...authority }),
        warm: matchesRemoteWarmExecution(old, next, { ...authority, recordedPreviousToolContractFingerprint: options.tool ?? remoteV20, codeModeEnabled: false }) };
    }
    return { compare, current };
  }

  it("selects the old Pi checkpoint and verifies its warm predecessor under the same tool set", async () => {
    const { compare } = await prepare();
    const result = compare();
    expect.soft(result.checkpoint?.sessionId).toBe("kept");
    expect(result.warm).toBe(true);
  });

  it("rejects a real app assignment change", async () => {
    expect((await prepare(true)).compare()).toEqual({ checkpoint: null, warm: false });
  });

  it("does not relax the direction, provider, tool contract, legacy shape or refresh requirement", async () => {
    const { compare, current } = await prepare();
    const denied = { checkpoint: null, warm: false };
    expect(compare({ pi: false })).toEqual(denied);
    expect(compare({ refresh: false })).toEqual(denied);
    expect(compare({ from: current, to: prior })).toEqual(denied);
    expect(compare({ tool: "wrong-contract" })).toEqual(denied);
    const malformed = { ...prior, mcp: { ...prior.mcp, assignmentSetId: "other" } };
    malformed.aggregateDigest = canonicalNativeRuntimeContextDigest(malformed);
    expect(compare({ from: malformed })).toEqual(denied);
    expect(compare({ from: current }).checkpoint?.sessionId).toBe("kept");
  });
});
