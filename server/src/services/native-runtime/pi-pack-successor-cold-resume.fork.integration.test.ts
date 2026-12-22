import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentTaskSessions, completionContracts, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeRuntimeContextSnapshot } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { nativeProviderPackAdmissionPending, recordNativeProviderPackAdmission, rememberAdmittedNativeProviderPack } from "./native-provider-pack-admission.js";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { PI_PACK_ADMISSION_SCHEMA } from "./remote-provider-pack.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { piPackPredecessorMatches, sha256DirectoryTree, verifyRemoteProviderPackManifest } from "./native-session-executor.js";
import { nativeSha256 } from "./canonical.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import savedContext from "../../__tests__/fixtures/pi-v8-context.fork.json" with { type: "json" };
import liveContext from "../../__tests__/fixtures/pi-live-app-context.fork.json" with { type: "json" };

const sha = (s: string) => `sha256:${createHash("sha256").update(s).digest("hex")}`;
async function pack(root: string, resources: string, runtime: string, predecessors?: unknown) {
  const artifact = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o700 });
    return { path, sha256: sha(text) };
  };
  const nodeCommand = await artifact("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`);
  const productionLock = await artifact("pnpm-lock.yaml", "lockfileVersion: '9.0'\n");
  const piProxy = await artifact("dist/cli/pi-app-server-proxy.cjs", "process.exit(0);\n");
  const piExecutable = await artifact("pi-runtime/cli.js", runtime);
  await artifact("pi-resources/addon.js", resources);
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256,
    ...(predecessors === undefined ? {} : { predecessors }) };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: sha(canonicalProviderPackJson(payload)) }));
  return verifyRemoteProviderPackManifest(root);
}

const savedDigest = async (stateDirectory: string) =>
  JSON.parse(await readFile(join(stateDirectory, "provider-pack-authority.json"), "utf8")).manifest.digest as string;

describeEmbeddedPostgres("cold resume of a kept Pi conversation onto a declared pack successor", () => {
  const fixture = nativeRestartFixture();

  it("moves from pinned pack X to declared verified successor Y and keeps prior session, history and trace", async () => {
    const first = await fixture.seedRun(randomUUID());
    const { db, runId, native, issueId } = first;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const stateDirectory = join(runtimeRoot, runId);
    await mkdir(stateDirectory);
    const x = await pack(join(stateDirectory, "x"), "old", "same");
    const y = await pack(join(stateDirectory, "y"), "updated", "same",
      [{ digest: x.digest, piRuntimeSha256: x.payload.pi_rpc!.runtime.sha256 }]);
    const binding = { companyId, agentId, sessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId: native.environmentLeaseId, remoteCwd: stateDirectory, providerDigest: sha("pi"), workspaceId: randomUUID() };
    const launch = { stateDirectory, binding, reattach: false, current: () => x,
      runnerArtifact: () => ({ version: "test", digest: sha("runner") }) };
    resolveRemoteProviderPackAuthority(launch).verified();
    const receipt = { schema: PI_PACK_ADMISSION_SCHEMA, stage: "session_admitted", authority: "core_verified_selection",
      companyId, agentId, runId, sessionId: binding.sessionId, runnerInstanceId: native.runnerInstanceId,
      runnerEnvironmentLeaseId: native.environmentLeaseId, providerPackDigest: x.digest,
      sourceRevision: x.payload.runnerSourceRevision, piProxySha256: x.payload.artifacts.piProxy!.sha256 };
    const state = { schema: "paperclip.native-provider-pack-admission-state.v1", admissionEpoch: randomUUID(), state: "verified" };
    const terminalTurns = [{ turnId: "turn-1" }, { turnId: "turn-2" }, { turnId: "turn-3" }];
    await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", nativeSessionId: binding.sessionId,
      finishedAt: new Date(), nextEventSeq: terminalTurns.length + 1, runnerProfileJson: {
        nativeProviderPackAdmission: receipt, nativeProviderPackAdmissionState: state,
        sessionCheckpoint: { sessionId: binding.sessionId, terminalTurns },
      } }).where(eq(heartbeatRuns.id, runId));
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: binding.sessionId }, sessionDisplayId: binding.sessionId, lastRunId: runId });
    await db.insert(heartbeatRunEvents).values(terminalTurns.map((turn, index) => ({
      companyId, runId, agentId, seq: index + 1, eventType: "turn.completed", stream: "system", level: "info",
      message: `prior turn ${index + 1}`, payload: turn,
    })));
    const priorConversation = async () => {
      const [run] = await db.select({ nativeSessionId: heartbeatRuns.nativeSessionId, profile: heartbeatRuns.runnerProfileJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [pointer] = await db.select({ sessionParamsJson: agentTaskSessions.sessionParamsJson,
        sessionDisplayId: agentTaskSessions.sessionDisplayId, lastRunId: agentTaskSessions.lastRunId })
        .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
        eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, issueId)));
      const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))
        .orderBy(asc(heartbeatRunEvents.seq));
      const profile = run!.profile as Record<string, any>;
      return { sessionId: run!.nativeSessionId, checkpointSessionId: profile.sessionCheckpoint?.sessionId,
        terminalTurnCount: profile.sessionCheckpoint?.terminalTurns?.length, profile, pointer, events };
    };
    const before = await priorConversation();
    const historyCountBefore = before.events.length;
    expect(before.sessionId).toBe(binding.sessionId);
    expect(historyCountBefore).toBe(terminalTurns.length);
    expect(before.terminalTurnCount).toBe(terminalTurns.length);

    const admittedReceipt = { providerPackDigest: x.digest,
      piProxySha256: x.payload.artifacts.piProxy!.sha256, sourceRevision: x.payload.runnerSourceRevision };
    const nextId = randomUUID();
    const coldPi = { runId: nextId, sourceRunId: runId, receipt: admittedReceipt, candidate: y };
    const next = resolveRemoteProviderPackAuthority({ ...launch, reattach: false, retainProviderPack: true,
      current: () => y, coldPi });
    expect(next.manifest.digest, "cold resume with a declared verified successor must move from X to Y; on the unfixed base it stays on X")
      .toBe(y.digest);
    expect(next.predecessor).toMatchObject({ runId, providerPackDigest: x.digest, successorDigest: y.digest });
    expect(await savedDigest(stateDirectory)).toBe(x.digest);
    expect(await priorConversation()).toEqual(before);

    // Exercise the real receipt writer against a live Runner session under the new claim.
    const identity = { companyId, agentId, issueId, runId: nextId, sessionId: native.normalizedSessionId };
    const admissionEpoch = randomUUID(), claim = { leaseOwner: randomUUID(), attempt: 0, controllerGeneration: 1, controllerBootId: randomUUID() };
    await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", nativeSessionId: binding.sessionId, runnerInstanceId: binding.runnerInstanceId,
      runnerProfileJson: { nativeProviderPackAdmissionState: nativeProviderPackAdmissionPending(admissionEpoch) } });
    await db.update(issues).set({ executionRunId: nextId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ ...claim, companyId, issueId, runId: nextId, phase: "observed",
      leaseExpiresAt: new Date(Date.now() + 60_000) });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const model = "example/model", proxy = join(stateDirectory, "pi-proxy");
    await writeFile(proxy, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${stateDirectory}/peer.json'\n`, { mode: 0o700 });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: nextId, executionWorkspaceId: nextId },
      provider: { kind: "pi_rpc", model }, workspace: { cwd: stateDirectory, repoUrl: null, repoRef: null, branchName: null },
      task: { identifier: issueId, title: "Authority", description: null, prompt: "Inspect the task.", workMode: "standard" },
      session: { normalizedSessionId: binding.sessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const runner = createRunnerdCodexTransport({ ...fixture.transportOptions({ ...first, runId: nextId }, join(stateDirectory, "session")),
      provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model, lifecyclePolicy: execution.session.lifecyclePolicy });
    const backend = createNativeSessionBackend(execution, { codexTransportFactory: () => runner.transport });
    const session = await backend.openSession({ identity, workingDirectory: stateDirectory });
    try {
      const selection = { identity, runnerInstanceId: binding.runnerInstanceId, environmentLeaseId: binding.environmentLeaseId,
        manifest: next.manifest, predecessor: next.predecessor };
      expect(rememberAdmittedNativeProviderPack(session, selection)).toBe(true);
      const record = () => recordNativeProviderPackAdmission(db, { session, identity, claim, admissionEpoch });
      expect(await record()).toBe(true);
      next.verified();
      expect(await record()).toBe(true);
      const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextId));
      expect(successor!.nativeSessionId).toBe(binding.sessionId);
      expect(successor!.runnerProfileJson).toMatchObject({
        nativeProviderPackAdmission: { runId: nextId, providerPackDigest: y.digest, sessionId: binding.sessionId },
        nativeProviderPackAdmissionPredecessor: { runId, providerPackDigest: x.digest, successorDigest: y.digest },
      });
      expect(await savedDigest(stateDirectory)).toBe(y.digest);

      // Prior turns, checkpoint session id, pointer and trace rows are untouched by the move.
      const afterMove = await priorConversation();
      expect(afterMove).toEqual(before);
      expect(afterMove.sessionId).toBe(before.sessionId);
      expect(afterMove.checkpointSessionId).toBe(before.checkpointSessionId);
      expect(afterMove.terminalTurnCount).toBe(historyCountBefore);
      expect(afterMove.events).toHaveLength(historyCountBefore);

      // A new trace record for the conversation is appended; prior trace records stay exact.
      await db.insert(heartbeatRunEvents).values({ companyId, runId: nextId, agentId, seq: 1,
        eventType: "native.provider_pack_selected", stream: "system", level: "info",
        message: "successor trace", payload: { successorDigest: y.digest } });
      const priorTraceAfterAppend = await db.select().from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
      const successorTrace = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, nextId));
      expect(priorTraceAfterAppend).toEqual(before.events);
      expect(successorTrace).toHaveLength(1);
      expect(successorTrace[0]).toMatchObject({ seq: 1, eventType: "native.provider_pack_selected", message: "successor trace" });
    } finally { await session.close({ reason: "finished" }); }
  }, 30_000);

  // Fork: the saved pack still names the predecessor's model, even across a lifecycle change.
  it.each(["prompt only", "idle window", "idle window and prompt", "per turn to warm"])(
    "requires the exact assignment and writer when a new Pi model takes a declared pack successor: %s", async change => {
    const { runId, issueId, native } = await fixture.seedRun(randomUUID());
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const root = join(runtimeRoot, runId);
    await mkdir(root);
    const x = await pack(join(root, "x"), "old", "same");
    const y = await pack(join(root, "y"), "updated", "same",
      [{ digest: x.digest, piRuntimeSha256: x.payload.pi_rpc!.runtime.sha256 }]);
    const execution = (id: string, model: string, context: typeof savedContext) => {
      const value = buildNativeExecutionInput({ companyId, agentId, runId: id, normalizedSessionId: native.normalizedSessionId,
        provider: "pi_rpc", model, runtimeContext: context as NativeRuntimeContextSnapshot,
        issue: { id: issueId, identifier: "PACK-1", title: "Continue", description: null, workMode: "standard" }, taskPrompt: "Continue",
        workspace: { id, cwd: root, repoUrl: null, repoRef: null, branchName: null },
        completionContract: { id: randomUUID(), sha256: sha("test"), schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Test", criteria: [{ id: "resume", requirement: "Resume" }] } } });
      return value;
    };
    const crossing = change.includes("prompt");
    const old = execution(runId, "fixture/first", crossing ? savedContext : liveContext);
    const nextId = randomUUID();
    const current = execution(nextId, "fixture/second", liveContext);
    if (change !== "prompt only") {
      if (change !== "per turn to warm") old.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 300_000 };
      current.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 1_800_000 };
    }
    const binding = { companyId, agentId, sessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId: native.environmentLeaseId, remoteCwd: root, providerDigest: nativeSha256(old.provider), workspaceId: native.environmentLeaseId };
    const launch = { stateDirectory: root, binding, reattach: false, current: () => x,
      runnerArtifact: () => ({ version: "test", digest: sha("runner") }) };
    resolveRemoteProviderPackAuthority(launch).verified();
    const receipt = { providerPackDigest: x.digest, sourceRevision: x.payload.runnerSourceRevision,
      piProxySha256: x.payload.artifacts.piProxy!.sha256 };
    const select = (writer: string, digest: string) => resolveRemoteProviderPackAuthority({ ...launch,
      binding: { ...binding, providerDigest: nativeSha256(current.provider) }, retainProviderPack: true, current: () => y,
      coldPi: { runId: nextId, sourceRunId: runId, receipt, candidate: y },
      matchesSavedProviderDigest: hash => hash === nativeSha256(old.provider) &&
        piPackPredecessorMatches(old, current, writer, true, undefined, false, false, { piLegacyMcpDigest: digest }),
    });
    expect(() => select(randomUUID(), savedContext.mcp.digest)).toThrow(/authority/);
    if (crossing) expect(() => select(runId, "0".repeat(64))).toThrow(/authority/);
    const matches = (next: typeof current) => piPackPredecessorMatches(old, next, runId, true,
      undefined, false, false, { piLegacyMcpDigest: savedContext.mcp.digest });
    expect(matches({ ...current, binding: { ...current.binding, issueId: randomUUID() } })).toBe(false);
    expect(matches({ ...current, provider: old.provider })).toBe(false);
    expect(matches({ ...current, provider: { kind: "codex", model: "other", approvalPolicy: "never" } })).toBe(false);
    const changed = structuredClone(current);
    changed.runtimeContext.connectionInstructions = { text: "Other guidance", digest: sha("Other guidance").slice(7) };
    changed.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(changed.runtimeContext);
    expect(matches(changed)).toBe(false);
    const selected = select(runId, savedContext.mcp.digest);
    expect(selected.predecessor).toEqual({ runId, providerPackDigest: x.digest, successorDigest: y.digest });
    expect(selected.manifest.digest).toBe(y.digest);
    expect(await savedDigest(root)).toBe(x.digest);
    selected.verified();
    expect(await savedDigest(root)).toBe(y.digest);
  });

  it("WARM resume keeps pack X even when a declared verified successor Y is available", async () => {
    const first = await fixture.seedRun(randomUUID());
    const { db, runId, native } = first;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const stateDirectory = join(runtimeRoot, runId);
    await mkdir(stateDirectory);
    const x = await pack(join(stateDirectory, "x"), "old", "same");
    const y = await pack(join(stateDirectory, "y"), "updated", "same",
      [{ digest: x.digest, piRuntimeSha256: x.payload.pi_rpc!.runtime.sha256 }]);
    const binding = { companyId, agentId, sessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId: native.environmentLeaseId, remoteCwd: stateDirectory, providerDigest: sha("pi"), workspaceId: randomUUID() };
    const launch = { stateDirectory, binding, reattach: false, current: () => x,
      runnerArtifact: () => ({ version: "test", digest: sha("runner") }) };
    resolveRemoteProviderPackAuthority(launch).verified();
    const receipt = { schema: PI_PACK_ADMISSION_SCHEMA, stage: "session_admitted", authority: "core_verified_selection",
      companyId, agentId, runId, sessionId: binding.sessionId, runnerInstanceId: native.runnerInstanceId,
      runnerEnvironmentLeaseId: native.environmentLeaseId, providerPackDigest: x.digest,
      sourceRevision: x.payload.runnerSourceRevision, piProxySha256: x.payload.artifacts.piProxy!.sha256 };
    const state = { schema: "paperclip.native-provider-pack-admission-state.v1", admissionEpoch: randomUUID(), state: "verified" };
    await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", nativeSessionId: binding.sessionId,
      finishedAt: new Date(), runnerProfileJson: { nativeProviderPackAdmission: receipt, nativeProviderPackAdmissionState: state },
    }).where(eq(heartbeatRuns.id, runId));
    const admittedReceipt = { providerPackDigest: x.digest,
      piProxySha256: x.payload.artifacts.piProxy!.sha256, sourceRevision: x.payload.runnerSourceRevision };
    const coldPi = { runId: randomUUID(), sourceRunId: runId, receipt: admittedReceipt, candidate: y };
    const warm = resolveRemoteProviderPackAuthority({ ...launch, reattach: true, retainProviderPack: true,
      current: () => y, coldPi });
    expect(warm.manifest.digest, "WARM resume must keep pack X").toBe(x.digest);
    expect(warm.predecessor, "WARM resume must not take a successor pack").toBeUndefined();
    expect(await savedDigest(stateDirectory)).toBe(x.digest);
  }, 30_000);
});
