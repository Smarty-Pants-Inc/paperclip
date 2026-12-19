// #28243 refusal extension: run only after the original d385cf1c probe, with
// its private synthetic baseline and a fresh disposable database. No provider calls.
import { createHash } from "node:crypto";
import { canonicalNativeRuntimeContextDigest, parseNativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import { mkdir, readFile, realpath, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentTaskSessions, chatEndpoints, companies, companySecrets, createDb, emailEndpoints,
  heartbeatRuns, issues, startEmbeddedPostgresTestDatabase, toolApplications, toolConnections,
} from "@paperclipai/db";
import * as connectors from "../services/connector-runtime.js";
import { prepareConnectionInstructionDelivery } from "../services/connection-instructions.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { authorizationsForSelectedSource } from "../services/heartbeat/saved-context-authorization.fork.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { resolveAssignedConnectionInstructionsForRun } from "../services/native-runtime/assigned-mcp-tools.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { matchesRemoteWarmExecution } from "../services/native-runtime/native-session-executor.js";
import { nativeSessionProvidersMatch, nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { buildNativeRuntimeContext } from "../services/native-runtime/runtime-context.js";

// Stable IDs let each arm recreate the same assignment without sharing a database.
const id = (n: number) => `10000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const companyId = id(1), agentId = id(2), issueId = id(3), sessionId = id(4);
const model = "fixture/model";
const adapterConfig = { provider: "pi_rpc", model };
const adapterType = "paperclip_runner";
const providerThread = "connector-proof-thread";

type Db = ReturnType<typeof createDb>;
async function addInbox(db: Db, n: number) {
  const connectionId = id(10 + n), endpointId = id(20 + n);
  await db.insert(toolConnections).values({
    id: connectionId, companyId, applicationId: id(5), name: `Inbox ${n}`, uid: `inbox-${n}`,
    connectionPurpose: "channel", transport: "rest_api", authKind: "api_key", enabled: true, status: "active",
    config: { provider: "agentmail" }, credentialSecretRefs: [{ secretId: id(6), configPath: "credentials.apiKey" }],
  });
  await db.insert(chatEndpoints).values({
    id: endpointId, companyId, connectionId, assignedAgentId: agentId, provider: "agentmail",
    publicId: endpointId, status: "active", botExternalId: `inbox-${n}@example.invalid`,
    publicationMode: "explicit", externalExecutionPolicy: "agent",
  });
  await db.insert(emailEndpoints).values({ companyId, endpointId, receiveMode: "websocket" });
}

it("#28243 keeps both Pi admission gates across the connector delivery upgrade only for unchanged assignments", async () => {
  const phase = process.env.CONNECTOR_PROOF_PHASE;
  if (phase !== "save" && phase !== "compare") throw new Error("Specify save or compare on a disposable test tree");
  const root = await realpath(process.env.CONNECTOR_PROOF_ROOT ?? "missing-connector-proof-root");
  expect(dirname(root)).toBe(await realpath(tmpdir()));
  const state = join(root, "connector-baseline.json");
  const home = join(root, "home");
  if (phase === "save") await mkdir(home, { mode: 0o700 });
  expect(await realpath(home)).toBe(home);
  const previous = { PAPERCLIP_HOME: process.env.PAPERCLIP_HOME, PAPERCLIP_CONFIG: process.env.PAPERCLIP_CONFIG,
    PAPERCLIP_INSTANCE_ID: process.env.PAPERCLIP_INSTANCE_ID };
  const database = await startEmbeddedPostgresTestDatabase("connector-freshness-", { localOnly: true });
  try {
    process.env.PAPERCLIP_HOME = home;
    process.env.PAPERCLIP_CONFIG = join(home, "config.json");
    process.env.PAPERCLIP_INSTANCE_ID = "connector-proof";
    const db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Connector test", issuePrefix: "CFR" });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Connector agent",
      role: "engineer", adapterType, adapterConfig, runtimeConfig: {}, permissions: {} }).returning();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Connector conversation",
      status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: "connector-test", conversationState: "active" }).returning();
    await db.insert(toolApplications).values({ id: id(5), companyId, name: "AgentMail", applicationKey: "agentmail:proof", type: "chat", status: "active" });
    // The resolver checks active metadata only. There is no credential material or remote inbox.
    await db.insert(companySecrets).values({ id: id(6), companyId, key: "CONNECTOR_PROOF", name: "Connector proof" });
    const { getLatestAgentConfigRevision } = createHeartbeatRunState(db);
    const sessionCodec = getAdapterSessionCodec(adapterType);
    const hasResourceBlock = Object.hasOwn(connectors, "withConnectorResources");
    expect(hasResourceBlock).toBe(phase === "compare");

    const runScope = { companyId, agentId, scopeKind: "issue", issueId, nativeIssueId: issueId,
      runtimeMode: "native", invocationSource: "on_demand", contextSnapshot: { issueId } } as const;
    async function prepare(inbox: number, taskSession: typeof agentTaskSessions.$inferSelect | null, high = false) {
      const selection = high ? { piRpcThinkingLevel: "high" as const } : {};
      const [run] = await db.insert(heartbeatRuns).values({ ...runScope, status: "running" }).returning();
      const binding = { companyId, agentId, issueId, runId: run!.id };
      const assignments = await connectors.resolveConnectorAssignments(db, binding);
      expect(assignments.map(a => [a.key, a.resources.map(r => r.id)])).toEqual(inbox ? [["agentmail", [id(20 + inbox)]]] : []);
      const standing = await resolveAssignedConnectionInstructionsForRun(db, binding);
      const snapshot = hasResourceBlock ? connectors.withConnectorResources(standing, assignments) : standing;
      const skills = await connectors.applyConnectorSkills({ ...adapterConfig, ...selection }, [], assignments);
      const delivery = await connectors.prepareConnectorSkillDelivery(skills, adapterType);
      const context = { issueId, taskKey: issueId };
      const runtimeConfig = await prepareConnectionInstructionDelivery({ resolve: async () => snapshot,
        context, config: delivery.config, native: true });
      const runtimeSkillEntries = skills.paperclipRuntimeSkills;
      const prepared = await prepareHeartbeatSession(db, {
        agent: agent!, run: run!, getLatestAgentConfigRevision,
        task: { context, issueRef: issue!, issueContext: null, taskProjectContext: null, workspaceProjectContext: null,
          wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        config: { runtimeConfig, runtimeSkillEntries, agentIdentity: undefined, issueAssigneeOverrides: null,
          originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
          secretManifest: [], routineEnvContext: { env: null } },
        session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
          explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec },
        environment: { environmentResolution: { source: "default", environmentId: null }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
        workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      });
      const runtimeContext = await buildNativeRuntimeContext({ db, runId: run!.id, agent: agent!, runtimeConfig, runtimeSkillEntries, appTools: "live" });
      expect(runtimeContext.skills.map(skill => skill.runtimeName)).toEqual(inbox ? ["agentmail"] : []);
      const execution = buildNativeExecutionInput({ ...binding, normalizedSessionId: sessionId, provider: "pi_rpc", model, ...selection,
        conversationMode: true, taskPrompt: "Continue the conversation", runtimeContext,
        issue: { id: issueId, identifier: "CFR-1", title: issue!.title, description: null, workMode: "standard", conversationAgentId: agentId },
        workspace: { id: issueId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
        completionContract: { id: id(7), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Resume", criteria: [{ id: "reply", requirement: "Reply" }] } },
      });
      return { run: run!, prepared, execution };
    }

    const toolContract = nativeToolContractFingerprintForTarget("local", "pi_rpc", { liveApps: true });
    async function save(inbox: number) {
      const { run, prepared, execution } = await prepare(inbox, null);
      const params = attachPaperclipSessionMetadataToSessionParams({ sessionId }, prepared.configuredModel, prepared.sessionConfigMetadata);
      return { runId: run.id, params, execution, toolContract };
    }
    type Saved = Awaited<ReturnType<typeof save>>;
    async function check(label: string, saved: Saved, inbox: number, keep: boolean, checkpointKept = keep, high = false) {
      expect(saved.toolContract).toBe(toolContract);
      const source = { id: saved.runId, companyId, agentId, nativeSessionId: sessionId,
        runnerProfileJson: { nativeExecutionInput: saved.execution, nativeToolContractFingerprint: saved.toolContract,
          sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: providerThread, providerSessionId: providerThread,
            identity: { runId: saved.runId, sessionId, companyId, issueId, agentId }, pendingRuntimeRequests: [],
            terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" } } } };
      const [prior] = await db.insert(heartbeatRuns).values({ ...runScope, ...source, status: "succeeded" })
        .onConflictDoUpdate({ target: heartbeatRuns.id,
          set: { status: "succeeded", nativeSessionId: sessionId, runnerProfileJson: source.runnerProfileJson } }).returning();
      const [row] = await db.insert(agentTaskSessions).values({ companyId, agentId, taskKey: issueId, adapterType,
        lastRunId: saved.runId, sessionParamsJson: saved.params, sessionDisplayId: providerThread })
        .onConflictDoUpdate({ target: [agentTaskSessions.companyId, agentTaskSessions.agentId, agentTaskSessions.adapterType, agentTaskSessions.taskKey],
          set: { lastRunId: saved.runId, sessionParamsJson: saved.params } }).returning();
      const { prepared, execution } = await prepare(inbox, row!, high);
      const priorExecution = parseNativeExecutionInput(saved.execution);
      if (high) {
        expect(execution.provider).toMatchObject({ kind: "pi_rpc", piRpcThinkingLevel: "high" });
        expect(nativeSessionProvidersMatch(priorExecution.provider, execution.provider)).toBe(false);
        expect(nativeSessionProvidersMatch(priorExecution.provider, execution.provider, true)).toBe(checkpointKept);
      }
      const authorized = await authorizationsForSelectedSource(prepared, prior!, execution.runtimeContext.aggregateDigest);
      // Exercise the native gate independently, even if the session row already refused continuation.
      const rebound = rebindNativeSessionCheckpoint({ previousRun: prior!, currentExecution: execution, toolRefreshOnResume: true,
        allowPiConnectionNotice: authorized.connectionNoticeReplayed, allowPiSkillVersionChange: authorized.skillVersionsReplayed.length > 0 });
      const outcome = { reset: prepared.resetTaskSession, taskKept: prepared.taskResumeSessionId === sessionId,
        checkpointKept: rebound?.sessionId === providerThread,
        warm: matchesRemoteWarmExecution(priorExecution, execution, { toolRefreshOnResume: true, codeModeEnabled: false }) };
      console.info("connector-freshness", JSON.stringify({ phase, label, ...outcome,
        categories: prepared.sessionConfigFreshness.changedCategories,
        savedConfig: prepared.sessionConfigFreshness.storedFingerprint, nextConfig: prepared.sessionConfigFreshness.nextFingerprint,
        savedContext: saved.execution.runtimeContext.aggregateDigest, nextContext: execution.runtimeContext.aggregateDigest }));
      expect(outcome, label).toEqual({ reset: !keep, taskKept: keep, checkpointKept, warm: checkpointKept });
    }

    const baseline = phase === "compare" ? JSON.parse(await readFile(state, "utf8")) as { empty: Saved; assigned: Saved } : null;
    const empty = await save(0);
    await check("same build, no assignment", empty, 0, true);
    if (baseline) await check("upgrade, no assignment", baseline.empty, 0, true);
    await addInbox(db, 1);
    const assigned = await save(1);
    await check("same build, assigned", assigned, 1, true);
    await db.update(chatEndpoints).set({ status: "paused" }).where(eq(chatEndpoints.id, id(21)));
    await addInbox(db, 2);
    await check("same build, changed assignment", assigned, 2, false);
    if (baseline) {
      await check("upgrade, changed assignment", baseline.assigned, 2, false);
      await db.update(chatEndpoints).set({ status: "paused" }).where(eq(chatEndpoints.id, id(22)));
      await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, id(21)));
      // Same endpoint and connection IDs, only the provider-supplied resource label moves.
      await db.update(chatEndpoints).set({ botExternalId: "changed@example.invalid" }).where(eq(chatEndpoints.id, id(21)));
      await check("upgrade, changed label only", baseline.assigned, 1, false);
      await db.update(chatEndpoints).set({ botExternalId: "inbox-1@example.invalid" }).where(eq(chatEndpoints.id, id(21)));

      // The previous task row still matches. Present a valid, independently
      // parseable checkpoint with one extra character of standing guidance.
      const changed = structuredClone(baseline.assigned);
      const runtime = changed.execution.runtimeContext;
      const text = (runtime.connectionInstructions?.text ?? "") + "x";
      runtime.connectionInstructions = { text, digest: createHash("sha256").update(text).digest("hex") };
      runtime.aggregateDigest = canonicalNativeRuntimeContextDigest(runtime);
      parseNativeExecutionInput(changed.execution);
      await check("upgrade, changed saved guidance only", changed, 1, true, false);
      await check("upgrade, restored assignment and guidance", baseline.assigned, 1, true);
      await check("same build, legal level change", assigned, 1, true, true, true);
      // A parseable Pi provider that differs outside the two cross-turn choices.
      const different = structuredClone(baseline.assigned);
      const provider = different.execution.provider;
      if (provider.kind !== "pi_rpc" || provider.sessionContinuity !== "paperclip") throw new Error("Expected managed Pi continuity");
      delete provider.sessionContinuity;
      await check("upgrade, level plus incompatible provider change", different, 1, true, false, true);
      await check("upgrade, legal level change only", baseline.assigned, 1, true, true, true);
    } else {
      await writeFile(state, JSON.stringify({ empty, assigned }), { flag: "wx", mode: 0o600 });
    }
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    await database.cleanup();
  }
}, 120_000);
