import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { isDeepStrictEqual, promisify } from "node:util";
import { and, eq, isNull } from "drizzle-orm";
import {
  createDb, agents, agentTaskSessions, companies, companyMemberships, completionContracts, connectionGrants, environmentLeases, environments, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations, nativeRunResults, plugins, secretAccessEvents, toolApplications, toolConnections, toolInvocations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { prepareSshConversationState } from "@paperclipai/adapter-utils/ssh-conversation-state";
import { managedAiSessionFingerprintConfig as stockFingerprintConfig } from "@paperclipai/adapter-utils/managed-ai-runtime-env";
import { aiConnectionService } from "../services/ai-connections.js";
import { managedAiSessionFingerprintConfig, prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { aiConnectionSessionCompatibilityInputs, managedAiSessionIdentityCompatible } from "../services/ai-connection-session.js";
import { PaperclipControlPlanePort, type PaperclipControlPlaneBinding } from "../services/native-runtime/paperclip-control-plane-port.js";
import type { NativeTaskSessionPublicationContext } from "../services/native-runtime/native-task-session-publication.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import type { PersistedNativeSession } from "../vendor/paperclip-runner/index.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import {
  managedAiTaskSessionCompatible, sharedAudienceForSave, suspendedManagedAiAccountCompatible,
} from "../services/managed-ai-session-personal-use.js";
import { secretService } from "../services/secrets.js";
import { trackedNativeSession } from "./helpers/tracked-native-session.js";
import { toolAccessService } from "../services/tool-access.js";
import { resolveGitHubAppCredential } from "../services/github-app-credentials.js";
import { acceptSteeredIdentity, initializeRunIdentity, prepareSteeredIdentity } from "../services/run-identity.js";
import { readyPortableTaskSource, reconcilePluginTaskAdmission } from "../services/plugin-task-ownership.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { environmentRunOrchestrator } from "../services/environment-run-orchestrator.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";

// Leak and compatibility REDs for the shared (organization) AI identity, one per path the reviews found.
// Real Postgres and real product functions; PARTIAL: no adapter, provider or Runner runs. Each case states what
// the product must do; at 85bb86f7 the identity check lets the conversation continue where it must reset, or
// refuses where it must keep. Where a path ends at GitHub, the stored credential is not a usable header or key,
// so the request fails locally after the credential read, with no network call.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
const companyId = randomUUID();
const agentId = randomUUID();
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
const run = promisify(execFile);

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-shared-grant-leaks-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "shared-grant-leaks");
  database = await startEmbeddedPostgresTestDatabase("paperclip-shared-grant-leaks-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Shared grant leaks", issuePrefix: "SGL" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Nova", adapterType: "claude_local" });
  await db.insert(companyMemberships).values(["alice", "bob"].map(principalId =>
    ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "admin" })));
}, 90_000);
afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); if (home) await rm(home, { recursive: true, force: true }); });

/**
 * The task session as the run's completion saves it: the identity as session-preparation.ts records it, and the
 * audience record (run-completion.ts) through the same attach step (workspaces.ts). A fresh conversation.
 */
async function savedBy(runId: string, runtime: Runtime, _person: string, company = companyId) {
  return attachPaperclipSessionMetadataToSessionParams({ sessionId: `thread-${runId}` }, null,
    { aiCredentialIdentity: runtime.sessionIdentity } as never,
    await sharedAudienceForSave(db, { companyId: company, runId, carry: { continued: false, previous: null } }));
}

/**
 * The session decision as the product makes it (session-preparation.ts); a Runner run (its reads counted) placed on the
 * host unless `portableTask`.
 */
async function decision(saved: Record<string, unknown> | null, lastRunId: string, runtime: Runtime, responsibleUserId: string | null,
  company = companyId, explicitResume: { runId: string | null } | null = null, portableTask = false) {
  return managedAiTaskSessionCompatible(db, { companyId: company, responsibleUserId, sessionParams: saved, lastRunId,
    managedAiRuntime: runtime, explicitResume, portableTask, readsCounted: true, ...await trackedNativeSession(db, lastRunId),
  } as Parameters<typeof managedAiTaskSessionCompatible>[1]);
}
async function continues(saved: Record<string, unknown> | null, lastRunId: string, runtime: Runtime, responsibleUserId: string | null,
  company = companyId, explicitResume: { runId: string | null } | null = null) {
  return (await decision(saved, lastRunId, runtime, responsibleUserId, company, explicitResume)).compatible;
}

/**
 * A native run published through the real accepted-result path (PaperclipControlPlanePort.checkpointSession ->
 * native-task-session-publication.ts), with the publication context heartbeat prepares for an organization grant:
 * the identity session-preparation.ts records and the continued conversation's carry (a fresh one here).
 */
async function publishedBy(input: { company: string; agent: string; person: string; runtime: Runtime; steerBy?: string; failed?: true }) {
  // A failed turn whose result was accepted is published from the same checkpoint (native-task-session-publication.ts).
  const terminal = input.failed ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const, runTerminalState: "failed" as const }
    : CONTROL_PLANE_CONFORMANCE_TERMINAL;
  const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), contractId = randomUUID(), runner = randomUUID(), control = randomUUID();
  await db.insert(issues).values({ id: issueId, companyId: input.company, title: "Published", status: "in_progress", assigneeAgentId: input.agent });
  await db.insert(completionContracts).values({ id: contractId, companyId: input.company, issueId, revision: 1,
    schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
    completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    contractJson: { revision: "standalone-v1", objective: "Conformance", criteria: [{ id: "objective", requirement: "Complete" }] },
    canonicalSha256: `published-${contractId}`, createdByActorType: "system", createdByActorId: "test" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId: input.company, agentId: input.agent, status: "running", runtimeMode: "native",
    invocationSource: "on_demand", responsibleUserId: input.person, nativeIssueId: issueId, issueId, nativeSessionId: sessionId,
    runnerInstanceId: runner, completionContractId: contractId, completionContractSha256: `published-${contractId}`,
    startedAt: new Date(Date.now() - 2_000), contextSnapshot: { issueId }, runnerProfileJson: {} });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  await initializeRunIdentity(db, { companyId: input.company, runId, responsibleUserId: input.person, issueId, cause: "wake" });
  if (input.steerBy) {
    const [comment] = await db.insert(issueComments).values({ companyId: input.company, issueId, body: "steer", authorUserId: input.steerBy }).returning();
    await db.transaction(async tx => {
      const pending = await prepareSteeredIdentity(tx as never, { companyId: input.company, runId, messageId: comment!.id, issueId });
      await acceptSteeredIdentity(tx as never, pending);
    });
  }
  const owner = { companyId: input.company, issueId, runId, authorityRunId: runId, bootId: "published-boot", generation: 1, leaseOwner: "published-owner" };
  await db.insert(nativeRunFinalizations).values({ runId, companyId: input.company, issueId, phase: "observed",
    controllerBootId: owner.bootId, controllerGeneration: owner.generation, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
  const binding: PaperclipControlPlaneBinding = { companyId: input.company, agentId: input.agent, issueId, runId, sessionId,
    completionContractId: contractId, completionContractSha256: `published-${contractId}`, sourceInstanceId: runner, controlPlaneSourceInstanceId: control };
  const context = { taskKey: issueId, adapterType: "claude_local",
    sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ cwd: "/working" }, null,
      { aiCredentialIdentity: input.runtime.sessionIdentity } as never),
    sharedAudience: { continued: false, previous: null } } as NativeTaskSessionPublicationContext;
  const snapshot: PersistedNativeSession = { backendKind: "mock", sessionId, identity: { companyId: input.company, agentId: input.agent, issueId, runId, sessionId },
    providerSessionId: "provider-thread", activeTurnId: null, pendingRuntimeRequests: [], goal: null,
    semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal };
  const port = new PaperclipControlPlanePort(db, binding, { taskSessionPublication: context, taskSessionPublicationOwner: owner });
  await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: snapshot.identity, sourceInstanceId: runner });
  await new PaperclipControlPlanePort(db, binding).completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
    terminal, turnId: "published-turn" });
  await db.insert(agentTaskSessions).values({ companyId: input.company, agentId: input.agent, adapterType: "claude_local", taskKey: issueId,
    goalSourceId: `${runner}:${runId}`, goalSourceCursor: 4 });
  await port.checkpointSession(snapshot);
  const [row] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.company), eq(agentTaskSessions.taskKey, issueId)));
  const [published] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  return { row: row!, runId, outcome: (published?.profile?.nativeTaskSessionPublication as { outcome?: string } | undefined)?.outcome };
}

/** The identity the build before the shared identity computed for this runtime's grant and person. */
const personForm = (identity: string, person: string) => identity.replace(/^([^:]+):[^:]+:/, `$1:${person}:`);

describe("shared AI connection: personal-data and compatibility REDs", () => {
  let shared: { connectionId: string; grantId: string };
  const runtimes: Runtime[] = [];
  const prepare = async (responsibleUserId: string) => {
    const runtime = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId, adapterType: "claude_local",
      binding: { provider: "anthropic", method: "api_key", mode: "shared", ...shared } as never, config: {} });
    runtimes.push(runtime);
    return runtime;
  };
  const sessionRun = async (responsibleUserId: string, sessionId: string, extra: Record<string, unknown> = {}) => {
    const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "succeeded",
      responsibleUserId, sessionIdBefore: sessionId, sessionIdAfter: sessionId, contextSnapshot: {}, ...extra }).returning();
    return row!;
  };
  /** A's own credential: a real user secret, a value that cannot become an HTTP header or a private key. */
  /** A person's own value (a user-scope secret), as My secrets -> Set value writes it. */
  const personalSecret = async (company: string, person: string, key: string) => {
    const vault = secretService(db);
    const definition = await vault.createUserSecretDefinition(company, { key, name: key, provider: "local_encrypted" }, { userId: person });
    const value = await vault.createCurrentUserSecretValue(company, person, { definitionId: definition.id, value: `${person}-private\nnot-a-header` }, { userId: person });
    return { definitionId: definition.id, definitionKey: key, secretId: (value as { id: string }).id };
  };
  const alicesSecret = (key: string) => personalSecret(companyId, "alice", key);
  /** The connection's declaration of that user secret, as connecting a personal account writes it. */
  const declare = (connectionId: string, definitionKey: string, configPath: string) => secretService(db)
    .syncUserSecretDeclarationsForTarget(companyId, { targetType: "tool_connection", targetId: connectionId },
      [{ definitionKey, configPath, envKey: "GITHUB_CREDENTIAL" }]);
  const githubConnection = async (name: string, methodConfig?: Record<string, unknown>) => {
    const [app] = await db.insert(toolApplications).values({ companyId, name, type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id, name, uid: name, status: "active",
      enabled: true, transport: "mcp_remote", authKind: "api_key", credentialPolicy: "per_user",
      config: methodConfig ? { sourceTemplateKey: "github", connectionMethodKey: "app-installation", methodConfig } : { sourceTemplateKey: "github" } }).returning();
    return connection!;
  };

  beforeAll(async () => {
    shared = await aiConnectionService(db).save(companyId, "alice", { provider: "anthropic", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
  });
  afterAll(async () => { for (const runtime of runtimes) await runtime.cleanup(); });

  it("RED 1, discovery: A's repository listing reads A's own GitHub token; B must start a new conversation", async () => {
    const sessionId = `thread-${randomUUID()}`;
    const aRun = await sessionRun("alice", sessionId);
    const secret = await alicesSecret(`github-pat-${randomUUID().slice(0, 8)}`);
    const connection = await githubConnection(`alice-github-${randomUUID().slice(0, 8)}`);
    await declare(connection.id, secret.definitionKey, "credentials.authorization");
    await db.insert(connectionGrants).values({ companyId, connectionId: connection.id, kind: "user", subjectUserId: "alice",
      credentialSecretRefs: [{ secretId: secret.secretId, configPath: "credentials.authorization", versionSelector: "latest" }] });
    // list_project_repositories, as A's run calls it (routes/projects.ts passes the viewer only).
    const listed = await toolAccessService(db).listProjectRepositories(companyId, "alice");
    const read = await db.select().from(secretAccessEvents).where(and(eq(secretAccessEvents.secretId, secret.secretId),
      eq(secretAccessEvents.outcome, "success")));
    const a = await prepare("alice");
    const b = await prepare("bob");
    const observed = { aliceTokenRead: read.length > 0, readCarriesRun: read.some(row => row.heartbeatRunId !== null),
      listingTried: listed.connectionCount, bContinues: await continues(await savedBy(aRun.id, a, "alice"), aRun.id, b, "bob") };
    console.log("OBS discovery", JSON.stringify(observed));
    expect(observed.aliceTokenRead).toBe(true);
    expect(observed.bContinues).toBe(false);
  });

  it("RED 2, GitHub App broker: A's own App key is read for A's run (cache hits too); B must start a new conversation", async () => {
    const sessionId = `thread-${randomUUID()}`;
    const aRun = await sessionRun("alice", sessionId);
    const secret = await alicesSecret(`github-app-key-${randomUUID().slice(0, 8)}`);
    const connection = await githubConnection(`alice-app-${randomUUID().slice(0, 8)}`,
      { appId: "123", installationId: "456", repositories: "org/private", permissionProfile: "read" });
    await declare(connection.id, secret.definitionKey, "credentials.privateKey");
    const [grant] = await db.insert(connectionGrants).values({ companyId, connectionId: connection.id, kind: "user", subjectUserId: "alice",
      status: "active", credentialSecretRefs: [{ secretId: secret.secretId, configPath: "credentials.privateKey", versionSelector: "latest" }] }).returning();
    const outcome = await resolveGitHubAppCredential(db, connection, grant!).then(() => "token", (error: Error) => error.message);
    const read = await db.select().from(secretAccessEvents).where(and(eq(secretAccessEvents.secretId, secret.secretId),
      eq(secretAccessEvents.outcome, "success")));
    const a = await prepare("alice");
    const b = await prepare("bob");
    const observed = { outcome, aliceKeyRead: read.length > 0, readCarriesRun: read.some(row => row.heartbeatRunId !== null),
      bContinues: await continues(await savedBy(aRun.id, a, "alice"), aRun.id, b, "bob") };
    console.log("OBS github-app", JSON.stringify(observed));
    expect(observed.aliceKeyRead).toBe(true);
    expect(observed.bContinues).toBe(false);
  });

  it("RED 3, Steer: A's run calls a tool on A's own connection, B steers that run; B must start a new conversation", async () => {
    const sessionId = `thread-${randomUUID()}`;
    const [issue] = await db.insert(issues).values({ companyId, title: "Steered", status: "in_progress", assigneeAgentId: agentId }).returning();
    const steered = await sessionRun("alice", sessionId, { status: "running", nativeIssueId: issue!.id, contextSnapshot: { issueId: issue!.id } });
    await initializeRunIdentity(db, { companyId, runId: steered.id, responsibleUserId: "alice", issueId: issue!.id, cause: "wake" });
    const connection = await githubConnection(`alice-notion-${randomUUID().slice(0, 8)}`);
    await db.insert(connectionGrants).values({ companyId, connectionId: connection.id, kind: "user", subjectUserId: "alice", credentialSecretRefs: [] });
    // The gateway's record of A's private tool call: run and connection, not the grant it used.
    await db.insert(toolInvocations).values({ companyId, agentId, runId: steered.id, connectionId: connection.id,
      toolName: "read_private_page", status: "succeeded", policyDecision: "allow" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, body: "steer", authorUserId: "bob" }).returning();
    await db.transaction(async tx => {
      const pending = await prepareSteeredIdentity(tx as never, { companyId, runId: steered.id, messageId: comment!.id, issueId: issue!.id });
      await acceptSteeredIdentity(tx as never, pending);
    });
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, steered.id));
    const a = await prepare("alice");
    const b = await prepare("bob");
    const observed = { responsibleAfterSteer: after!.responsibleUserId,
      bContinues: await continues(await savedBy(steered.id, a, "alice"), steered.id, b, "bob") };
    console.log("OBS steer", JSON.stringify(observed));
    expect(observed.responsibleAfterSteer).toBe("bob");
    expect(observed.bContinues).toBe(false);
  });

  it("RED 4, portable plug-in task: the same writer's retained task saved before the change must still be handed off", async () => {
    const a = await prepare("alice");
    const saved = personForm(a.sessionIdentity, "alice");
    const sourceId = randomUUID(), targetId = randomUUID(), runId = randomUUID();
    const identity = { runnerInstanceId: "runner-1", environmentLeaseId: sourceId, runId, normalizedSessionId: "session-1",
      turnId: "turn-1", itemId: "item-1" };
    const operation = { kind: "ensure_ownership", operationId: randomUUID(), identity, sourceTaskId: "task-source",
      sourceGeneration: "1", targetGeneration: "2", policy: "ordinary" };
    const claim = { targetLeaseId: targetId, sourceLeaseId: sourceId, operation };
    await db.insert(environmentLeases).values([
      { id: sourceId, companyId, status: "released", provider: "plugin-runner", providerLeaseId: "task-source",
        metadata: { providerMetadata: { ownershipGeneration: "1" }, portableTaskSuccessor: claim, runnerTaskAccountIdentity: saved } },
      { id: targetId, companyId, status: "active", provider: "plugin-runner", providerLeaseId: "task-target",
        metadata: { providerMetadata: { ownershipGeneration: "2" }, portableTaskPredecessor: claim, portableTaskOwnershipReady: true } },
    ]);
    // native-session-executor.ts passes the run's account identity (its session identity) to this check.
    const outcome = await readyPortableTaskSource(db, companyId, targetId, identity, { accountIdentity: a.sessionIdentity })
      .then(source => source ? "handed_off" : "none", (error: Error) => error.message);
    console.log("OBS portable", JSON.stringify({ outcome, saved: saved.split(":")[1], now: a.sessionIdentity.split(":")[1] }));
    expect(outcome).toBe("handed_off");
  });

  it("RED 5, SSH CLI conversation: the same writer's saved conversation scope must still resume", async () => {
    const a = await prepare("alice");
    const remoteRoot = await mkdtemp(path.join(home, "ssh-root-"));
    // The adapters pass the managed account's session identity (claude-local and codex-local execute.ts).
    const state = (accountIdentity: string, savedScope: unknown, savedConversationId: unknown) => prepareSshConversationState({
      adapterKey: "claude-local", preserve: ["projects"], remoteRoot, companyId, agentId, accountIdentity,
      executionIdentity: { host: "fixture" }, runId: randomUUID(), savedScope, savedConversationId,
      run: async command => { await run("sh", ["-c", command]); },
    });
    const before = await state(personForm(a.sessionIdentity, "alice"), null, null);
    const now = await state(String((a.config.managedAiConnection as Record<string, unknown>).sessionIdentity), before.scope, before.conversationId);
    const observed = { resumes: now.canResume, sameHome: now.home === before.home };
    console.log("OBS ssh", JSON.stringify(observed));
    expect(observed).toEqual({ resumes: true, sameHome: true });
  });

  // Every surface other than the task session row keeps the person-named form the build before used for every person.
  it("RED 6, rollback: what this build saves on every surface it shares with the build before is what that build reads, for its own writer", async () => {
    const a = await prepare("alice");
    // The build before: identities named the person, and the check is exact (or the epoch-0 token form).
    const previous = { session: personForm(a.sessionIdentity, "alice"), credential: personForm(a.identity, "alice") };
    const managed = a.config.managedAiConnection as Record<string, unknown>;
    const previousConfig = { ...a.config, managedAiConnection: { ...managed, identity: previous.credential, sessionIdentity: previous.session } };
    const observed = {
      // The task session row: the saved identity (session-preparation.ts) and the settings fingerprint.
      resumesAfterRollback: managedAiSessionIdentityCompatible(a.sessionIdentity, previous.session, previous.credential),
      sameFingerprintInput: isDeepStrictEqual(managedAiSessionFingerprintConfig(a.config, a.home), stockFingerprintConfig(previousConfig, a.home)),
      // The managed SSH ACP and CLI scopes, the plug-in task and environment-task runtime, and a suspended run's saved account all read these.
      runtimeIdentities: [a.identity, a.sessionIdentity, managed.identity, managed.sessionIdentity].map(value => String(value).split(":")[1]),
    };
    console.log("OBS rollback", JSON.stringify(observed));
    expect(observed).toEqual({ resumesAfterRollback: true, sameFingerprintInput: true, runtimeIdentities: ["alice", "alice", "alice", "alice"] });
  });

  it("RED 7, mid-turn: a native run suspended under B must not resume as A", async () => {
    // A holds a personal credential of her own in this case, whatever ran before it.
    await alicesSecret(`mid-turn-${randomUUID().slice(0, 8)}`);
    const a = await prepare("alice");
    // heartbeat/execution-configuration.ts compares the run's saved account with this runtime, as here.
    const savedUnderBob = personForm(a.sessionIdentity, "bob");
    const observed = { resumesAsAlice: await suspendedManagedAiAccountCompatible(db, { companyId, saved: { sessionIdentity: savedUnderBob },
      managedAiRuntime: a, responsibleUserId: "alice", since: new Date(0) }) };
    console.log("OBS mid-turn", JSON.stringify(observed));
    expect(observed.resumesAsAlice).toBe(false);
  });

  /** A company where no one holds a personal credential, with its shared AI connection. */
  const cleanCompany = async () => {
    const company = randomUUID(), agent = randomUUID();
    await db.insert(companies).values({ id: company, name: "No personal credentials", issuePrefix: `N${company.slice(0, 6)}` });
    await db.insert(agents).values({ id: agent, companyId: company, name: "Vega", adapterType: "claude_local" });
    await db.insert(companyMemberships).values(["carol", "dave", "erin"].map(principalId =>
      ({ companyId: company, principalId, principalType: "user", status: "active", membershipRole: "admin" })));
    const connection = await aiConnectionService(db).save(company, "carol", { provider: "anthropic", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared-2", agentIds: [], allAgents: true }, "fixture-shared-2");
    const runtime = async (responsibleUserId: string) => {
      const prepared = await prepareManagedAiRuntime(db, { companyId: company, agentId: agent, responsibleUserId, adapterType: "claude_local",
        binding: { provider: "anthropic", method: "api_key", mode: "shared", ...connection } as never, config: {} });
      runtimes.push(prepared);
      return prepared;
    };
    return { company, agent, runtime };
  };

  it("POSITIVE: in a company where no one holds a personal credential, another person continues the conversation", async () => {
    const { company, agent, runtime } = await cleanCompany();
    const [carolsRun] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, invocationSource: "on_demand",
      status: "succeeded", responsibleUserId: "carol", contextSnapshot: {} }).returning();
    const c = await runtime("carol"), d = await runtime("dave");
    const saved = await savedBy(carolsRun!.id, c, "carol", company);
    const observed = {
      daveContinues: await continues(saved, carolsRun!.id, d, "dave", company),
      carolContinues: await continues(saved, carolsRun!.id, c, "carol", company),
      // The same conversation once a stale record names an earlier run: no evidence, so dave starts over.
      daveContinuesOnStaleRecord: await continues(saved, randomUUID(), d, "dave", company),
    };
    console.log("OBS positive", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: true, carolContinues: true, daveContinuesOnStaleRecord: false });
  });

  describe("round 2: one RED per reader finding on aca7c9b8", () => {
    it("A1/B1: the row the native publication writes carries the record, so another person continues a clean conversation", async () => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      const published = await publishedBy({ company, agent, person: "carol", runtime: c });
      const observed = { outcome: published.outcome, lastRunId: published.row.lastRunId === published.runId,
        record: (published.row.sessionParamsJson as Record<string, unknown> | null)?.paperclipSharedAudience ?? null,
        daveContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, d, "dave", company) };
      console.log("OBS published-clean", JSON.stringify(observed));
      expect(observed).toEqual({ outcome: "published", lastRunId: true,
        record: { version: 4, runId: published.runId, persons: ["carol"], historyKnown: true, personScopedReads: false }, daveContinues: true });
    });

    // After alice's accepted Steer the turn acts as alice, so its later reads may use her personal credential: it is her turn, so alice, whose own
    // Steer was accepted, continues it, and no one else does, not even its writer.
    it("A1/B1: a published turn steered by a person who holds a personal credential never continues for anyone else, its writer included", async () => {
      await alicesSecret(`steer-${randomUUID().slice(0, 8)}`);
      const a = await prepare("alice");
      const published = await publishedBy({ company: companyId, agent: agentId, person: "bob", runtime: await prepare("bob"), steerBy: "alice" });
      const bob = await prepare("bob");
      const observed = { outcome: published.outcome,
        persons: [...(((published.row.sessionParamsJson as Record<string, unknown> | null)?.paperclipSharedAudience as { persons?: string[] } | undefined)?.persons ?? [])].sort(),
        bobContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, bob, "bob"),
        aliceContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, a, "alice") };
      console.log("OBS published-steer", JSON.stringify(observed));
      expect(observed).toEqual({ outcome: "published", persons: ["alice", "bob"], bobContinues: false, aliceContinues: true });
    });

    it("A1/B1, failed result: the row published with an accepted failed result carries the record, so another person continues", async () => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      const published = await publishedBy({ company, agent, person: "carol", runtime: c, failed: true });
      const observed = { outcome: published.outcome, lastRunId: published.row.lastRunId === published.runId,
        record: (published.row.sessionParamsJson as Record<string, unknown> | null)?.paperclipSharedAudience ?? null,
        daveContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, d, "dave", company) };
      expect(observed).toEqual({ outcome: "published", lastRunId: true,
        record: { version: 4, runId: published.runId, persons: ["carol"], historyKnown: true, personScopedReads: false }, daveContinues: true });
    });

    it("A1/B1, failed result: a failed turn steered by a person who holds a personal credential never continues for anyone else", async () => {
      await alicesSecret(`steer-failed-${randomUUID().slice(0, 8)}`);
      const a = await prepare("alice");
      const published = await publishedBy({ company: companyId, agent: agentId, person: "bob", runtime: await prepare("bob"), steerBy: "alice",
        failed: true });
      const bob = await prepare("bob");
      const observed = { outcome: published.outcome,
        persons: [...(((published.row.sessionParamsJson as Record<string, unknown> | null)?.paperclipSharedAudience as { persons?: string[] } | undefined)?.persons ?? [])].sort(),
        bobContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, bob, "bob"),
        aliceContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, a, "alice") };
      expect(observed).toEqual({ outcome: "published", persons: ["alice", "bob"], bobContinues: false, aliceContinues: true });
    });

    it("B2: a Resume of another person's earlier run is judged on that run, never on the task session row's clean record", async () => {
      const { company, agent, runtime } = await cleanCompany();
      const [carolsRun] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, invocationSource: "on_demand",
        status: "failed", responsibleUserId: "carol", contextSnapshot: {} }).returning();
      const [erinsRun] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, invocationSource: "on_demand",
        status: "succeeded", responsibleUserId: "erin", contextSnapshot: {} }).returning();
      const d = await runtime("dave");
      // The row is erin's clean conversation; dave resumes carol's older run instead.
      const row = await savedBy(erinsRun!.id, await runtime("erin"), "erin", company);
      const observed = {
        resumeOfCarol: await continues(row, erinsRun!.id, d, "dave", company, { runId: carolsRun!.id }),
        rowForDave: await continues(row, erinsRun!.id, d, "dave", company),
        resumeOfOwn: await continues(await savedBy(erinsRun!.id, d, "dave", company), erinsRun!.id, d, "dave", company, { runId: carolsRun!.id }),
      };
      console.log("OBS explicit-resume", JSON.stringify(observed));
      // A Resume over the person's own row is exactly the build before's (own continuity is never narrowed).
      expect(observed).toEqual({ resumeOfCarol: false, rowForDave: true, resumeOfOwn: true });
    });

    it("A2/B3: a suspended turn never resumes for another person, even in a company with no personal credentials", async () => {
      const { company, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      const observed = {
        dave: await suspendedManagedAiAccountCompatible(db, { companyId: company, saved: { sessionIdentity: c.sessionIdentity },
          managedAiRuntime: d, responsibleUserId: "dave", since: new Date(0) }),
        carol: await suspendedManagedAiAccountCompatible(db, { companyId: company, saved: { sessionIdentity: c.sessionIdentity },
          managedAiRuntime: c, responsibleUserId: "carol", since: new Date(0) }),
      };
      console.log("OBS suspended", JSON.stringify(observed));
      expect(observed).toEqual({ dave: false, carol: true });
    });

    it("A3/B4: the writer's own session keeps its settings-fingerprint alternatives (pool adoption, the legacy token form)", async () => {
      const { company, runtime } = await cleanCompany();
      const c = await runtime("carol");
      const stored = personForm(c.sessionIdentity, "carol");
      const decided = await decision({ paperclipAiCredentialIdentity: stored }, randomUUID(), c, "carol", company);
      // As session-preparation.ts passes them, for a router (pool) binding of the same account.
      const candidates = aiConnectionSessionCompatibilityInputs({
        effectiveAdapterConfig: c.config, agentRuntimeConfig: {}, agentConfigRevision: null, issueOverrides: null, originalIssueOverrides: null,
        binding: { provider: "anthropic", method: "api_key", mode: "shared" } as never, router: true, storedIdentity: stored,
        sessionIdentity: c.sessionIdentity, credentialIdentity: c.identity, revisions: [], sharedGrantMigration: decided.sharedGrantMigration,
      });
      const observed = { compatible: decided.compatible, candidates: candidates.length > 0 };
      console.log("OBS own-candidates", JSON.stringify(observed));
      expect(observed).toEqual({ compatible: true, candidates: true });
    });
  });

  describe("round 3: one RED per reader finding on 720ffcf0", () => {
    it("(1)/(d): a personal value removed during the turn still keeps the next person out", async () => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      // Carol's own discovery-style value, then My secrets -> Remove your value before her turn is published.
      const secret = await personalSecret(company, "carol", `discovery-${randomUUID().slice(0, 8)}`);
      await secretService(db).removeCurrentUserSecretValue(company, "carol", secret.secretId);
      const published = await publishedBy({ company, agent, person: "carol", runtime: c });
      const observed = { outcome: published.outcome,
        daveContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, d, "dave", company),
        carolContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, c, "carol", company) };
      console.log("OBS removed-value", JSON.stringify(observed));
      expect(observed).toEqual({ outcome: "published", daveContinues: false, carolContinues: true });
    });

    it("(a): a personal grant deleted with its connection (ON DELETE CASCADE) still keeps the next person out", async () => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      const [app] = await db.insert(toolApplications).values({ companyId: company, name: "Notion", type: "mcp_http" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId: company, applicationId: app!.id, name: "Notion", uid: `notion-${randomUUID().slice(0, 8)}`,
        status: "active", enabled: true, transport: "mcp_remote", authKind: "api_key", credentialPolicy: "per_user", config: {} }).returning();
      await db.insert(connectionGrants).values({ companyId: company, connectionId: connection!.id, kind: "user", subjectUserId: "carol", credentialSecretRefs: [] });
      // The connection goes, and its grants with it, before carol's turn is published.
      await db.delete(toolConnections).where(eq(toolConnections.id, connection!.id));
      const published = await publishedBy({ company, agent, person: "carol", runtime: c });
      const observed = { grantsLeft: (await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connection!.id))).length,
        daveContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, d, "dave", company) };
      console.log("OBS cascade", JSON.stringify(observed));
      expect(observed).toEqual({ grantsLeft: 0, daveContinues: false });
    });

    it("(2): the same writer keeps a completed turn after a clean handoff, whatever personal value it sets later", async () => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      const carolsTurn = await publishedBy({ company, agent, person: "carol", runtime: c });
      expect(await continues(carolsTurn.row.sessionParamsJson, carolsTurn.row.lastRunId!, d, "dave", company)).toBe(true);
      // Dave's turn continued carol's conversation: his save carries her record forward.
      const [davesRun] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, invocationSource: "on_demand",
        status: "succeeded", responsibleUserId: "dave", contextSnapshot: {} }).returning();
      const davesSave = attachPaperclipSessionMetadataToSessionParams({ sessionId: "thread" }, null, { aiCredentialIdentity: d.sessionIdentity } as never,
        await sharedAudienceForSave(db, { companyId: company, runId: davesRun!.id, carry: { continued: true,
          previous: (carolsTurn.row.sessionParamsJson as Record<string, unknown>).paperclipSharedAudience as never } }));
      // Dave sets an unrelated value of his own, then comments again.
      await personalSecret(company, "dave", `unrelated-${randomUUID().slice(0, 8)}`);
      const d2 = await runtime("dave");
      const observed = { persons: [...((davesSave!.paperclipSharedAudience as { persons: string[] }).persons)].sort(),
        daveContinues: await continues(davesSave, davesRun!.id, d2, "dave", company),
        carolContinues: await continues(davesSave, davesRun!.id, c, "carol", company) };
      console.log("OBS same-writer", JSON.stringify(observed));
      expect(observed).toEqual({ persons: ["carol", "dave"], daveContinues: true, carolContinues: false });
    });
  });
  describe("round 4: an organization grant limited to named people is as private as a personal one", () => {
    /** An organization grant on a data connection, its audience set through Connections -> Audience (grants.ts). */
    const audienceGrant = async (company: string, members: string[]) => {
      const [app] = await db.insert(toolApplications).values({ companyId: company, name: "Notion", type: "mcp_http" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId: company, applicationId: app!.id, name: "Notion", uid: `notion-${randomUUID().slice(0, 8)}`,
        status: "active", enabled: true, transport: "mcp_remote", authKind: "api_key", credentialPolicy: "shared", config: {} }).returning();
      const [grant] = await db.insert(connectionGrants).values({ companyId: company, connectionId: connection!.id, kind: "organization", credentialSecretRefs: [] }).returning();
      await toolAccessService(db).replaceConnectionGrantMembers(connection!.id, grant!.id, members);
      return { connectionId: connection!.id, grantId: grant!.id };
    };
    const carolThenDave = async (setUp: (company: string) => Promise<unknown>) => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), d = await runtime("dave");
      await setUp(company);
      const published = await publishedBy({ company, agent, person: "carol", runtime: c });
      return { daveContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, d, "dave", company),
        carolContinues: await continues(published.row.sessionParamsJson, published.row.lastRunId!, c, "carol", company) };
    };

    it("a member of a limited audience: the next person must start a new conversation; a grant limited to someone else does not stop it", async () => {
      const observed = {
        carolInAudience: await carolThenDave(company => audienceGrant(company, ["carol"])),
        erinOnly: await carolThenDave(company => audienceGrant(company, ["erin"])),
      };
      console.log("OBS audience", JSON.stringify(observed));
      expect(observed).toEqual({ carolInAudience: { daveContinues: false, carolContinues: true },
        erinOnly: { daveContinues: true, carolContinues: true } });
    });

    it("removed from the audience (the replacement deletes the row) or the grant deleted with its audience: the next person is still kept out", async () => {
      const observed = {
        replaced: await carolThenDave(async company => {
          const grant = await audienceGrant(company, ["carol"]);
          await toolAccessService(db).replaceConnectionGrantMembers(grant.connectionId, grant.grantId, ["erin"]);
        }),
        connectionDeleted: await carolThenDave(async company => {
          const grant = await audienceGrant(company, ["carol"]);
          await db.delete(toolConnections).where(eq(toolConnections.id, grant.connectionId));
        }),
      };
      console.log("OBS audience-removed", JSON.stringify(observed));
      expect(observed).toEqual({ replaced: { daveContinues: false, carolContinues: true },
        connectionDeleted: { daveContinues: false, carolContinues: true } });
    });
  });
  describe("round 5: a portable plug-in task never continues for another person; its writer still hands it on", () => {
    /**
     * Carol's completed turn left a retained warm task in a plugin environment (task handoff version 1, a saved session);
     * then `person` writes. Each step is the product's own, in the order a run takes them: the session decision for a run
     * placed there (session-preparation.ts; the Runner in a plugin environment), the resume id heartbeat.ts hands the
     * placement, the placement environment-runtime.ts chooses from it, then dispatch: a handed-on task's ownership is
     * reconciled (plugin-task-ownership.ts, the provider answering ready) and the run's account checked against it
     * (native-session-executor.ts). A fresh placement carries no predecessor, so dispatch skips both.
     */
    const warmTaskThen = async (person: "carol" | "dave") => {
      const { company, agent, runtime } = await cleanCompany();
      const c = await runtime("carol"), next = person === "carol" ? c : await runtime(person);
      const pluginId = randomUUID(), pluginKey = `paperclip.portable-${pluginId.slice(0, 8)}`;
      await db.insert(plugins).values({ id: pluginId, pluginKey, packageName: "@paperclipai/plugin-portable-fixture", version: "1.0.0",
        apiVersion: 1, categories: ["automation"], status: "ready", installOrder: 1, manifestJson: { id: pluginKey, apiVersion: 1, version: "1.0.0",
          displayName: "Portable tasks", description: "Fixture", author: "Paperclip", categories: ["automation"],
          capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
          environmentDrivers: [{ driverKey: "tasks", kind: "sandbox_provider", supportsTasks: true, warmTaskVersion: 1, sessionHandoffVersion: 1 }] } } as never);
      const [environment] = await db.insert(environments).values({ name: `portable-${pluginId.slice(0, 8)}`, driver: "plugin", status: "active",
        config: { pluginKey, driverKey: "tasks", runnerLifecycleMode: "warm" } }).returning();
      const calls: string[] = [];
      let acquired = 0;
      const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentResumeLease"] }),
        call: async (_plugin: string, method: string) => {
          calls.push(method);
          if (method === "environmentAcquireLease") return { providerLeaseId: `task-${++acquired}`, metadata: { ownershipGeneration: `generation-${acquired}` } };
          if (method === "environmentReleaseLease") return { providerLeaseId: "task-1", state: "stopped" };
          throw new Error(`Unexpected plugin method: ${method}`);
        } } as unknown as PluginWorkerManager;
      const orchestrator = environmentRunOrchestrator(db, { environmentRuntime: environmentRuntimeService(db, { pluginWorkerManager }) });

      // Carol's turn, published, then its task retained warm with her account, as the task runtime saves it.
      const carols = await publishedBy({ company, agent, person: "carol", runtime: c });
      const [carolsRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, carols.runId));
      const issueId = carolsRun!.issueId!, sessionId = carolsRun!.nativeSessionId!;
      const placement = { companyId: company, selectedEnvironmentId: environment!.id, localEnvironmentId: randomUUID(), adapterType: "paperclip_runner",
        admittedLifecycleMode: "warm" as const, issueId, agentId: agent, persistedExecutionWorkspace: null, executionWorkspaceSettings: null };
      const first = await orchestrator.acquireForRun({ ...placement, heartbeatRunId: carols.runId });
      const sourceIdentity = { runnerId: "runner-1", leaseId: first.lease.id, runId: carols.runId, sessionId, turnId: "turn-1", itemId: "item-1" };
      await db.update(environmentLeases).set({ status: "retained", metadata: { ...first.lease.metadata, runnerTaskIdentity: sourceIdentity,
        runnerTaskAccountIdentity: c.sessionIdentity } }).where(eq(environmentLeases.id, first.lease.id));
      const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(eq(nativeRunResults.runId, carols.runId));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, carols.runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", resultId: result!.id, leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, carols.runId));

      // The next person's comment wakes the agent on the same task.
      const [nextRun] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, invocationSource: "on_demand", status: "running",
        responsibleUserId: person, scopeKind: "issue", issueId, contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ executionRunId: nextRun!.id }).where(eq(issues.id, issueId));
      const decided = await decision(carols.row.sessionParamsJson, carols.row.lastRunId!, next, person, company, null, true);
      const resumeId = decided.compatible ? sessionId : null;
      const target = (await orchestrator.acquireForRun({ ...placement, heartbeatRunId: nextRun!.id, runnerTaskResumeSessionId: resumeId })).lease;
      let dispatch = "fresh task: no predecessor to reconcile";
      if (target.metadata?.portableTaskPreviousLeaseId) {
        const [placed] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, target.id));
        dispatch = await reconcilePluginTaskAdmission(db, placed!, async operation => ({ kind: "ownership", operationId: operation.operationId,
          targetGeneration: operation.targetGeneration, taskId: placed!.providerLeaseId!, status: "ready" }))
          .then(() => readyPortableTaskSource(db, company, target.id, { runnerInstanceId: "runner-1", environmentLeaseId: first.lease.id, runId: carols.runId,
            normalizedSessionId: sessionId, turnId: "turn-1", itemId: "item-1" }, { attachedRunId: nextRun!.id, selectedSessionId: sessionId,
            accountIdentity: next.sessionIdentity }))
          .then(source => source ? "handed on" : "no source", (error: Error) => error.message);
      }
      return { resumes: resumeId === sessionId, placement: target.metadata?.portableTaskPreviousLeaseId === first.lease.id ? "handoff" : "fresh",
        dispatch, calls };
    };

    it("another person after the writer's retained warm task: the build before's fresh path, before placement, and dispatch proceeds", async () => {
      const observed = await warmTaskThen("dave");
      console.log("OBS portable-handoff-other", JSON.stringify(observed));
      expect(observed).toEqual({ resumes: false, placement: "fresh", dispatch: "fresh task: no predecessor to reconcile",
        calls: ["environmentAcquireLease", "environmentReleaseLease", "environmentAcquireLease"] });
    });

    it("the writer's own next turn is still handed on to the warm task", async () => {
      const observed = await warmTaskThen("carol");
      console.log("OBS portable-handoff-own", JSON.stringify(observed));
      expect(observed).toEqual({ resumes: true, placement: "handoff", dispatch: "handed on",
        calls: ["environmentAcquireLease", "environmentAcquireLease"] });
    });
  });
});
