import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq, isNull } from "drizzle-orm";
import {
  createDb, agents, companies, companyMemberships, connectionGrants, environmentLeases, heartbeatRuns, issueComments, issues,
  secretAccessEvents, toolApplications, toolConnections, toolInvocations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { prepareSshConversationState } from "@paperclipai/adapter-utils/ssh-conversation-state";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { managedAiSessionIdentityCompatible } from "../services/ai-connection-session.js";
import * as sessionPreparation from "../services/heartbeat/session-preparation.js";
import { secretService } from "../services/secrets.js";
import { toolAccessService } from "../services/tool-access.js";
import { resolveGitHubAppCredential } from "../services/github-app-credentials.js";
import { acceptSteeredIdentity, initializeRunIdentity, prepareSteeredIdentity } from "../services/run-identity.js";
import { readyPortableTaskSource } from "../services/plugin-task-ownership.js";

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

/** The session decision as the product makes it; on a build without the shared identity, its identity check alone. */
async function continues(stored: unknown, runtime: Runtime, responsibleUserId: string | null, sessionIds: string[]) {
  const decide = (sessionPreparation as { managedAiTaskSessionCompatible?: typeof sessionPreparation.managedAiTaskSessionCompatible })
    .managedAiTaskSessionCompatible;
  return decide
    ? (await decide(db, { companyId, agentId, responsibleUserId, storedIdentity: stored, sessionIds, managedAiRuntime: runtime })).compatible
    : managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity);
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
  const alicesSecret = async (key: string) => {
    const vault = secretService(db);
    const definition = await vault.createUserSecretDefinition(companyId, { key, name: key, provider: "local_encrypted" }, { userId: "alice" });
    const value = await vault.createCurrentUserSecretValue(companyId, "alice", { definitionId: definition.id, value: "alice-private\nnot-a-header" }, { userId: "alice" });
    return { definitionId: definition.id, definitionKey: key, secretId: (value as { id: string }).id };
  };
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
    await sessionRun("alice", sessionId);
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
      listingTried: listed.connectionCount, bContinues: await continues(a.sessionIdentity, b, "bob", [sessionId]) };
    console.log("OBS discovery", JSON.stringify(observed));
    expect(observed.aliceTokenRead).toBe(true);
    expect(observed.bContinues).toBe(false);
  });

  it("RED 2, GitHub App broker: A's own App key is read for A's run (cache hits too); B must start a new conversation", async () => {
    const sessionId = `thread-${randomUUID()}`;
    await sessionRun("alice", sessionId);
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
      bContinues: await continues(a.sessionIdentity, b, "bob", [sessionId]) };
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
    const observed = { responsibleAfterSteer: after!.responsibleUserId, bContinues: await continues(a.sessionIdentity, b, "bob", [sessionId]) };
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
    const state = (accountIdentity: string, savedScope: unknown, savedConversationId: unknown) => prepareSshConversationState({
      adapterKey: "claude-local", preserve: ["projects"], remoteRoot, companyId, agentId, accountIdentity,
      executionIdentity: { host: "fixture" }, runId: randomUUID(), savedScope, savedConversationId,
      run: async command => { await run("sh", ["-c", command]); },
    });
    const before = await state(personForm(a.sessionIdentity, "alice"), null, null);
    const now = await state(a.sessionIdentity, before.scope, before.conversationId);
    const observed = { resumes: now.canResume, sameHome: now.home === before.home };
    console.log("OBS ssh", JSON.stringify(observed));
    expect(observed).toEqual({ resumes: true, sameHome: true });
  });

  it("RED 6, rollback: a conversation saved by this build must still resume for its own writer on the build before it", async () => {
    const a = await prepare("alice");
    // The build before: identities named the person, and the check is exact (or the epoch-0 token form).
    const previous = { session: personForm(a.sessionIdentity, "alice"), credential: personForm(a.identity, "alice") };
    const observed = { resumesAfterRollback: managedAiSessionIdentityCompatible(a.sessionIdentity, previous.session, previous.credential) };
    console.log("OBS rollback", JSON.stringify(observed));
    expect(observed.resumesAfterRollback).toBe(true);
  });

  it("RED 7, mid-turn: a native run suspended under B must not resume as A without the personal-use check", async () => {
    const a = await prepare("alice");
    // heartbeat/execution-configuration.ts compares the run's saved account with this runtime, as here.
    const savedUnderBob = personForm(a.sessionIdentity, "bob");
    const observed = { resumesAsAlice: managedAiSessionIdentityCompatible(savedUnderBob, a.sessionIdentity, a.identity,
      (a as { sharedIdentity?: boolean }).sharedIdentity === true) };
    console.log("OBS mid-turn", JSON.stringify(observed));
    expect(observed.resumesAsAlice).toBe(false);
  });
});
