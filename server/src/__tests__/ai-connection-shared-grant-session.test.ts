import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { createDb, companies, agents, companyMemberships, connectionGrants, heartbeatRuns, toolInvocations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime, managedAiSessionFingerprintConfig } from "../services/ai-connection-runtime.js";
import { aiConnectionSessionCompatibilityInputs, managedAiSessionIdentityCompatible } from "../services/ai-connection-session.js";
import * as sessionPreparation from "../services/heartbeat/session-preparation.js";
import { secretService } from "../services/secrets.js";
import { managedAiSessionFingerprintConfig as adapterSessionFingerprintConfig } from "@paperclipai/adapter-utils/managed-ai-runtime-env";

// Real Postgres and the real managed AI runtime, account service, secret service and session decision.
// PARTIAL: it stops at the session decision; no adapter, provider or Runner runs.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
const companyId = randomUUID();
const agentId = randomUUID();
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-shared-grant-session-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "shared-grant-session");
  database = await startEmbeddedPostgresTestDatabase("paperclip-shared-grant-session-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Shared grant sessions", issuePrefix: "SGS" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Nova", adapterType: "claude_local" });
  await db.insert(companyMemberships).values(["alice", "bob"].map(principalId =>
    ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "member" })));
}, 90_000);
afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); if (home) await rm(home, { recursive: true, force: true }); });

/** The session decision as the product makes it; before the fix, its identity check alone. */
async function continues(stored: unknown, runtime: Runtime, responsibleUserId: string | null, sessionIds: string[]) {
  const decide = (sessionPreparation as { managedAiTaskSessionCompatible?: typeof sessionPreparation.managedAiTaskSessionCompatible })
    .managedAiTaskSessionCompatible;
  return decide
    ? (await decide(db, { companyId, agentId, responsibleUserId, storedIdentity: stored, sessionIds, managedAiRuntime: runtime })).compatible
    : managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity);
}

async function sessionRun(responsibleUserId: string | null, sessionId: string) {
  const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "succeeded",
    responsibleUserId, sessionIdBefore: sessionId, sessionIdAfter: sessionId, contextSnapshot: {} }).returning();
  return run!;
}

describe("a shared (organization) AI connection's conversation", () => {
  const service = () => aiConnectionService(db);
  let shared: { connectionId: string; grantId: string };
  let personal: { connectionId: string; grantId: string };
  const runtimes: Runtime[] = [];
  const prepare = async (responsibleUserId: string | null, binding: Record<string, unknown>) => {
    const runtime = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId, adapterType: "claude_local",
      binding: binding as never, config: {} });
    runtimes.push(runtime);
    return runtime;
  };
  const sharedBinding = () => ({ provider: "anthropic", method: "api_key", mode: "shared", ...shared });

  beforeAll(async () => {
    shared = await service().save(companyId, "alice", { provider: "anthropic", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
    personal = await service().save(companyId, "alice", { provider: "anthropic", method: "api_key", ownership: "personal",
      name: "Alice's own key", apiKey: "fixture-alice", agentIds: [], allAgents: true }, "fixture-alice");
  });
  afterAll(async () => { for (const runtime of runtimes) await runtime.cleanup(); });

  // Automatic and agent wakes inherit the last commenter as responsible person; a person's comment changes it.
  it("RED: A's wake, B's comment, an automatic wake (responsible B), then A's comment: one conversation", async () => {
    const sessionId = `thread-${randomUUID()}`;
    const steps: Record<string, boolean> = {};
    const a = await prepare("alice", sharedBinding());
    await sessionRun("alice", sessionId);
    const b = await prepare("bob", sharedBinding());
    steps.bCommentContinues = await continues(a.sessionIdentity, b, "bob", [sessionId]);
    steps.sameSessionFingerprint = JSON.stringify(managedAiSessionFingerprintConfig(a.config, a.home))
      === JSON.stringify(managedAiSessionFingerprintConfig(b.config, b.home));
    await sessionRun("bob", sessionId);
    const automatic = await prepare("bob", sharedBinding());
    steps.automaticContinues = await continues(b.sessionIdentity, automatic, "bob", [sessionId]);
    await sessionRun("bob", sessionId);
    const a2 = await prepare("alice", sharedBinding());
    steps.aCommentContinues = await continues(automatic.sessionIdentity, a2, "alice", [sessionId]);
    console.log("OBS sequence", JSON.stringify({ ...steps, identityUsers: [a, b, automatic, a2].map(r => r.sessionIdentity.split(":")[1]) }));
    expect(steps).toEqual({ bCommentContinues: true, sameSessionFingerprint: true, automaticContinues: true, aCommentContinues: true });
  });

  it("RED: a session saved while the identity named its responsible person continues for another person, without a reset", async () => {
    const sessionId = `thread-${randomUUID()}`;
    await sessionRun("alice", sessionId);
    const b = await prepare("bob", sharedBinding());
    const rest = b.sessionIdentity.slice(`${shared.grantId}:`.length).split(":").slice(1).join(":");
    const legacy = `${shared.grantId}:alice:${rest}`;
    // The saved session's fingerprint input as the earlier build wrote it for alice.
    const savedConfig = { ...b.config, managedAiConnection: { ...(b.config.managedAiConnection as Record<string, unknown>),
      responsibleUserId: "alice", identity: `${shared.grantId}:alice:${b.identity.split(":").slice(2).join(":")}`, sessionIdentity: legacy } };
    const saved = JSON.stringify(adapterSessionFingerprintConfig(savedConfig, b.home));
    const candidates = aiConnectionSessionCompatibilityInputs({
      effectiveAdapterConfig: b.config, agentRuntimeConfig: {}, agentConfigRevision: null, issueOverrides: null, originalIssueOverrides: null,
      binding: sharedBinding() as never, router: false, storedIdentity: legacy, sessionIdentity: b.sessionIdentity, credentialIdentity: b.identity,
      revisions: [], ...({ sharedGrantMigration: true } as object),
    });
    const observed = {
      continues: await continues(legacy, b, "bob", [sessionId]),
      fingerprintCandidate: candidates.some(candidate =>
        JSON.stringify(managedAiSessionFingerprintConfig(candidate.effectiveAdapterConfig, b.home)) === saved),
    };
    console.log("OBS migration", JSON.stringify(observed));
    expect(observed).toEqual({ continues: true, fingerprintCandidate: true });
  });

  it("guard: when A's run used A's own credential, B's comment starts a new conversation; A continues", async () => {
    const sessionId = `thread-${randomUUID()}`;
    const run = await sessionRun("alice", sessionId);
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, personal.grantId));
    const secretId = grant!.credentialSecretRefs.find(ref => ref.configPath === "ai.credential")!.secretId;
    await secretService(db).resolveSecretValue(companyId, secretId, "latest", { allowUserSecretScope: true,
      accessContext: { consumerType: "agent_api", consumerId: agentId, actorType: "agent", actorId: agentId,
        responsibleUserId: "alice", heartbeatRunId: run.id } });
    const a = await prepare("alice", sharedBinding());
    const b = await prepare("bob", sharedBinding());
    const observed = {
      bContinues: await continues(a.sessionIdentity, b, "bob", [sessionId]),
      aContinues: await continues(a.sessionIdentity, a, "alice", [sessionId]),
    };
    console.log("OBS guard", JSON.stringify(observed));
    expect(observed).toEqual({ bContinues: false, aContinues: true });
  });

  it("guard: a tool call on a connection holding A's personal grant also starts B over", async () => {
    const sessionId = `thread-${randomUUID()}`;
    const run = await sessionRun("alice", sessionId);
    await db.insert(toolInvocations).values({ companyId, agentId, runId: run.id, connectionId: personal.connectionId,
      toolName: "read_inbox", status: "succeeded", policyDecision: "allow" });
    const a = await prepare("alice", sharedBinding());
    const b = await prepare("bob", sharedBinding());
    const observed = { bContinues: await continues(a.sessionIdentity, b, "bob", [sessionId]) };
    console.log("OBS guard-tool", JSON.stringify(observed));
    expect(observed).toEqual({ bContinues: false });
  });

  // A managed runtime is selected only for a responsible person today (canUseCredential); the guard still
  // refuses any person's credential when there is none.
  it("RED: with no responsible person, the guard continues a conversation no one's credential touched, and not one that A's did", async () => {
    const clean = `thread-${randomUUID()}`, touched = `thread-${randomUUID()}`;
    await sessionRun("alice", clean);
    const run = await sessionRun("alice", touched);
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, personal.grantId));
    const secretId = grant!.credentialSecretRefs.find(ref => ref.configPath === "ai.credential")!.secretId;
    await secretService(db).resolveSecretValue(companyId, secretId, "latest", { allowUserSecretScope: true,
      accessContext: { consumerType: "agent_api", consumerId: agentId, actorType: "agent", actorId: agentId,
        responsibleUserId: "alice", heartbeatRunId: run.id } });
    const a = await prepare("alice", sharedBinding());
    const observed = {
      clean: await continues(a.sessionIdentity, a, null, [clean]),
      touched: await continues(a.sessionIdentity, a, null, [touched]),
    };
    console.log("OBS no-responsible", JSON.stringify(observed));
    expect(observed).toEqual({ clean: true, touched: false });
  });

  // A person's own (delegated) grant: another person's comment does not reach a session decision at all. The
  // run's configuration fails, because the credential is not shared with them. Unchanged.
  it("control: a person's own grant still refuses another person, and keeps its owner's conversation", async () => {
    const sessionId = `thread-${randomUUID()}`;
    await sessionRun("alice", sessionId);
    const delegated = { provider: "anthropic", method: "api_key", mode: "delegated", ...personal };
    const a = await prepare("alice", delegated);
    const refusal = await prepare("bob", delegated).then(() => "prepared", (error: Error) => error.message);
    const a2 = await prepare("alice", delegated);
    const observed = { bob: refusal, aliceContinues: await continues(a.sessionIdentity, a2, "alice", [sessionId]),
      identityNamesAlice: a.sessionIdentity.split(":")[1] === "alice" };
    console.log("OBS personal", JSON.stringify(observed));
    expect(observed).toEqual({ bob: "This credential is not shared with the responsible user", aliceContinues: true, identityNamesAlice: true });
  });
});
