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
import { aiConnectionSessionCompatibilityInputs } from "../services/ai-connection-session.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import {
  managedAiTaskSessionCompatible, readSharedAudience, sharedAudienceForSave,
} from "../services/managed-ai-session-personal-use.js";
import { secretService } from "../services/secrets.js";
import { trackedNativeSession } from "./helpers/tracked-native-session.js";
import { managedAiSessionFingerprintConfig as adapterSessionFingerprintConfig } from "@paperclipai/adapter-utils/managed-ai-runtime-env";

// Real Postgres and the real managed AI runtime, account service, secret service, session save and session decision.
// PARTIAL: it stops at the session decision; no adapter, provider or Runner runs.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
const companyId = randomUUID();
const agentId = randomUUID();
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type Saved = { params: Record<string, unknown> | null; lastRunId: string };
/** The same account's identity for another person (every identity names its person). */
const personForm = (identity: string, person: string) => identity.replace(/^([^:]+):[^:]+:/, `$1:${person}:`);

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

/**
 * The session decision as the product makes it (session-preparation.ts), for a Runner run (its reads counted) placed on
 * the host (no plugin environment).
 */
async function continues(saved: Saved, runtime: Runtime, responsibleUserId: string | null) {
  return (await managedAiTaskSessionCompatible(db, { companyId, responsibleUserId, sessionParams: saved.params,
    lastRunId: saved.lastRunId, managedAiRuntime: runtime, portableTask: false, readsCounted: true,
    ...(saved.lastRunId ? await trackedNativeSession(db, saved.lastRunId) : {}) })).compatible;
}

/**
 * The task session as `run`'s completion saves it: its identity as session-preparation.ts records it, and the audience
 * record (run-completion.ts) through the same attach step (workspaces.ts), carrying `continued` forward when given.
 */
async function save(run: { id: string }, runtime: Runtime, _person: string | null, continued?: Saved): Promise<Saved> {
  const carry = continued
    ? { continued: true, previous: readSharedAudience(continued.params, continued.lastRunId) }
    : { continued: false, previous: null };
  const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: "thread" }, null,
    { aiCredentialIdentity: runtime.sessionIdentity } as never,
    await sharedAudienceForSave(db, { companyId, runId: run.id, carry }));
  return { params, lastRunId: run.id };
}

async function sessionRun(responsibleUserId: string | null) {
  const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "succeeded",
    responsibleUserId, contextSnapshot: {} }).returning();
  return run!;
}

describe("a shared (organization) AI connection's conversation", () => {
  const service = () => aiConnectionService(db);
  let shared: { connectionId: string; grantId: string };
  let personal: { connectionId: string; grantId: string } | undefined;
  const runtimes: Runtime[] = [];
  const prepare = async (responsibleUserId: string | null, binding: Record<string, unknown>) => {
    const runtime = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId, adapterType: "claude_local",
      binding: binding as never, config: {} });
    runtimes.push(runtime);
    return runtime;
  };
  const sharedBinding = () => ({ provider: "anthropic", method: "api_key", mode: "shared", ...shared });
  /** Alice's own AI key: from here on, a person-owned credential exists in the company. */
  const alicesOwnKey = async () => personal ??= await service().save(companyId, "alice", { provider: "anthropic", method: "api_key",
    ownership: "personal", name: "Alice's own key", apiKey: "fixture-alice", agentIds: [], allAgents: true }, "fixture-alice");

  beforeAll(async () => {
    shared = await service().save(companyId, "alice", { provider: "anthropic", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
  });
  afterAll(async () => { for (const runtime of runtimes) await runtime.cleanup(); });

  // Runs before any person-owned credential exists in the company. Automatic and agent wakes inherit the last
  // commenter as responsible person; a person's comment changes it.
  it("A's wake, B's comment, an automatic wake (responsible B), then A's comment: one conversation", async () => {
    const steps: Record<string, boolean> = {};
    const a = await prepare("alice", sharedBinding());
    const aSaved = await save(await sessionRun("alice"), a, "alice");
    const b = await prepare("bob", sharedBinding());
    steps.bCommentContinues = await continues(aSaved, b, "bob");
    const bSaved = await save(await sessionRun("bob"), b, "bob", aSaved);
    const automatic = await prepare("bob", sharedBinding());
    steps.automaticContinues = await continues(bSaved, automatic, "bob");
    const autoSaved = await save(await sessionRun("bob"), automatic, "bob", bSaved);
    const a2 = await prepare("alice", sharedBinding());
    steps.aCommentContinues = await continues(autoSaved, a2, "alice");
    console.log("OBS sequence", JSON.stringify({ ...steps, persons: readSharedAudience(autoSaved.params, autoSaved.lastRunId)?.persons }));
    expect(steps).toEqual({ bCommentContinues: true, automaticContinues: true, aCommentContinues: true });
  });

  it("another person's continuation matches the settings fingerprint saved for the writer; a session saved with no record starts over", async () => {
    const b = await prepare("bob", sharedBinding());
    const legacy = personForm(b.sessionIdentity, "alice");
    // The saved session's fingerprint input as alice's save wrote it.
    const savedConfig = { ...b.config, managedAiConnection: { ...(b.config.managedAiConnection as Record<string, unknown>),
      responsibleUserId: "alice", identity: personForm(b.identity, "alice"), sessionIdentity: legacy } };
    const saved = JSON.stringify(adapterSessionFingerprintConfig(savedConfig, b.home));
    const candidates = aiConnectionSessionCompatibilityInputs({
      effectiveAdapterConfig: b.config, agentRuntimeConfig: {}, agentConfigRevision: null, issueOverrides: null, originalIssueOverrides: null,
      binding: sharedBinding() as never, router: false, storedIdentity: legacy, sessionIdentity: b.sessionIdentity, credentialIdentity: b.identity,
      revisions: [], sharedGrantMigration: true,
    });
    const run = await sessionRun("alice");
    const observed = {
      fingerprintCandidate: candidates.some(candidate =>
        JSON.stringify(managedAiSessionFingerprintConfig(candidate.effectiveAdapterConfig, b.home)) === saved),
      noRecordContinues: await continues({ params: { paperclipAiCredentialIdentity: legacy }, lastRunId: run.id }, b, "bob"),
    };
    console.log("OBS migration", JSON.stringify(observed));
    expect(observed).toEqual({ fingerprintCandidate: true, noRecordContinues: false });
  });

  it("with no responsible person: another person's conversation never continues, even with no personal credentials", async () => {
    const a = await prepare("alice", sharedBinding());
    const b = await prepare("bob", sharedBinding());
    const clean = await save(await sessionRun("alice"), a, "alice");
    const observed = { noPerson: await continues(clean, b, null), bob: await continues(clean, b, "bob") };
    console.log("OBS no-responsible", JSON.stringify(observed));
    expect(observed).toEqual({ noPerson: false, bob: true });
  });

  it("guard: once A holds a personal credential, B's comment starts a new conversation; A continues", async () => {
    const key = await alicesOwnKey();
    const run = await sessionRun("alice");
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, key.grantId));
    const secretId = grant!.credentialSecretRefs.find(ref => ref.configPath === "ai.credential")!.secretId;
    await secretService(db).resolveSecretValue(companyId, secretId, "latest", { allowUserSecretScope: true,
      accessContext: { consumerType: "agent_api", consumerId: agentId, actorType: "agent", actorId: agentId,
        responsibleUserId: "alice", heartbeatRunId: run.id } });
    const a = await prepare("alice", sharedBinding());
    const b = await prepare("bob", sharedBinding());
    const saved = await save(run, a, "alice");
    const observed = { bContinues: await continues(saved, b, "bob"), aContinues: await continues(saved, a, "alice") };
    console.log("OBS guard", JSON.stringify(observed));
    expect(observed).toEqual({ bContinues: false, aContinues: true });
  });

  it("guard: a tool call on a connection holding A's personal grant also starts B over", async () => {
    const key = await alicesOwnKey();
    const run = await sessionRun("alice");
    await db.insert(toolInvocations).values({ companyId, agentId, runId: run.id, connectionId: key.connectionId,
      toolName: "read_inbox", status: "succeeded", policyDecision: "allow" });
    const a = await prepare("alice", sharedBinding());
    const b = await prepare("bob", sharedBinding());
    const observed = { bContinues: await continues(await save(run, a, "alice"), b, "bob") };
    console.log("OBS guard-tool", JSON.stringify(observed));
    expect(observed).toEqual({ bContinues: false });
  });

  // A person's own (delegated) grant: another person's comment does not reach a session decision at all. The
  // run's configuration fails, because the credential is not shared with them. Unchanged.
  it("control: a person's own grant still refuses another person, and keeps its owner's conversation", async () => {
    const key = await alicesOwnKey();
    const delegated = { provider: "anthropic", method: "api_key", mode: "delegated", ...key };
    const a = await prepare("alice", delegated);
    const refusal = await prepare("bob", delegated).then(() => "prepared", (error: Error) => error.message);
    const a2 = await prepare("alice", delegated);
    const saved = await save(await sessionRun("alice"), a, "alice");
    const observed = { bob: refusal, aliceContinues: await continues(saved, a2, "alice"),
      identityNamesAlice: a.sessionIdentity.split(":")[1] === "alice" };
    console.log("OBS personal", JSON.stringify(observed));
    expect(observed).toEqual({ bob: "This credential is not shared with the responsible user", aliceContinues: true, identityNamesAlice: true });
  });
});
