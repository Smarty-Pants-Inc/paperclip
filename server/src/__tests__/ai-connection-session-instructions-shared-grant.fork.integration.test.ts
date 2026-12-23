import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createDb, companies, agents, companyMemberships, heartbeatRuns } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { aiConnectionSessionCompatibilityInputs } from "../services/ai-connection-session.js";
import {
  attachPaperclipSessionMetadataToSessionParams, buildEffectiveRunSessionConfigMetadata, resolveTaskSessionConfigFreshness,
} from "../services/heartbeat/workspaces.js";
import { managedAiTaskSessionCompatible, readSharedAudience, sharedAudienceForSave } from "../services/managed-ai-session-personal-use.js";
import { trackedNativeSession } from "./helpers/tracked-native-session.js";

// Fork (pi_rpc): the real eligibility read of a shared (organization) AI connection's conversation (managedAiTaskSessionCompatible, over real
// records and the real runtime) decides whether an instructions edit may keep another person's saved thread; nothing here supplies eligibility.
// A thread the record lets the next person continue is kept across the edit in the same thread, and its audience record is saved exactly as an
// unedited kept thread's is; a thread the record does not let them continue starts over, edit or not.
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type Saved = { params: Record<string, unknown> | null; lastRunId: string };
const personForm = (identity: string, person: string) => identity.replace(/^([^:]+):[^:]+:/, `$1:${person}:`);

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-shared-grant-instructions-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "shared-grant-instructions");
  database = await startEmbeddedPostgresTestDatabase("paperclip-shared-grant-instructions-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); if (home) await rm(home, { recursive: true, force: true }); });

describe("an instructions edit and another person's thread on a shared AI connection (fork)", () => {
  let companyId: string;
  let agentId: string;
  let shared: { connectionId: string; grantId: string };
  const runtimes: Runtime[] = [];
  const prepare = async (responsibleUserId: string | null) => {
    const runtime = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId, adapterType: "claude_local",
      binding: { provider: "anthropic", method: "api_key", mode: "shared", ...shared } as never, config: {} });
    runtimes.push(runtime);
    return runtime;
  };
  const sessionRun = async (responsibleUserId: string | null) => {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "succeeded",
      responsibleUserId, contextSnapshot: {} }).returning();
    return run!;
  };
  /** The row as a run's completion saves it, with the audience record (continued from `continued` when given). */
  async function save(run: { id: string }, runtime: Runtime, continued?: Saved): Promise<Saved> {
    const carry = continued ? { continued: true, previous: readSharedAudience(continued.params, continued.lastRunId) } : { continued: false, previous: null };
    const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: "thread" }, null,
      { aiCredentialIdentity: runtime.sessionIdentity } as never, await sharedAudienceForSave(db, { companyId, runId: run.id, carry }));
    return { params, lastRunId: run.id };
  }
  /** The eligibility read the preparation makes for the person's run. */
  const eligibility = async (saved: Saved, runtime: Runtime, responsibleUserId: string | null) =>
    managedAiTaskSessionCompatible(db, { companyId, responsibleUserId, sessionParams: saved.params, lastRunId: saved.lastRunId,
      managedAiRuntime: runtime, portableTask: false, readsCounted: true, ...(await trackedNativeSession(db, saved.lastRunId)) });

  const piInput = (runtime: Runtime, managed: Record<string, unknown>, instructionsHash: string) => ({
    adapterType: "paperclip_runner",
    effectiveAdapterConfig: { ...runtime.config, provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", managedAiConnection: managed } as Record<string, unknown>,
    agentRuntimeConfig: {}, agentConfigRevision: null as unknown, issueOverrides: null as unknown, workspaceConfig: {}, environment: {},
    environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [], managedAiHome: runtime.home,
    managedInstructions: { entryFile: "AGENTS.md", contentHash: instructionsHash },
  });
  /** The freshness decision the preparation takes for `bob`, with the migration permission the real read returned. */
  async function decide(saved: Saved, bob: Runtime, alice: Runtime, sharedGrantMigration: boolean, instructions: { saved: string; now: string }) {
    const savedManaged = { ...(alice.config.managedAiConnection as Record<string, unknown>), responsibleUserId: "alice",
      identity: personForm(bob.identity, "alice"), sessionIdentity: personForm(bob.sessionIdentity, "alice") };
    const before = await buildEffectiveRunSessionConfigMetadata(piInput(bob, savedManaged, instructions.saved));
    const current = piInput(bob, bob.config.managedAiConnection as Record<string, unknown>, instructions.now);
    const after = await buildEffectiveRunSessionConfigMetadata(current);
    const candidates = aiConnectionSessionCompatibilityInputs({
      effectiveAdapterConfig: current.effectiveAdapterConfig, agentRuntimeConfig: {}, agentConfigRevision: null, issueOverrides: null, originalIssueOverrides: null,
      binding: { provider: "anthropic", method: "api_key", mode: "shared", ...shared } as never, router: false,
      storedIdentity: saved.params?.paperclipAiCredentialIdentity, sessionIdentity: bob.sessionIdentity, credentialIdentity: bob.identity,
      revisions: [], sharedGrantMigration });
    const alternatives = await Promise.all(candidates.map(candidate => buildEffectiveRunSessionConfigMetadata({ ...current, ...candidate })));
    return resolveTaskSessionConfigFreshness({
      hasTaskSession: true, configuredModel: null,
      taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "thread" }, null, before),
      configMetadata: after, compatibleConfigMetadata: alternatives, compatibleChangedCategories: ["instructions"], candidateConfigMetadata: alternatives,
    });
  }

  beforeEach(async () => {
    // Personal credential history is company-wide and deliberately survives revocation.
    companyId = randomUUID();
    agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Shared grant instructions", issuePrefix: `SGI${companyId}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Nova", adapterType: "claude_local" });
    await db.insert(companyMemberships).values(["alice", "bob"].map(principalId =>
      ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "member" })));
    shared = await aiConnectionService(db).save(companyId, "alice", { provider: "anthropic", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
  });
  afterEach(async () => { for (const runtime of runtimes.splice(0)) await runtime.cleanup(); });

  it("the record lets the next person continue: the edit keeps the same thread, and its audience is saved as an unedited kept thread's is", async () => {
    const alice = await prepare("alice");
    const aliceSaved = await save(await sessionRun("alice"), alice);
    const bob = await prepare("bob");
    const read = await eligibility(aliceSaved, bob, "bob");
    expect(read).toEqual({ compatible: true, sharedGrantMigration: true });
    const audiences: Record<string, unknown> = {};
    for (const [label, instructions] of [["unedited", { saved: "one", now: "one" }], ["edited", { saved: "one", now: "two" }]] as const) {
      const decision = await decide(aliceSaved, bob, alice, read.sharedGrantMigration, instructions);
      expect(decision, label).toMatchObject({ reset: false, keptChangedCategories: label === "edited" ? ["instructions"] : [] });
      const bobSaved = await save(await sessionRun("bob"), bob, aliceSaved);
      audiences[label] = readSharedAudience(bobSaved.params, bobSaved.lastRunId)?.persons;
    }
    expect(audiences.edited).toEqual(audiences.unedited);
    expect(audiences.edited).toEqual(expect.arrayContaining(["alice", "bob"]));
  }, 120_000);

  it("a row saved under the earlier token identity, for the same person and the unchanged credential: the edit keeps the same thread", async () => {
    const bob = await prepare("bob");
    const legacyRun = await sessionRun("bob");
    const saved: Saved = { params: { sessionId: "thread", paperclipAiCredentialIdentity: bob.identity }, lastRunId: legacyRun.id };
    const read = await eligibility(saved, bob, "bob");
    expect(read.compatible).toBe(true);
    const { sessionIdentity: _dropped, ...legacyManaged } = bob.config.managedAiConnection as Record<string, unknown>;
    const before = await buildEffectiveRunSessionConfigMetadata(piInput(bob, legacyManaged, "one"));
    const current = piInput(bob, bob.config.managedAiConnection as Record<string, unknown>, "two");
    const candidates = aiConnectionSessionCompatibilityInputs({
      effectiveAdapterConfig: current.effectiveAdapterConfig, agentRuntimeConfig: {}, agentConfigRevision: null, issueOverrides: null, originalIssueOverrides: null,
      binding: { provider: "anthropic", method: "api_key", mode: "shared", ...shared } as never, router: false,
      storedIdentity: saved.params?.paperclipAiCredentialIdentity, sessionIdentity: bob.sessionIdentity, credentialIdentity: bob.identity,
      revisions: [], sharedGrantMigration: read.sharedGrantMigration });
    const alternatives = await Promise.all(candidates.map(candidate => buildEffectiveRunSessionConfigMetadata({ ...current, ...candidate })));
    expect(await resolveTaskSessionConfigFreshness({
      hasTaskSession: true, configuredModel: null,
      taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "thread" }, null, before),
      configMetadata: await buildEffectiveRunSessionConfigMetadata(current), compatibleConfigMetadata: alternatives,
      compatibleChangedCategories: ["instructions"], candidateConfigMetadata: alternatives,
    })).toMatchObject({ reset: false, keptChangedCategories: ["instructions"] });
  }, 120_000);

  it("the record does not let them continue: the thread starts over, edit or not, and its history is not read back for them", async () => {
    const alice = await prepare("alice");
    const bob = await prepare("bob");
    // A session saved with no audience record is only its writer's.
    const noRecord: Saved = { params: { paperclipAiCredentialIdentity: alice.sessionIdentity }, lastRunId: (await sessionRun("alice")).id };
    const read = await eligibility(noRecord, bob, "bob");
    expect(read).toEqual({ compatible: false, sharedGrantMigration: false });
    for (const instructions of [{ saved: "one", now: "one" }, { saved: "one", now: "two" }]) {
      expect(await decide(noRecord, bob, alice, read.sharedGrantMigration, instructions)).toMatchObject({ reset: true });
    }
    // Another credential's session identity is no one's but its own.
    const other: Saved = { params: { paperclipAiCredentialIdentity: "other-grant:alice:0" }, lastRunId: noRecord.lastRunId };
    expect(await eligibility(other, bob, "bob")).toEqual({ compatible: false, sharedGrantMigration: false });
    expect(await decide(other, bob, alice, false, { saved: "one", now: "two" })).toMatchObject({ reset: true });
    // With no responsible person, another person's thread never continues.
    const aliceSaved = await save(await sessionRun("alice"), alice);
    expect((await eligibility(aliceSaved, bob, null)).compatible).toBe(false);
  }, 120_000);

  it("once a person holds a personal credential, another person's thread starts over even with the record, edit or not", async () => {
    const alice = await prepare("alice");
    const aliceSaved = await save(await sessionRun("alice"), alice);
    await aiConnectionService(db).save(companyId, "alice", { provider: "anthropic", method: "api_key", ownership: "personal",
      name: "Alice's own key", apiKey: "fixture-alice", agentIds: [], allAgents: true }, "fixture-alice");
    const bob = await prepare("bob");
    const read = await eligibility(aliceSaved, bob, "bob");
    expect(read).toEqual({ compatible: false, sharedGrantMigration: false });
    expect(await decide(aliceSaved, bob, alice, read.sharedGrantMigration, { saved: "one", now: "two" })).toMatchObject({ reset: true });
  }, 120_000);
});
