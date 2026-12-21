import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import {
  agents, companies, companyMemberships, companySecrets, connectionGrants, createDb, heartbeatRuns,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { toolAccessService } from "../services/tool-access.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import {
  managedAiTaskSessionCompatible, readSharedAudience, sharedAudienceForSave,
} from "../services/managed-ai-session-personal-use.js";
import { trackedNativeSession } from "./helpers/tracked-native-session.js";

// Real Postgres, the real AI connection save path, the real managed AI runtime, the real session save and
// the real session decision. PARTIAL: no adapter, provider or Runner runs.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type Saved = { params: Record<string, unknown>; lastRunId: string };
const runtimes: Runtime[] = [];

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-unchanged-resave-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "unchanged-resave-session");
  database = await startEmbeddedPostgresTestDatabase("paperclip-unchanged-resave-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => {
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});
afterEach(async () => {
  for (const runtime of runtimes.splice(0)) await runtime.cleanup();
});

/** A company with two active members, its Runner agent and a shared (organization) AI account. */
async function company(credential = "fixture-shared") {
  const companyId = randomUUID();
  const agentId = randomUUID();
  await db.insert(companies).values({
    id: companyId, name: "Unchanged resave", issuePrefix: `UR${companyId.slice(0, 6).toUpperCase()}`,
  });
  await db.insert(agents).values({ id: agentId, companyId, name: "Nova", adapterType: "claude_local" });
  await db.insert(companyMemberships).values(["alice", "bob"].map((principalId) => ({
    companyId, principalId, principalType: "user", status: "active", membershipRole: "member",
  })));
  const sharedInput = {
    provider: "anthropic" as const, method: "api_key" as const, ownership: "shared" as const,
    name: "Company key", apiKey: credential, agentIds: [] as string[], allAgents: true,
  };
  const service = aiConnectionService(db);
  const shared = await service.save(companyId, "alice", sharedInput, credential);

  const sharedBinding = () => ({ provider: "anthropic", method: "api_key", mode: "shared", ...shared });
  const runtime = async (person: string, binding: Record<string, unknown>) => {
    const prepared = await prepareManagedAiRuntime(db, {
      companyId, agentId, responsibleUserId: person, adapterType: "claude_local", binding: binding as never, config: {},
    });
    runtimes.push(prepared);
    return prepared;
  };
  const saveSession = async (run: { id: string }, runtime: Runtime, continued?: Saved): Promise<Saved> => {
    const carry = continued
      ? { continued: true, previous: readSharedAudience(continued.params, continued.lastRunId) }
      : { continued: false, previous: null };
    const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: "thread" }, null,
      { aiCredentialIdentity: runtime.sessionIdentity } as never,
      await sharedAudienceForSave(db, { companyId, runId: run.id, carry })) as Record<string, unknown>;
    return { params, lastRunId: run.id };
  };
  const run = async (person: string, options: { tracked?: boolean; nativeSessionId?: string } = {}) => {
    const [row] = await db.insert(heartbeatRuns).values({
      companyId, agentId, invocationSource: "on_demand", status: "succeeded", responsibleUserId: person,
      contextSnapshot: {},
      ...(options.tracked === false
        ? { nativeSessionId: options.nativeSessionId ?? randomUUID(), nativeIssueId: randomUUID() } : {}),
    }).returning();
    return row!;
  };
  const continues = async (saved: Saved, runtime: Runtime, person: string,
    options: { agentId?: string; nativeSessionId?: string } = {}) => {
    const lineage = options.agentId
      ? { agentId: options.agentId, nativeSessionId: options.nativeSessionId ?? null }
      : await trackedNativeSession(db, saved.lastRunId);
    return (await managedAiTaskSessionCompatible(db, {
      companyId, responsibleUserId: person, sessionParams: saved.params, lastRunId: saved.lastRunId,
      managedAiRuntime: runtime, explicitResume: null, portableTask: false, readsCounted: true, ...lineage,
    })).compatible;
  };
  const secretEpoch = async (grantId = shared.grantId) => {
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, grantId));
    const secretId = grant!.credentialSecretRefs.find((ref) => ref.configPath === "ai.credential")!.secretId;
    const [secret] = await db.select({ epoch: companySecrets.aiSessionEpoch }).from(companySecrets)
      .where(eq(companySecrets.id, secretId));
    return secret!.epoch;
  };
  const reconnectShared = (person: string, nextCredential = credential) => service.save(companyId, person, {
    ...sharedInput, apiKey: nextCredential, connectionId: shared.connectionId,
  }, nextCredential);
  const savePersonal = (person: string, nextCredential: string, connectionId?: string) => service.save(companyId, person, {
    provider: "anthropic", method: "api_key", ownership: "personal", name: "Personal key",
    apiKey: nextCredential, agentIds: [], allAgents: true,
    ...(connectionId ? { connectionId } : {}),
  }, nextCredential);
  return {
    companyId, agentId, shared, sharedInput, credential, sharedBinding, runtime, saveSession, run, continues,
    secretEpoch, reconnectShared, savePersonal,
  };
}

describe("re-saving an unchanged shared AI account keeps its task conversation", () => {
  it("RED: an authorized member's comment resumes the same conversation after an unchanged re-save", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const saved = await f.saveSession(await f.run("alice"), alice);
    const bobBefore = await f.runtime("bob", f.sharedBinding());
    const before = await f.continues(saved, bobBefore, "bob");
    const epochBefore = await f.secretEpoch();
    const again = await f.reconnectShared("alice", f.credential);
    const epochAfter = await f.secretEpoch();
    const bobAfter = await f.runtime("bob", f.sharedBinding());
    const after = await f.continues(saved, bobAfter, "bob");
    console.log("OBS unchanged-resave", JSON.stringify({
      before, epochBefore, epochAfter, after,
      storedIdentity: saved.params.paperclipAiCredentialIdentity, bobIdentity: bobAfter.sessionIdentity,
    }));
    expect(again).toEqual(f.shared);
    expect({ before, epochUnchanged: epochAfter === epochBefore, after })
      .toEqual({ before: true, epochUnchanged: true, after: true });
  }, 120_000);

  it("RED: revoking and reconnecting the shared account with the same credential advances the epoch and resets the conversation", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const saved = await f.saveSession(await f.run("alice"), alice);
    const bobBefore = await f.runtime("bob", f.sharedBinding());
    const before = await f.continues(saved, bobBefore, "bob");
    const epochBefore = await f.secretEpoch();
    const revoked = await toolAccessService(db).revokeConnectionGrant(
      f.shared.connectionId, f.shared.grantId, { actorType: "user", actorId: "alice" },
    );
    expect(revoked.status).toBe("revoked");
    const again = await f.reconnectShared("alice", f.credential);
    const epochAfter = await f.secretEpoch();
    const bobAfter = await f.runtime("bob", f.sharedBinding());
    const after = await f.continues(saved, bobAfter, "bob");
    console.log("OBS revoked-same-key-reconnect", JSON.stringify({ before, epochBefore, epochAfter, after }));
    expect(again).toEqual(f.shared);
    expect({ before, epochAdvanced: epochAfter > epochBefore, after })
      .toEqual({ before: true, epochAdvanced: true, after: false });
  }, 120_000);

  it("control: reconnecting the shared account to a different credential still resets the conversation", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const saved = await f.saveSession(await f.run("alice"), alice);
    const bobBefore = await f.runtime("bob", f.sharedBinding());
    const before = await f.continues(saved, bobBefore, "bob");
    const epochBefore = await f.secretEpoch();
    await f.reconnectShared("alice", "fixture-other-account");
    const epochAfter = await f.secretEpoch();
    const bobAfter = await f.runtime("bob", f.sharedBinding());
    const after = await f.continues(saved, bobAfter, "bob");
    console.log("OBS different-account-reconnect", JSON.stringify({ before, epochBefore, epochAfter, after }));
    expect({ before, epochAdvanced: epochAfter > epochBefore, after })
      .toEqual({ before: true, epochAdvanced: true, after: false });
  }, 120_000);

  it("control: a personal account credential change still resets its owner's conversation", async () => {
    const f = await company();
    const first = await f.savePersonal("alice", "fixture-personal-a");
    const binding = { provider: "anthropic", method: "api_key", mode: "delegated", ...first };
    const alice = await f.runtime("alice", binding);
    const saved = await f.saveSession(await f.run("alice"), alice);
    const before = await f.continues(saved, alice, "alice");
    const epochBefore = await f.secretEpoch(first.grantId);
    await f.savePersonal("alice", "fixture-personal-b", first.connectionId);
    const epochAfter = await f.secretEpoch(first.grantId);
    const replaced = await f.runtime("alice", binding);
    const afterContinues = await f.continues(saved, replaced, "alice");
    console.log("OBS personal-account-change", JSON.stringify({
      before, epochBefore, epochAfter, identityChanged: replaced.sessionIdentity !== alice.sessionIdentity,
      afterContinues,
    }));
    expect({
      before, epochAdvanced: epochAfter > epochBefore,
      identityChanged: replaced.sessionIdentity !== alice.sessionIdentity, afterContinues,
    }).toEqual({ before: true, epochAdvanced: true, identityChanged: true, afterContinues: false });
  }, 120_000);

  it("control: an untracked legacy history still resets for another member after an unchanged re-save", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const nativeSessionId = randomUUID();
    const untrackedRun = await f.run("alice", { tracked: false, nativeSessionId });
    const saved = await f.saveSession(untrackedRun, alice);
    await f.reconnectShared("alice", f.credential);
    const bob = await f.runtime("bob", f.sharedBinding());
    const lineage = { agentId: f.agentId, nativeSessionId };
    const untrackedContinues = await f.continues(saved, bob, "bob", lineage);
    const legacyWithoutRecord = {
      params: { sessionId: "thread", paperclipAiCredentialIdentity: saved.params.paperclipAiCredentialIdentity },
      lastRunId: untrackedRun.id,
    };
    const noRecordContinues = await f.continues(legacyWithoutRecord, bob, "bob", lineage);
    console.log("OBS untracked-legacy", JSON.stringify({ untrackedContinues, noRecordContinues }));
    expect({ untrackedContinues, noRecordContinues }).toEqual({ untrackedContinues: false, noRecordContinues: false });
  }, 120_000);
});
