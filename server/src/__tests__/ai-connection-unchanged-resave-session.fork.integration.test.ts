import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import {
  agents, agentTaskSessions, companies, companyMemberships, companySecrets, connectionGrants, createDb, heartbeatRuns, issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { toolAccessService } from "../services/tool-access.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import {
  SHARED_AUDIENCE_KEY, readSharedAudience, sharedAudienceForSave, stampReadTrackedRun,
} from "../services/managed-ai-session-personal-use.js";

// Real Postgres, the real AI connection save path, the real managed AI runtime, the real session save and the real
// session preparation decision for a non-plugin paperclip_runner agent on one tracked native session UUID. PARTIAL:
// no adapter, provider or Runner process runs.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type TaskSession = typeof agentTaskSessions.$inferSelect;
type Saved = { params: Record<string, unknown>; lastRunId: string; taskSession: TaskSession };
type Decision = { continues: boolean; taskResumeSessionId: string | null; resetTaskSession: boolean };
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

/** A company with two active members, its non-plugin Runner agent, one task, and a shared (organization) AI account. */
async function company(credential = "fixture-shared") {
  const companyId = randomUUID();
  const agentId = randomUUID();
  const issueId = randomUUID();
  const nativeSessionId = randomUUID();
  await db.insert(companies).values({
    id: companyId, name: "Unchanged resave", issuePrefix: `UR${companyId.slice(0, 6).toUpperCase()}`,
  });
  const [agent] = await db.insert(agents).values({
    id: agentId, companyId, name: "Nova", adapterType: "paperclip_runner",
    adapterConfig: { provider: "claude", model: "fixture-model" }, runtimeConfig: {}, permissions: {},
  }).returning();
  await db.insert(companyMemberships).values(["alice", "bob"].map((principalId) => ({
    companyId, principalId, principalType: "user", status: "active", membershipRole: "member",
  })));
  await db.insert(issues).values({
    id: issueId, companyId, title: "Shared task", status: "in_progress", workMode: "standard", assigneeAgentId: agentId,
  });
  const sharedInput = {
    provider: "anthropic" as const, method: "api_key" as const, ownership: "shared" as const,
    name: "Company key", apiKey: credential, agentIds: [] as string[], allAgents: true,
  };
  const service = aiConnectionService(db);
  const shared = await service.save(companyId, "alice", sharedInput, credential);
  const bindings = new WeakMap<Runtime, Record<string, unknown>>();

  const sharedBinding = () => ({ provider: "anthropic", method: "api_key", mode: "shared", ...shared });
  const runtime = async (person: string, binding: Record<string, unknown>) => {
    const prepared = await prepareManagedAiRuntime(db, {
      companyId, agentId, responsibleUserId: person, adapterType: "paperclip_runner",
      binding: binding as never, config: { provider: "claude", model: "fixture-model" },
    });
    runtimes.push(prepared);
    bindings.set(prepared, binding);
    return prepared;
  };

  /** The session preparation's managed-AI decision, as production makes it (session-preparation.ts:137-143). */
  const prepareSession = async (person: string, runtime: Runtime, taskSession: TaskSession | null) => {
    return await prepareHeartbeatSession(db, {
      run: { id: randomUUID(), createdAt: new Date() },
      agent: agent!,
      task: { context: { issueId, taskKey: issueId }, issueRef: { id: issueId }, issueContext: null,
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: (taskSession?.sessionParamsJson ?? null) as Record<string, unknown> | null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: runtime.config as Record<string, unknown>, agentIdentity: undefined, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: runtime, responsibleUserId: person,
        aiBinding: bindings.get(runtime) as never, requestedAiBinding: undefined, secretManifest: [],
        runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null } as never,
      environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null,
        selectedEnvironmentForConfig: null } as never,
      getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
    } as never);
  };

  /** Saves the task session row as a completed turn does: one native session UUID from params to lineage. */
  const saveSession = async (person: string, run: { id: string }, runtime: Runtime, continued?: Saved): Promise<Saved> => {
    const baseline = await prepareSession(person, runtime, null);
    const carry = continued
      ? { continued: true, previous: readSharedAudience(continued.params, continued.lastRunId) }
      : { continued: false, previous: null };
    const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: nativeSessionId }, null,
      { ...baseline.sessionConfigMetadata, aiCredentialIdentity: runtime.sessionIdentity } as never,
      await sharedAudienceForSave(db, { companyId, runId: run.id, carry })) as Record<string, unknown>;
    const [row] = await db.insert(agentTaskSessions).values({
      companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: params, sessionDisplayId: nativeSessionId, lastRunId: run.id,
    }).returning();
    return { params, lastRunId: run.id, taskSession: row! };
  };

  /** A native run of the task. The claim stamps it (queue.ts) unless it is the untracked legacy control. */
  const run = async (person: string, options: { tracked?: boolean } = {}) => {
    const [row] = await db.insert(heartbeatRuns).values({
      companyId, agentId, invocationSource: "on_demand", status: "succeeded", responsibleUserId: person,
      contextSnapshot: { issueId }, issueId, nativeIssueId: issueId, nativeSessionId,
    }).returning();
    if (options.tracked !== false) await stampReadTrackedRun(db, { companyId, runId: row!.id });
    return row!;
  };

  const decision = async (saved: Saved, runtime: Runtime, person: string): Promise<Decision> => {
    const prepared = await prepareSession(person, runtime, saved.taskSession);
    return { continues: prepared.taskSessionCredentialCompatible,
      taskResumeSessionId: prepared.taskResumeSessionId, resetTaskSession: prepared.resetTaskSession };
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
    companyId, agentId, issueId, nativeSessionId, adapterType: agent!.adapterType, shared, sharedInput, credential,
    sharedBinding, runtime, saveSession, run, decision, secretEpoch, reconnectShared, savePersonal,
  };
}

describe("re-saving an unchanged shared AI account keeps its task conversation", () => {
  it("RED: an authorized member's comment resumes the same conversation after an unchanged re-save", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const aliceRun = await f.run("alice");
    const saved = await f.saveSession("alice", aliceRun, alice);
    const bobBefore = await f.runtime("bob", f.sharedBinding());
    const before = await f.decision(saved, bobBefore, "bob");
    const epochBefore = await f.secretEpoch();
    const again = await f.reconnectShared("alice", f.credential);
    const epochAfter = await f.secretEpoch();
    const bobAfter = await f.runtime("bob", f.sharedBinding());
    const after = await f.decision(saved, bobAfter, "bob");
    console.log("OBS unchanged-resave", JSON.stringify({
      fixture: { adapterType: f.adapterType, environmentDriver: null, nativeSessionId: f.nativeSessionId,
        runSessionId: aliceRun.nativeSessionId, savedSessionId: saved.params.sessionId },
      before, epochBefore, epochAfter, after,
      storedIdentity: saved.params.paperclipAiCredentialIdentity, bobIdentity: bobAfter.sessionIdentity,
    }));
    expect(again).toEqual(f.shared);
    expect({
      fixture: { adapterType: f.adapterType, sameSessionId: saved.params.sessionId === aliceRun.nativeSessionId && f.nativeSessionId === aliceRun.nativeSessionId },
      before: { continues: before.continues, resumed: before.taskResumeSessionId === f.nativeSessionId, reset: before.resetTaskSession },
      epochUnchanged: epochAfter === epochBefore,
      after: { continues: after.continues, resumed: after.taskResumeSessionId === f.nativeSessionId, reset: after.resetTaskSession },
    }).toEqual({
      fixture: { adapterType: "paperclip_runner", sameSessionId: true },
      before: { continues: true, resumed: true, reset: false },
      epochUnchanged: true,
      after: { continues: true, resumed: true, reset: false },
    });
  }, 120_000);

  it("RED: revoking and reconnecting the shared account with the same credential advances the epoch and resets the conversation", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const saved = await f.saveSession("alice", await f.run("alice"), alice);
    const bobBefore = await f.runtime("bob", f.sharedBinding());
    const before = await f.decision(saved, bobBefore, "bob");
    const epochBefore = await f.secretEpoch();
    const revoked = await toolAccessService(db).revokeConnectionGrant(
      f.shared.connectionId, f.shared.grantId, { actorType: "user", actorId: "alice" },
    );
    expect(revoked.status).toBe("revoked");
    const again = await f.reconnectShared("alice", f.credential);
    const epochAfter = await f.secretEpoch();
    const bobAfter = await f.runtime("bob", f.sharedBinding());
    const after = await f.decision(saved, bobAfter, "bob");
    console.log("OBS revoked-same-key-reconnect", JSON.stringify({ before, epochBefore, epochAfter, after }));
    expect(again).toEqual(f.shared);
    expect({
      before: { continues: before.continues, resumed: before.taskResumeSessionId === f.nativeSessionId },
      epochAdvanced: epochAfter > epochBefore,
      after: { continues: after.continues, resumed: after.taskResumeSessionId !== null },
    }).toEqual({
      before: { continues: true, resumed: true },
      epochAdvanced: true,
      after: { continues: false, resumed: false },
    });
  }, 120_000);

  it("control: reconnecting the shared account to a different credential still resets the conversation", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const saved = await f.saveSession("alice", await f.run("alice"), alice);
    const bobBefore = await f.runtime("bob", f.sharedBinding());
    const before = await f.decision(saved, bobBefore, "bob");
    const epochBefore = await f.secretEpoch();
    await f.reconnectShared("alice", "fixture-other-account");
    const epochAfter = await f.secretEpoch();
    const bobAfter = await f.runtime("bob", f.sharedBinding());
    const after = await f.decision(saved, bobAfter, "bob");
    console.log("OBS different-account-reconnect", JSON.stringify({ before, epochBefore, epochAfter, after }));
    expect({
      before: before.continues, epochAdvanced: epochAfter > epochBefore,
      after: { continues: after.continues, resumed: after.taskResumeSessionId !== null },
    }).toEqual({ before: true, epochAdvanced: true, after: { continues: false, resumed: false } });
  }, 120_000);

  it("control: a personal account credential change still resets its owner's conversation", async () => {
    const f = await company();
    const first = await f.savePersonal("alice", "fixture-personal-a");
    const binding = { provider: "anthropic", method: "api_key", mode: "delegated", ...first };
    const alice = await f.runtime("alice", binding);
    const saved = await f.saveSession("alice", await f.run("alice"), alice);
    const before = await f.decision(saved, alice, "alice");
    const epochBefore = await f.secretEpoch(first.grantId);
    await f.savePersonal("alice", "fixture-personal-b", first.connectionId);
    const epochAfter = await f.secretEpoch(first.grantId);
    const replaced = await f.runtime("alice", binding);
    const after = await f.decision(saved, replaced, "alice");
    console.log("OBS personal-account-change", JSON.stringify({
      before, epochBefore, epochAfter, identityChanged: replaced.sessionIdentity !== alice.sessionIdentity,
      after,
    }));
    expect({
      before: { continues: before.continues, resumed: before.taskResumeSessionId === f.nativeSessionId },
      epochAdvanced: epochAfter > epochBefore,
      identityChanged: replaced.sessionIdentity !== alice.sessionIdentity,
      after: { continues: after.continues, resumed: after.taskResumeSessionId !== null },
    }).toEqual({
      before: { continues: true, resumed: true },
      epochAdvanced: true, identityChanged: true,
      after: { continues: false, resumed: false },
    });
  }, 120_000);

  it("control: an untracked legacy history still resets for another member after an unchanged re-save", async () => {
    const f = await company();
    const alice = await f.runtime("alice", f.sharedBinding());
    const untrackedRun = await f.run("alice", { tracked: false });
    const saved = await f.saveSession("alice", untrackedRun, alice);
    await f.reconnectShared("alice", f.credential);
    const bob = await f.runtime("bob", f.sharedBinding());
    const untracked = await f.decision(saved, bob, "bob");
    const { [SHARED_AUDIENCE_KEY]: _noRecord, ...legacyParams } = saved.params;
    const legacyWithoutRecord: Saved = {
      ...saved, params: legacyParams,
      taskSession: { ...saved.taskSession, sessionParamsJson: legacyParams },
    };
    const noRecord = await f.decision(legacyWithoutRecord, bob, "bob");
    console.log("OBS untracked-legacy", JSON.stringify({ untracked, noRecord }));
    expect({ untracked: untracked.continues, noRecord: noRecord.continues })
      .toEqual({ untracked: false, noRecord: false });
  }, 120_000);
});
