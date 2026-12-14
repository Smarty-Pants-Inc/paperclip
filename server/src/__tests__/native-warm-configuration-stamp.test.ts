import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import {
  agentTaskSessions, agents, assets, closeFileStorageDb, companies, environmentLeases, issueAttachments, companySecretBindings, companySecrets, companySkills, createDb, environments,
  heartbeatRuns, instanceSettings, issueConnectionContentDeletions, issues, projects, type Db,
} from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentService } from "../services/agents.js";
import { agentInstructionRevisionService } from "../services/agent-instruction-revisions.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";
import { secretService } from "../services/secrets.js";
import {
  changedNativeConfigurationStampParts, readNativeConfigurationStamp, readNativeConfigurationStampParts,
  type NativeConfigurationStampPart,
} from "../services/native-runtime/warm-configuration-stamp.js";

const support = await getEmbeddedPostgresTestSupport();
const describeDatabase = support.supported ? describe : describe.skip;

// #22134: a live reply reuses the open Pi only while nothing its run
// prepared from has changed. Every change below happens while the conversation
// is idle (no running run), between two messages, through the real writer.
describeDatabase("warm conversation configuration stamp", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  let f: Awaited<ReturnType<typeof fixture>>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-warm-stamp-");
    db = createDb(database.connectionString, { maxConnections: 4 });
    home = await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-warm-stamp-home-"));
  }, 90_000);
  afterAll(async () => {
    try { if (db) await closeFileStorageDb(db, 1); }
    finally {
      try { await db?.$client.end({ timeout: 1 }); }
      finally {
        try { await database?.cleanup(); }
        finally { if (home) await fs.rm(home, { recursive: true, force: true }); }
      }
    }
  });
  afterEach(() => { vi.unstubAllEnvs(); });
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "warm-stamp-fixture");
    f = await fixture();
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stamp fixture", issuePrefix: `S${companyId.slice(0, 6)}` });
    const [environment] = await db.insert(environments).values({ name: `Stamp sandbox ${companyId}`, driver: "sandbox",
      config: {}, envVars: { REGION: "east" } }).returning();
    const secret = await secretService(db).create(companyId, { name: "Model key", provider: "local_encrypted", value: "first-key" });
    const root = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Stamp agent", adapterConfig: {} });
    await fs.mkdir(root, { recursive: true });
    await fs.writeFile(path.join(root, "AGENTS.md"), "Original instructions");
    const config = { provider: "pi_rpc", model: "openai/gpt-5", lifecycleMode: "warm",
      env: { OPENAI_API_KEY: { type: "secret_ref", secretId: secret.id, version: "latest" } },
      paperclipSkillSync: { desiredSkills: ["stamp-skill"] },
      instructionsBundleMode: "managed", instructionsRootPath: root, instructionsEntryFile: "AGENTS.md", instructionsFilePath: `${root}/AGENTS.md` };
    await db.insert(agents).values({ id: agentId, companyId, name: "Stamp agent", adapterType: "paperclip_runner",
      adapterConfig: config, defaultEnvironmentId: environment.id });
    const [skill] = await db.insert(companySkills).values({ companyId, key: "stamp-skill", slug: "stamp-skill", name: "Stamp skill",
      markdown: "# Stamp skill v1" }).returning();
    const [project] = await db.insert(projects).values({ companyId, name: "Stamp project", env: { STAGE: "one" } }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "active",
      projectId: project.id, status: "in_progress" }).returning();
    const scope = { companyId, agentId, issueId: issue.id };
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issue.id,
      sessionParamsJson: { sessionId: "first" } });
    return { companyId, agentId, environment, secret, config, skill, project, issue, scope };
  }

  const stamp = () => readNativeConfigurationStamp(db, f.scope);
  const actor = { type: "board" as const, userId: "local-board", source: "local_implicit" as const };

  const changes: Array<[string, NativeConfigurationStampPart, () => Promise<unknown>]> = [
    ["model (agent configuration writer)", "agentRuntime",
      () => agentService(db).update(f.agentId, { adapterConfig: { ...f.config, model: "openai/gpt-5-mini" } })],
    ["chat model override on this conversation", "issue",
      () => db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: { model: "anthropic/claude-sonnet-5" } } })
        .where(eq(issues.id, f.issue.id))],
    ["conversation reset (new session generation)", "issue",
      () => db.update(issues).set({ conversationSessionGeneration: sql`${issues.conversationSessionGeneration} + 1` })
        .where(eq(issues.id, f.issue.id))],
    ["selected skill content", "agentRuntime",
      () => db.update(companySkills).set({ markdown: "# Stamp skill v2" }).where(eq(companySkills.id, f.skill.id))],
    ["secret rotation (secret service)", "secrets",
      () => secretService(db).rotate(f.secret.id, { value: "second-key" }, { userId: "local-board" })],
    ["secret binding added", "secrets",
      () => db.insert(companySecretBindings).values({ companyId: f.companyId, secretId: f.secret.id, targetType: "agent",
        targetId: f.agentId, configPath: "env.SECOND_KEY" })],
    ["instructions (instruction revision writer)", "agentRuntime", async () => {
      const instructions = agentInstructionRevisionService(db);
      const initial = (await instructions.readCurrent({ companyId: f.companyId, agentId: f.agentId }, actor))!;
      const committed = await instructions.commit({ companyId: f.companyId, agentId: f.agentId, entryFile: "AGENTS.md",
        content: "Changed instructions", baseRevisionId: initial.revision.id, source: "api" }, actor);
      expect(committed.changed).toBe(true);
    }],
    ["environment env vars", "environments",
      () => db.update(environments).set({ envVars: { REGION: "west" } }).where(eq(environments.id, f.environment.id))],
    ["project env", "project",
      () => db.update(projects).set({ env: { STAGE: "two" } }).where(eq(projects.id, f.project.id))],
    ["instance execution mode", "instanceSettings", async () => {
      await db.insert(instanceSettings).values({ general: { executionMode: "any" } }).onConflictDoNothing();
      await db.update(instanceSettings).set({ general: { executionMode: "kubernetes" } });
    }],
    ["run content deletion requested", "contentDeletions",
      () => db.insert(issueConnectionContentDeletions).values({ companyId: f.companyId, issueId: f.issue.id,
        scope: { runIds: [], invocationIds: [] }, requestedByActorType: "user" })],
    ["run content deletion completed", "contentDeletions", async () => {
      const [request] = await db.insert(issueConnectionContentDeletions).values({ companyId: f.companyId, issueId: f.issue.id,
        scope: { runIds: [], invocationIds: [] }, requestedByActorType: "user" }).returning();
      const requested = await stamp();
      await db.update(issueConnectionContentDeletions).set({ status: "completed", completedAt: new Date() })
        .where(eq(issueConnectionContentDeletions.id, request.id));
      expect(await stamp()).not.toBe(requested);
    }],
    ["attachment added to the conversation", "attachments", async () => {
      const [asset] = await db.insert(assets).values({ companyId: f.companyId, provider: "local", objectKey: `stamp/${randomUUID()}`,
        contentType: "text/plain", byteSize: 4, sha256: "0".repeat(64) }).returning();
      await db.insert(issueAttachments).values({ companyId: f.companyId, issueId: f.issue.id, assetId: asset.id });
    }],
    ["another controller publishes a replacement session on the same row", "taskSession",
      () => db.update(agentTaskSessions).set({ sessionParamsJson: { sessionId: "replacement" } })
        .where(eq(agentTaskSessions.taskKey, f.issue.id))],
    ["saved task session reset", "taskSession",
      () => db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, f.issue.id))],
  ];

  it.each(changes)("an idle-time change is seen by the next message: %s", async (_name, part, change) => {
    const before = await stamp();
    expect(await stamp()).toBe(before);
    await change();
    const after = await stamp();
    expect(after).not.toBe(before);
    expect(before).toEqual(expect.any(String));
    expect(changedNativeConfigurationStampParts(before!, after!)).toContain(part);
    expect(await stamp()).toBe(after);
  });

  it("per-message activity leaves the stamp unchanged, so live replies stay possible", async () => {
    await db.insert(instanceSettings).values({ general: {} }).onConflictDoNothing();
    const before = await stamp();
    // A comment and its run: the issue and agent rows move on every message.
    await db.update(issues).set({ updatedAt: new Date(), status: "in_review" }).where(eq(issues.id, f.issue.id));
    await db.update(agents).set({ status: "running", lastHeartbeatAt: new Date(), updatedAt: new Date() }).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      runtimeMode: "native", nativeIssueId: f.issue.id }).returning();
    await db.update(agents).set({ status: "idle", lastHeartbeatAt: new Date(), updatedAt: new Date() }).where(eq(agents.id, f.agentId));
    await db.update(agentTaskSessions).set({ sessionParamsJson: { sessionId: "first", turn: 2 }, lastRunId: run.id,
      updatedAt: new Date() }).where(eq(agentTaskSessions.taskKey, f.issue.id));
    // Resolving the secret for that run.
    await db.update(companySecrets).set({ lastResolvedAt: new Date(), updatedAt: new Date() }).where(eq(companySecrets.id, f.secret.id));
    await db.update(environments).set({ updatedAt: new Date() }).where(eq(environments.id, f.environment.id));
    expect(await stamp()).toBe(before);
  });

  it("gates: a closed chat, a paused agent or an expired lease refuse a live reply", async () => {
    expect(await stamp()).toEqual(expect.any(String));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    expect(await readNativeConfigurationStampParts(db, f.scope)).toMatchObject({ stamp: null, failedGates: ["agentInvokable"] });
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await db.update(issues).set({ conversationAgentId: null, conversationUserId: null, conversationState: null })
      .where(eq(issues.id, f.issue.id));
    expect(await readNativeConfigurationStampParts(db, f.scope)).toMatchObject({ stamp: null, failedGates: ["conversationOpen"] });
  });

  it("gates: the reused lease must be this agent's running warm lease", async () => {
    // The row a run leaves on a sandbox it keeps running (environment-runtime.ts:4886-4901).
    const warm = { companyId: f.companyId, environmentId: f.environment.id, issueId: f.issue.id, status: "retained",
      leasePolicy: "reuse_by_environment", cleanupStatus: "success", releasedAt: null,
      expiresAt: new Date(Date.now() + 600_000), metadata: { agentId: f.agentId } };
    const [lease] = await db.insert(environmentLeases).values(warm).returning();
    const withLease = { ...f.scope, leaseId: lease.id };
    const live = await readNativeConfigurationStamp(db, withLease);
    expect(live).toEqual(expect.any(String));
    // The lease gates; it is not part of the stamp, so the stored entry stamp still matches.
    expect(live).toBe(await stamp());
    const refused: Array<[string, Record<string, unknown>]> = [
      ["held by a running run", { status: "active", cleanupStatus: null }],
      ["cleanup failed", { cleanupStatus: "failed" }],
      ["sandbox stopped and kept", { metadata: { agentId: f.agentId, sandboxStopAndRetain: { attemptId: "a" } } }],
      ["export resume pending", { metadata: { agentId: f.agentId, nativeWorkspaceExportResume: {} } }],
      ["orphan recovery", { metadata: { agentId: f.agentId, orphanedRunLeaseRecovery: {} } }],
      ["cleanup in flight", { metadata: { agentId: f.agentId, pendingCleanupInFlight: true } }],
      ["another agent's lease", { metadata: { agentId: randomUUID() } }],
      ["ephemeral", { leasePolicy: "ephemeral" }],
      ["released", { status: "released", releasedAt: new Date() }],
      ["expired", { expiresAt: new Date(Date.now() - 1_000) }],
    ];
    for (const [name, change] of refused) {
      await db.update(environmentLeases).set({ ...warm, ...change } as never).where(eq(environmentLeases.id, lease.id));
      expect({ name, ...await readNativeConfigurationStampParts(db, withLease) })
        .toMatchObject({ name, stamp: null, failedGates: ["leaseLive"] });
    }
    // A stored deadline that passed still holds while the provider attests a renewal for the
    // row's own run (Boat does not write its TTL refreshes back).
    const [held] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      runtimeMode: "native", nativeIssueId: f.issue.id }).returning();
    const renewed = (runId: string, until: number) => ({ ...warm, heartbeatRunId: held.id, expiresAt: new Date(Date.now() - 1_000),
      metadata: { agentId: f.agentId, runLeaseRenewal: { runId, until } } });
    await db.update(environmentLeases).set(renewed(held.id, Date.now() + 600_000) as never).where(eq(environmentLeases.id, lease.id));
    expect(await readNativeConfigurationStamp(db, withLease)).toBe(live);
    for (const [runId, until] of [[randomUUID(), Date.now() + 600_000], [held.id, Date.now() - 1_000]] as const) {
      await db.update(environmentLeases).set(renewed(runId, until) as never).where(eq(environmentLeases.id, lease.id));
      expect(await readNativeConfigurationStamp(db, withLease)).toBeNull();
    }
    await db.update(environmentLeases).set({ ...warm, heartbeatRunId: null } as never).where(eq(environmentLeases.id, lease.id));
    expect(await readNativeConfigurationStamp(db, withLease)).toBe(live);
    expect(await readNativeConfigurationStamp(db, { ...f.scope, leaseId: randomUUID() })).toBeNull();
  });

  it("gates: the saved task session must still name the warm entry's run", async () => {
    const run = async () => (await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "succeeded", runtimeMode: "native", nativeIssueId: f.issue.id }).returning())[0]!;
    const [held, other] = [await run(), await run()];
    await db.update(agentTaskSessions).set({ lastRunId: held.id }).where(eq(agentTaskSessions.taskKey, f.issue.id));
    const owned = await readNativeConfigurationStamp(db, { ...f.scope, priorRunId: held.id });
    expect(owned).toEqual(expect.any(String));
    expect(owned).toBe(await stamp());
    await db.update(agentTaskSessions).set({ lastRunId: other.id }).where(eq(agentTaskSessions.taskKey, f.issue.id));
    expect(await readNativeConfigurationStampParts(db, { ...f.scope, priorRunId: held.id }))
      .toMatchObject({ stamp: null, failedGates: ["sessionOwned"] });
  });

  it("STAMP-2: a stamp is kept only when the fence read agrees with what preparation resolved", async () => {
    const pick = (row: typeof f.issue) => ({ assigneeAdapterOverrides: row.assigneeAdapterOverrides,
      executionPolicy: row.executionPolicy, conversationSessionGeneration: row.conversationSessionGeneration,
      projectId: row.projectId, conversationUserId: row.conversationUserId, workspaceSelection: row.workspaceSelection });
    const setModel = (model: string) => db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: { model } } })
      .where(eq(issues.id, f.issue.id)).returning();
    const [a] = await setModel("model-a");
    const admission = await stamp();
    // Preparation reads B, then the board sets A back before the fence.
    const [b] = await setModel("model-b");
    await setModel("model-a");
    const fence = await readNativeConfigurationStampParts(db, { ...f.scope, preparedIssue: pick(b) });
    expect(fence).toMatchObject({ stamp: null, failedGates: ["preparedIssue"] });
    // Without the prepared values the two reads are equal, which is exactly the hole.
    expect(await stamp()).toBe(admission);
    // When preparation resolved what is saved, the fence keeps the stamp.
    expect(await readNativeConfigurationStamp(db, { ...f.scope, preparedIssue: pick(a) })).toBe(admission);
    expect(await readNativeConfigurationStamp(db, { ...f.scope, preparedIssue: { conversationSessionGeneration: 7 } })).toBeNull();
    expect(await readNativeConfigurationStamp(db, { ...f.scope, preparedIssue: { executionWorkspaceId: randomUUID() } })).toBeNull();
  });

  it("a company whose secret values live outside Paperclip never matches", async () => {
    await db.update(companySecrets).set({ managedMode: "external_reference" }).where(eq(companySecrets.id, f.secret.id));
    const first = await readNativeConfigurationStampParts(db, f.scope);
    expect(await stamp()).not.toBe(first.stamp);
    expect(first.parts.externalSecrets).toMatch(/^unverifiable:/);
  });

  it("another company's change does not stale this conversation", async () => {
    const before = await stamp();
    const other = await fixture();
    await secretService(db).rotate(other.secret.id, { value: "other-second-key" }, { userId: "local-board" });
    await db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: { model: "other" } } }).where(eq(issues.id, other.issue.id));
    await agentService(db).update(other.agentId, { adapterConfig: { ...other.config, model: "other" } });
    // The fixture's new environment is instance-wide, so it does move this stamp; compare after it exists.
    const settled = await stamp();
    expect(changedNativeConfigurationStampParts(before!, settled!)).toEqual(["environments"]);
    await db.update(projects).set({ env: { STAGE: "other" } }).where(eq(projects.id, other.project.id));
    expect(await stamp()).toBe(settled);
  });
});
