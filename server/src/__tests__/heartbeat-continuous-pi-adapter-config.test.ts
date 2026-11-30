// BUGS-107: real heartbeat, embedded PG and native executor. The controlled
// provider boundary uses the pinned Codex driver; this archive has no Pi driver.
// These cells prove server-side session selection, not live Pi reconfiguration.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentConfigRevisions, agentTaskSessions, authUsers, companies, companyMemberships, createDb,
  heartbeatRunEvents, heartbeatRuns, issues, principalPermissionGrants } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { agentService } from "../services/agents.js";
import { agentInstructionRevisionService } from "../services/agent-instruction-revisions.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import * as nativeExecutor from "../services/native-runtime/native-session-executor.js";
import { attachPaperclipSessionMetadataToSessionParams, buildEffectiveRunSessionConfigMetadata, resolveTaskSessionConfigFreshness } from "../services/heartbeat/workspaces.js";
import { continuousPiAdapterConfigCompatibility } from "../services/heartbeat/continuous-pi-adapter-config.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createRunnerdNativeSessionBackend } from "../../../packages/paperclip-runner/src/backends/codex-native-backend.js";
import { FakeCodexTransport } from "../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.js";

const SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY = "__smartyContinuousPiAdapterConfig";
const digest = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
type Thread = { bytes: Buffer; turns: Array<Record<string, unknown>> };
type ProviderRecord = { runId: string; threadId: string; before: Buffer; after: Buffer; model: unknown; level: unknown; instructions: string };

describe("BUGS-107 continuous Pi adapterConfig on the real heartbeat road", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const home = createIsolatedTestHome();
  const threads = new Map<string, Thread>();
  const records: ProviderRecord[] = [];
  const executeNative = nativeExecutor.executePaperclipNativeSession;
  let transportSpy: ReturnType<typeof vi.spyOn>;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    vi.stubEnv("PAPERCLIP_PI_OPEN_TURN_MS", "0");
    temporary = await startEmbeddedPostgresTestDatabase("bugs107-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ autoFreshSessionOnRecovery: false, enableAgentChat: true });
    transportSpy = vi.spyOn(nativeExecutor, "executePaperclipNativeSession").mockImplementation(async input => {
      class ProviderTransport extends FakeCodexTransport {
        private selectedModel: unknown;
        private selectedInstructions = "";
        override async request(method: string, params: Record<string, unknown>) {
          if (method === "thread/start" || method === "thread/resume") {
            this.selectedModel = params.model;
            this.selectedInstructions = String(params.baseInstructions ?? params.developerInstructions ?? "");
          }
          const result = await super.request(method, params);
          if (method === "thread/start" || method === "thread/resume") {
            if (method === "thread/start") threads.set(this.threadId, { bytes: Buffer.alloc(0), turns: [] });
            if (!threads.has(this.threadId)) throw new Error(`Unknown saved provider conversation ${this.threadId}`);
            Object.assign(result, { model: this.selectedModel, cwd: input.execution.workspace.cwd });
            Object.assign(result.thread as object, { cwd: input.execution.workspace.cwd, turns: threads.get(this.threadId)!.turns });
          }
          if (method === "thread/read") return { thread: { id: this.threadId, sessionId: this.providerSessionId,
            cwd: input.execution.workspace.cwd, turns: threads.get(this.threadId)?.turns ?? [] } };
          if (method === "thread/turns/list") return { data: (threads.get(this.threadId)?.turns ?? []).map(turn => ({ ...turn, items: [], itemsView: "notLoaded" })), nextCursor: null };
          if (method === "thread/items/list") {
            const turn = threads.get(this.threadId)?.turns.find(turn => turn.id === params.turnId);
            return { data: ((turn?.items ?? []) as object[]).map(item => ({ turnId: params.turnId, item })), nextCursor: null };
          }
          if (method === "turn/start") {
            const thread = threads.get(this.threadId)!;
            const before = Buffer.from(thread.bytes);
            const turnId = `turn-${thread.turns.length + 1}`;
            const model = params.model ?? this.selectedModel;
            const level = input.execution.provider.kind === "pi_rpc" ? input.execution.provider.piRpcThinkingLevel : undefined;
            const line = JSON.stringify({ model, level, input: params.input, instructions: this.selectedInstructions }) + "\n";
            thread.bytes = Buffer.concat([thread.bytes, Buffer.from(line)]);
            const item = { id: `answer-${turnId}`, type: "agentMessage", phase: "final_answer", text: `provider-record model=${model} level=${level} history=${digest(before)}` };
            const turn = { id: turnId, status: "completed", items: [item] };
            thread.turns.push(turn);
            records.push({ runId: input.execution.binding.runId, threadId: this.threadId, before, after: Buffer.from(thread.bytes), model, level,
              instructions: this.selectedInstructions });
            this.push("turn/started", { threadId: this.threadId, turn: { id: turnId, status: "inProgress", items: [] } });
            this.push("item/completed", { threadId: this.threadId, turnId, item });
            this.push("turn/completed", { threadId: this.threadId, turn });
            return { turn: { id: turnId, status: "inProgress", items: [] } };
          }
          return result;
        }
      }
      const backend = createRunnerdNativeSessionBackend(input.execution, {
        runnerInstanceId: input.runnerInstanceId,
        environment: input.runnerEnvironment,
        transportFactory: context => {
          const thread = context?.persistedSession?.driverSessionId ?? randomUUID();
          return new ProviderTransport(thread, context?.persistedSession?.providerSessionId ?? thread);
        },
      });
      return executeNative({ ...input, useRunnerd: false, backend });
    });
    heartbeat = heartbeatService(db);
  }, 90_000);

  afterAll(async () => {
    try { await heartbeat?.drainActiveRunExecutions(); }
    finally {
      transportSpy?.mockRestore();
      await db?.$client.end({ timeout: 0 }); await temporary?.cleanup();
      home.cleanup(); vi.unstubAllEnvs();
    }
  }, 30_000);

  async function seed(config: Record<string, unknown> = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
    const cwd = await mkdtemp(join(tmpdir(), "bugs107-workspace-"));
    await db.insert(companies).values({ id: companyId, name: "BUGS-107", issuePrefix: `B${companyId.slice(0, 5)}` });
    await db.insert(authUsers).values({ id: userId, name: "Conversation owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "operator" });
    await db.insert(principalPermissionGrants).values({ companyId, principalId: userId, principalType: "user", permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
    await db.insert(agents).values({ id: agentId, companyId, name: "BUGS-107 agent", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous", model: "fixture/model-a", piRpcThinkingLevel: "low", cwd, ...config } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep my conversation", status: "todo", responsibleUserId: userId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", assigneeAgentId: agentId });
    return { companyId, agentId, issueId, userId, cwd };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;
  const getAgent = (f: Fixture) => db.select().from(agents).where(eq(agents.id, f.agentId)).then(rows => rows[0]!);
  const getSession = (f: Fixture) => db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId)).then(rows => rows[0]!);
  async function run(f: Fixture) {
    await db.update(issues).set({ status: "todo", conversationState: "active" }).where(eq(issues.id, f.issueId));
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", manualUserWake: true,
      requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect(finished.status, finished.error ?? JSON.stringify(finished.resultJson)).toBe("succeeded");
    const provider = records.find(record => record.runId === run!.id);
    expect(provider).toBeDefined();
    return { finished, provider: provider!, session: await getSession(f) };
  }
  const keep = (prior: Awaited<ReturnType<typeof run>>, next: Awaited<ReturnType<typeof run>>) => {
    expect(next.provider.threadId).toBe(prior.provider.threadId);
    expect(next.provider.before.equals(prior.provider.after)).toBe(true);
    expect(next.finished.nativeSessionId).toBe(prior.finished.nativeSessionId);
    expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { reset: false, taskSessionReused: true } } });
  };
  function evidence(cell: string, prior: Awaited<ReturnType<typeof run>>, next: Awaited<ReturnType<typeof run>>) {
    process.stdout.write(`BUGS107 ${JSON.stringify({ cell, firstRunId: prior.finished.id, nextRunId: next.finished.id,
      firstSessionId: prior.finished.nativeSessionId, nextSessionId: next.finished.nativeSessionId,
      priorBytes: prior.provider.after.length, priorHash: digest(prior.provider.after), nextPrefixHash: digest(next.provider.before),
      sameConversation: prior.provider.threadId === next.provider.threadId, model: next.provider.model, level: next.provider.level,
      freshness: next.finished.resultJson?.configFreshness })}\n`);
  }

  it("cell 1: actual bindEntry without a config revision preserves the conversation bytes", async () => {
    const f = await seed();
    try {
      const root = resolveManagedInstructionsRoot(await getAgent(f));
      await mkdir(root, { recursive: true }); await writeFile(join(root, "AGENTS.md"), "Original instructions\n");
      await db.update(agents).set({ adapterConfig: { ...(await getAgent(f)).adapterConfig,
        instructionsFilePath: join(root, "AGENTS.md") } }).where(eq(agents.id, f.agentId));
      // Adopt current bytes without binding: this is the daily-work saved shape.
      const revisions = agentInstructionRevisionService(db), actor = { type: "board", userId: f.userId, source: "session" } as const;
      const base = (await revisions.readCurrent(f, actor))!;
      const first = await run(f);
      const saved = await revisions.commit({ ...f, entryFile: "AGENTS.md", content: base.content, baseRevisionId: base.revision.id, source: "board" }, actor);
      expect(saved.changed).toBe(false);
      expect(await getAgent(f)).toMatchObject({ adapterConfig: { instructionsBundleMode: "managed", instructionsEntryFile: "AGENTS.md" } });
      expect(await db.select().from(agentConfigRevisions).where(eq(agentConfigRevisions.agentId, f.agentId))).toHaveLength(0);
      // Force the previous-release, no receipt road as for an existing SMA row.
      const params = { ...first.session.sessionParamsJson }; delete params[SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY];
      await db.update(agentTaskSessions).set({ sessionParamsJson: params }).where(eq(agentTaskSessions.id, first.session.id));
      const next = await run(f); evidence("1 binding-only", first, next); keep(first, next);
      const beforeHashes = first.session.sessionParamsJson!.__paperclipConfigCategoryFingerprints as Record<string, string>;
      const afterHashes = next.session.sessionParamsJson!.__paperclipConfigCategoryFingerprints as Record<string, string>;
      // Without shared object storage, Paperclip has no durable instructions
      // head; the local fallback also records binding in the instructions
      // category. The exact equal-instructions SMA shape is separately guarded.
      expect(beforeHashes.instructions).not.toBe(afterHashes.instructions);
      expect(beforeHashes.adapterConfig).not.toBe(afterHashes.adapterConfig);
      expect(next.session.sessionParamsJson?.[SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY]).toMatchObject({ version: 1,
        keyFingerprints: { provider: expect.stringMatching(/^v1:sha256:[0-9a-f]{64}$/), instructionsBundleMode: expect.any(String), instructionsEntryFile: expect.any(String) } });
      expect(JSON.stringify(next.session.sessionParamsJson?.[SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY])).not.toContain(f.cwd);
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it("cell 2: model and level run on the same conversation, provider records the new model", async () => {
    const f = await seed();
    try {
      const first = await run(f);
      await agentService(db).update(f.agentId, { adapterConfig: { ...(await getAgent(f)).adapterConfig, model: "fixture/model-b", piRpcThinkingLevel: "high" } }, { recordRevision: { source: "bugs107-model" } });
      const next = await run(f); evidence("2 model-level", first, next); keep(first, next);
      expect(next.provider.model).toBe("fixture/model-b"); expect(next.provider.level).toBe("high");
      expect(next.provider.after.toString()).toContain('"model":"fixture/model-b","level":"high"');
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it("cell 3: provider change resets by name instead of carrying adapterConfig", async () => {
    const f = await seed();
    try {
      const first = await run(f);
      // Preserve the saved task-session row, as on a config arriving from an
      // older release; the public provider-save path eagerly deletes it.
      const before = await getAgent(f);
      const after = { ...before, adapterConfig: { ...before.adapterConfig, provider: "codex", codexPermissionMode: "never" } };
      await db.update(agents).set({ adapterConfig: after.adapterConfig }).where(eq(agents.id, f.agentId));
      await db.insert(agentConfigRevisions).values({ companyId: f.companyId, agentId: f.agentId, beforeConfig: before, afterConfig: after,
        changedKeys: ["adapterConfig"], source: "bugs107-provider" });
      const next = await run(f); evidence("3 provider reset", first, next);
      expect(next.finished.nativeSessionId).not.toBe(first.finished.nativeSessionId);
      expect(next.provider.before.length).toBe(0);
      expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { reset: true,
        resetReasons: expect.arrayContaining([expect.stringContaining("provider")]) } } });
      const log = await heartbeat.readLog(next.finished.id);
      expect((log.content.match(/Skipping saved session resume/g) ?? [])).toHaveLength(1);
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it("cell 4: responsible-user change without managed AI follows !managedAiRuntime and keeps the session", async () => {
    const f = await seed();
    try {
      const first = await run(f), other = randomUUID();
      await db.insert(authUsers).values({ id: other, name: "Other responsible person", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "operator" });
      await db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalId: other, principalType: "user", permissionKey: "agents:configure", scope: { agentIds: [f.agentId] } });
      await db.update(issues).set({ responsibleUserId: other, conversationUserId: other }).where(eq(issues.id, f.issueId));
      const next = await run({ ...f, userId: other }); evidence("4 responsible-user no managed AI", first, next); keep(first, next);
      expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { credentialIdentityResetRunId: null } } });
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it("cell 5: unknown key resets by its exact key name, with one notice line", async () => {
    const f = await seed();
    try {
      const first = await run(f);
      // Direct/unrevisioned settings arrival: the saved map may name this
      // reset, but cannot authorize a keep without a category-hash match.
      await db.update(agents).set({ adapterConfig: { ...(await getAgent(f)).adapterConfig, futureUnknownOption: "changed" } }).where(eq(agents.id, f.agentId));
      expect(await db.select().from(agentConfigRevisions).where(eq(agentConfigRevisions.agentId, f.agentId))).toHaveLength(0);
      const next = await run(f); evidence("5 unknown reset", first, next);
      expect(next.finished.nativeSessionId).not.toBe(first.finished.nativeSessionId);
      expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { reset: true,
        resetReasons: expect.arrayContaining(["continuous_pi_adapter_config_changed:futureUnknownOption"]) } } });
      const log = await heartbeat.readLog(next.finished.id);
      expect((log.content.match(/Skipping saved session resume/g) ?? [])).toHaveLength(1);
      expect(log.content).toContain("continuous_pi_adapter_config_changed:futureUnknownOption");
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it.each(["futureUnknownOption", "command"])("pre-receipt row: binding change plus unsafe %s resets by name", async key => {
    const f = await seed();
    try {
      const root = resolveManagedInstructionsRoot(await getAgent(f));
      await mkdir(root, { recursive: true }); await writeFile(join(root, "AGENTS.md"), "Original instructions\n");
      const first = await run(f);
      const params = { ...first.session.sessionParamsJson };
      delete params[SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY];
      await db.update(agentTaskSessions).set({ sessionParamsJson: params }).where(eq(agentTaskSessions.id, first.session.id));
      await agentService(db).update(f.agentId, { adapterConfig: { ...(await getAgent(f)).adapterConfig, [key]: "different" } },
        { recordRevision: { source: "bugs107-unsafe-addition" } });
      const revisions = agentInstructionRevisionService(db), actor = { type: "board", userId: f.userId, source: "session" } as const;
      const base = (await revisions.readCurrent(f, actor))!;
      await revisions.commit({ ...f, entryFile: "AGENTS.md", content: base.content, baseRevisionId: base.revision.id, source: "board" }, actor);
      const next = await run(f); evidence(`pre-receipt ${key} unsafe`, first, next);
      expect(next.provider.threadId).not.toBe(first.provider.threadId);
      expect(next.provider.before.length).toBe(0);
      expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { reset: true,
        resetReasons: expect.arrayContaining([`continuous_pi_adapter_config_changed:${key}`]) } } });
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it.each([{ provider: "codex", codexPermissionMode: "never" }, { provider: "pi_rpc", sessionContinuity: "paperclip" }])(
    "cell 6: non-continuous $provider keeps the base reset policy and no seam metadata", async config => {
      const f = await seed(config);
      try {
        const first = await run(f);
        expect(first.session.sessionParamsJson).not.toHaveProperty(SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY);
        await agentService(db).update(f.agentId, { adapterConfig: { ...(await getAgent(f)).adapterConfig, instructionsEntryFile: "NEW.md" } });
        const next = await run(f); evidence("6 unchanged base policy", first, next);
        expect(next.finished.nativeSessionId).not.toBe(first.finished.nativeSessionId);
        expect(next.session.sessionParamsJson).not.toHaveProperty(SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY);
        expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { reset: true,
          resetReasons: ["effective run configuration changed: adapter config, instructions"] } } });
      } finally { await rm(f.cwd, { recursive: true, force: true }); }
    }, 30_000);

  it("existing instructions keep: two actual saves are delivered to the continued provider conversation", async () => {
    const f = await seed();
    try {
      const root = resolveManagedInstructionsRoot(await getAgent(f));
      await mkdir(root, { recursive: true }); await writeFile(join(root, "AGENTS.md"), "Instruction v1: ALPHA\n");
      const revisions = agentInstructionRevisionService(db), actor = { type: "board", userId: f.userId, source: "session" } as const;
      let base = (await revisions.readCurrent(f, actor))!;
      await revisions.commit({ ...f, entryFile: "AGENTS.md", content: base.content, baseRevisionId: base.revision.id, source: "board" }, actor);
      let prior = await run(f);
      expect(prior.provider.instructions).toContain("Instruction v1: ALPHA");
      for (const content of ["Instruction v2: BANANA\n", "Instruction v3: CHERRY\n"]) {
        base = (await revisions.readCurrent(f, actor))!;
        await revisions.commit({ ...f, entryFile: "AGENTS.md", content, baseRevisionId: base.revision.id, source: "board" }, actor);
        const next = await run(f); evidence("instructions actual save", prior, next); keep(prior, next);
        expect(next.provider.instructions).toContain(content.trim());
        expect(await readFile(join(root, "AGENTS.md"), "utf8")).toBe(content);
        prior = next;
      }
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it.each(["responsibleUserId", "grantId", "secretId", "credentialEpoch"])(
    "managed AI %s in effective adapterConfig is never carryable", async key => {
      // Shape only, no real managed credential resolution or secret values.
      const identity = { responsibleUserId: "owner-a", grantId: "grant-a", secretId: "secret-a", credentialEpoch: 1 };
      const f = await seed({ managedAiConnection: { sessionIdentity: identity, identity } });
      try {
        const first = await run(f);
        const changed = { ...identity, [key]: key === "credentialEpoch" ? 2 : "different" };
        await agentService(db).update(f.agentId, { adapterConfig: { ...(await getAgent(f)).adapterConfig,
          managedAiConnection: { sessionIdentity: changed, identity: changed } } }, { recordRevision: { source: "bugs107-managed-shape" } });
        const next = await run(f); evidence(`managed AI ${key} boundary`, first, next);
        expect(next.finished.nativeSessionId).not.toBe(first.finished.nativeSessionId);
        expect(next.finished.resultJson).toMatchObject({ configFreshness: { session: { reset: true,
          resetReasons: expect.arrayContaining(["continuous_pi_adapter_config_changed:managedAiConnection"]) } } });
      } finally { await rm(f.cwd, { recursive: true, force: true }); }
    }, 30_000);

  it("never-OK: every real-shaped stored hash is byte-equal to the pristine 4cf9b5c1 builder", async () => {
    type Input = Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0];
    const rows = JSON.parse(await readFile(new URL("./fixtures/bugs107-baseline-fingerprints.json", import.meta.url), "utf8")) as
      Array<{ name: string; input: Input; fingerprint: string; adapterHash: string }>;
    for (const row of rows) {
      const metadata = await buildEffectiveRunSessionConfigMetadata(row.input);
      expect(metadata.fingerprint, row.name).toBe(row.fingerprint);
      expect(metadata.categoryFingerprints.adapterConfig, row.name).toBe(row.adapterHash);
    }
    process.stdout.write(`BUGS107 baseline-hash-guard ${rows.length}/${rows.length} byte-equal; no newly mismatching row\n`);
  });

  it("SMA-2057 exact saved shape: only bundleMode/entryFile added, instructions equal, per-key proof keeps it", async () => {
    const f = await seed();
    try {
      const root = resolveManagedInstructionsRoot(await getAgent(f));
      const content = "SMA-2057 unchanged managed instructions\n";
      await mkdir(root, { recursive: true }); await writeFile(join(root, "AGENTS.md"), content);
      const config = { ...(await getAgent(f)).adapterConfig, instructionsRootPath: root, instructionsFilePath: join(root, "AGENTS.md") };
      const input = { adapterType: "paperclip_runner", effectiveAdapterConfig: config,
        managedInstructions: { entryFile: "AGENTS.md", contentHash: `sha256:${digest(content)}` },
        agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: {}, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] };
      const stored = await buildEffectiveRunSessionConfigMetadata(input);
      const currentInput = { ...input, effectiveAdapterConfig: { ...config, instructionsBundleMode: "managed", instructionsEntryFile: "AGENTS.md" } };
      const current = await buildEffectiveRunSessionConfigMetadata(currentInput);
      expect(stored.categoryFingerprints.instructions).toBe(current.categoryFingerprints.instructions);
      expect(stored.categories.filter(key => stored.categoryFingerprints[key] !== current.categoryFingerprints[key])).toEqual(["adapterConfig"]);
      const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: randomUUID() }, null, stored)!;
      const compatibility = await continuousPiAdapterConfigCompatibility(db, { agent: await getAgent(f), metadataInput: currentInput, currentMetadata: current,
        storedParams: params, previousRunId: null, allowKeep: true, compositions: [{}, { retainManagedInstructionPaths: true }] });
      expect(compatibility.resetReason).toBeNull(); expect(compatibility.compatibleMetadata).toHaveLength(1);
      const decision = resolveTaskSessionConfigFreshness({ hasTaskSession: true, taskSessionParams: params, configMetadata: current,
        configuredModel: null, preserveSessionOnModelChange: true, compatibleCategoryMetadata: compatibility.compatibleMetadata });
      expect(decision).toMatchObject({ reset: false, changedCategories: [] });
      // A save records per-key hashes but cannot change the category builder.
      current.continuousPiAdapterConfig = compatibility.receipt;
      const saved = attachPaperclipSessionMetadataToSessionParams({ sessionId: randomUUID() }, null, current)!;
      expect(saved.__paperclipConfigCategoryFingerprints).toEqual(current.categoryFingerprints);
      expect(saved[SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY]).toMatchObject({ keyFingerprints: { instructionsEntryFile: expect.any(String) } });
      process.stdout.write(`BUGS107 exact-SMA2057 stored=${stored.categoryFingerprints.adapterConfig} current=${current.categoryFingerprints.adapterConfig} instructionsEqual=true reset=${decision.reset}\n`);
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  });

  it("pre-receipt copy to read-only binding: recorded run path proves a keep with no config revisions", async () => {
    const f = await seed();
    try {
      const root = resolveManagedInstructionsRoot(await getAgent(f));
      await mkdir(root, { recursive: true }); await writeFile(join(root, "AGENTS.md"), "Recorded editable-copy bytes\n");
      const revisions = agentInstructionRevisionService(db), actor = { type: "board", userId: f.userId, source: "session" } as const;
      const base = (await revisions.readCurrent(f, actor))!;
      await revisions.commit({ ...f, entryFile: "AGENTS.md", content: base.content, baseRevisionId: base.revision.id, source: "board" }, actor);
      const first = await run(f), agent = await getAgent(f);
      const profile = first.finished.runnerProfileJson as unknown as { nativeExecutionInput: { runtimeContext: { instructions: {
        workingCopy: { rootPath: string; entryPath: string } } } } };
      const copy = profile.nativeExecutionInput.runtimeContext.instructions.workingCopy;
      expect(copy.rootPath).not.toBe(root);
      // Both legacy instruction-only and newer agent-directory copies exist.
      expect(copy.entryPath).toMatch(/^(?:instructions\/)?AGENTS\.md$/);
      expect(await db.select().from(agentConfigRevisions).where(eq(agentConfigRevisions.agentId, f.agentId))).toHaveLength(0);
      const currentInput = { adapterType: "paperclip_runner", effectiveAdapterConfig: { ...agent.adapterConfig, instructionsFilePath: join(root, "AGENTS.md") },
        managedInstructions: { entryFile: "AGENTS.md", contentHash: `sha256:${digest(base.content)}` },
        agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: {}, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] };
      const stored = await buildEffectiveRunSessionConfigMetadata({ ...currentInput, retainManagedInstructionPaths: true,
        effectiveAdapterConfig: { ...currentInput.effectiveAdapterConfig, instructionsFilePath: join(copy.rootPath, copy.entryPath) } });
      const current = await buildEffectiveRunSessionConfigMetadata(currentInput);
      expect(stored.categoryFingerprints.adapterConfig).not.toBe(current.categoryFingerprints.adapterConfig);
      const compatibility = await continuousPiAdapterConfigCompatibility(db, { agent, metadataInput: currentInput, currentMetadata: current,
        storedParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: first.finished.nativeSessionId }, null, stored),
        previousRunId: first.finished.id, allowKeep: true, compositions: [{}, { retainManagedInstructionPaths: true }] });
      expect(compatibility.resetReason).toBeNull(); expect(compatibility.compatibleMetadata).toHaveLength(1);
      process.stdout.write(`BUGS107 copied-path-proof firstRunId=${first.finished.id} noConfigRevisions=true priorCopyRootIsBindingRoot=false keepProof=true\n`);
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  }, 30_000);

  it("connection instruction snapshots remain non-carryable; the observed map can only name the reset", async () => {
    const f = await seed();
    try {
      const agent = await getAgent(f);
      const oldInput = { adapterType: "paperclip_runner", effectiveAdapterConfig: { ...agent.adapterConfig,
        paperclipConnectionInstructions: { version: 1, connections: [{ id: "app-a", instructions: "Old connection instructions canary" }] } },
        agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: {}, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] };
      const stored = await buildEffectiveRunSessionConfigMetadata(oldInput);
      stored.continuousPiAdapterConfig = (await continuousPiAdapterConfigCompatibility(db, { agent, metadataInput: oldInput, currentMetadata: stored,
        storedParams: null, previousRunId: null, allowKeep: true, compositions: [{}] })).receipt;
      const currentInput = { ...oldInput, effectiveAdapterConfig: { ...oldInput.effectiveAdapterConfig, paperclipConnectionInstructions: null } };
      const current = await buildEffectiveRunSessionConfigMetadata(currentInput);
      const compatibility = await continuousPiAdapterConfigCompatibility(db, { agent, metadataInput: currentInput, currentMetadata: current,
        storedParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: randomUUID() }, null, stored), previousRunId: null, allowKeep: true, compositions: [{}] });
      expect(compatibility.compatibleMetadata).toHaveLength(0);
      expect(compatibility.resetReason).toBe("continuous_pi_adapter_config_changed:paperclipConnectionInstructions");
      expect(JSON.stringify(stored.continuousPiAdapterConfig)).not.toContain("Old connection instructions canary");
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  });

  it("old model_inputs composition restores recorded model/level without adding a new policy", async () => {
    const f = await seed();
    try {
      const before = await getAgent(f);
      await agentService(db).update(f.agentId, { adapterConfig: { ...before.adapterConfig, model: "fixture/model-b", piRpcThinkingLevel: "high" } },
        { recordRevision: { source: "bugs107-old-model-composition" } });
      const input = { adapterType: "paperclip_runner", effectiveAdapterConfig: before.adapterConfig,
        agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: {}, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] };
      const stored = await buildEffectiveRunSessionConfigMetadata({ ...input, continuousPiFingerprintComposition: "model_inputs" });
      const agent = await getAgent(f), currentInput = { ...input, effectiveAdapterConfig: agent.adapterConfig };
      const current = await buildEffectiveRunSessionConfigMetadata(currentInput);
      const compatibility = await continuousPiAdapterConfigCompatibility(db, { agent, metadataInput: currentInput, currentMetadata: current,
        storedParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: randomUUID() }, null, stored), previousRunId: null, allowKeep: true,
        compositions: [{}, { continuousPiFingerprintComposition: "model_inputs" }] });
      expect(compatibility.resetReason).toBeNull(); expect(compatibility.compatibleMetadata).toHaveLength(1);
    } finally { await rm(f.cwd, { recursive: true, force: true }); }
  });
});
