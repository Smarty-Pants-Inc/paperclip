import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, companySecretBindings, companySecretVersions, createDb, heartbeatRuns,
  issues, projects } from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";
import { prepareHeartbeatExecutionConfiguration, type HeartbeatExecutionConfigurationInput } from "../services/heartbeat/execution-configuration.js";
import { ConfigurationSupersededFailure } from "../services/heartbeat/execution-configuration-fence.js";
import { ConfigurationIncompleteFailure } from "../services/heartbeat/run-preparation.js";
import { reserveRunBudget } from "../services/budget-reservations.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { secretService } from "../services/secrets.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { environmentService } from "../services/environments.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const support = recoveryPostgresSupport;
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping native recovery dispatch fence tests: ${support.reason}`);

type RecoveryKind = "bootstrap_incomplete" | "resume_dead_runner" | "reattach_existing_runner" | "reattach_remote_runner";

// A native run recovered after a server restart keeps its immutable saved execution input, but a
// recovery that starts a fresh Runner (an incomplete bootstrap, or a dead Runner resumed from its
// checkpoint) resolves the environment and secrets again. That newly consumed manifest must pass the
// same locked check as a fresh dispatch. Adopting a still-running Runner consumes nothing new.
// Real preparation, real budget admission and the real run-dispatch gate; the dispatch callback is
// the Runner launch and records the environment it would hand over.
describePostgres("native restart recovery launches pass the consumed-secret check (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("native-recovery-dispatch-fence-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-native-recovery-fence-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);
  afterEach(() => { vi.restoreAllMocks(); });
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function seed(value: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID();
    const userId = `native-recovery-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Recovery user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Recovery fence company", issuePrefix: `N${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Recovery fence project" });
    const secret = await secretService(db).create(companyId, { name: "DEPLOY_TOKEN", provider: "local_encrypted", value });
    const adapterConfig = { provider: "codex", env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: secret.id } } };
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Recovery agent", adapterType: "paperclip_runner",
      status: "running", adapterConfig, runtimeConfig: {} }).returning();
    await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId, configPath: "env.DEPLOY_TOKEN" });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Recovery fixture", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    // The run being recovered: native, running, bound to its issue.
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue",
      status: "running", runtimeMode: "native", contextSnapshot: { issueId } }).returning();
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId));
    return { companyId, agentId, issueId, projectId, userId, secretId: secret.id, agent: agent!, run: run!, adapterConfig };
  }

  // Preparation for a run that carries its saved (immutable) native execution input.
  async function prepareRecovery(f: Awaited<ReturnType<typeof seed>>, kind: RecoveryKind) {
    const environment = await environmentService(db).ensureLocalEnvironment();
    const live = kind === "reattach_existing_runner" || kind === "reattach_remote_runner";
    const result = await prepareHeartbeatExecutionConfiguration(db, {
      run: f.run, agent: f.agent,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: f.userId,
        adoptingLiveRunner: kind === "reattach_remote_runner", liveRunnerAdoption: live,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: f.adapterConfig, aiBinding: undefined },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace" },
      environment: { selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment, environmentSelectionSnapshot: null,
        resolvedInstanceSettings: await instanceSettingsService(db).get(),
        // Preparation reads only whether the saved input exists and carries its runtime context.
        persistedNativeExecutionInput: { schema: "paperclip.native-execution-input.v7", runtimeContext: {} } as unknown as
          HeartbeatExecutionConfigurationInput["environment"]["persistedNativeExecutionInput"] },
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db), appendRunEvent: vi.fn(), finalizeAiConnectionBusyDeferral: vi.fn() },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    } as HeartbeatExecutionConfigurationInput);
    if (!result.prepared) throw new Error("recovery preparation did not complete");
    return result;
  }

  // Budget admission, then the final ownership gate with the preparation's fence, then the Runner launch.
  async function dispatch(f: Awaited<ReturnType<typeof seed>>, prepared: Awaited<ReturnType<typeof prepareRecovery>>) {
    const launched: string[] = [];
    const reservation = await reserveRunBudget(db, f.companyId, f.run.id, f.projectId, { projectId: f.projectId }, undefined, f.agentId);
    const outcome = await createRunDispatch(db).dispatchResolvedInteractionIfCurrent({
      runId: f.run.id, companyId: f.companyId, expectedStatus: "running", reservationId: reservation.id,
      enforceContinuationOwnership: false,
      configurationFence: prepared.assertConfigurationCurrent,
      dispatch: async () => { launched.push(String((prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN)); },
    }).then(value => ({ value }), (error: unknown) => ({ error }));
    return { launched, outcome };
  }

  const rotate = (f: Awaited<ReturnType<typeof seed>>, value: string) =>
    secretService(db).rotate(f.secretId, { value, preserveAiSessionEpoch: true });
  const revoke = (f: Awaited<ReturnType<typeof seed>>) =>
    db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.secretId));

  it.each(["bootstrap_incomplete", "resume_dead_runner"] as const)(
    "%s: a rotation after recovery resolved its secrets supersedes; the fresh Runner never gets the old value", async kind => {
      const oldValue = `deploy-token-${kind}-before-0123456789`;
      const f = await seed(oldValue);
      const prepared = await prepareRecovery(f, kind);
      expect((prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN).toBe(oldValue);
      await rotate(f, `deploy-token-${kind}-after-9876543210`);
      const { launched, outcome } = await dispatch(f, prepared);
      expect(launched).toEqual([]);
      expect("error" in outcome && outcome.error).toBeInstanceOf(ConfigurationSupersededFailure);
    });

  it.each(["bootstrap_incomplete", "resume_dead_runner"] as const)(
    "%s: a revocation after recovery resolved its secrets blocks with the named error", async kind => {
      const value = `deploy-token-${kind}-revoked-0123456789`;
      const f = await seed(value);
      const prepared = await prepareRecovery(f, kind);
      await revoke(f);
      const { launched, outcome } = await dispatch(f, prepared);
      expect(launched).toEqual([]);
      const error = "error" in outcome ? outcome.error : null;
      expect(error).toBeInstanceOf(ConfigurationIncompleteFailure);
      expect((error as Error).message).toBe("The required secret version is missing or revoked.");
    });

  it("bootstrap_incomplete: a rotation committed after admission but before handoff is caught at the final lock", async () => {
    const oldValue = "deploy-token-admitted-window-before-0123456789";
    const f = await seed(oldValue);
    const prepared = await prepareRecovery(f, "bootstrap_incomplete");
    // One-shot: the first transaction that starts while the run is admitted but not yet handed off
    // (the final ownership phase) first lets a rotation commit.
    const original = db.transaction.bind(db);
    let step: null | (() => Promise<unknown>) = () => rotate(f, "deploy-token-admitted-window-after-9876543210");
    let rotatedInWindow = false;
    vi.spyOn(db, "transaction").mockImplementation((async (...args: Parameters<typeof db.transaction>) => {
      if (step) {
        const [row] = await db.select({ usageJson: heartbeatRuns.usageJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
        const claim = (row?.usageJson as Record<string, any> | null)?.budgetDispatch ?? {};
        if (claim.admittedAt && !claim.handedOffAt) {
          const run = step;
          step = null;
          await run();
          rotatedInWindow = true;
        }
      }
      return original(...args);
    }) as typeof db.transaction);
    const { launched, outcome } = await dispatch(f, prepared);
    expect(rotatedInWindow).toBe(true);
    // The rotation's held-turn signal skips admitted-but-not-handed-off runs; only the gate can catch it.
    const [after] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect((after?.resultJson as Record<string, unknown> | null)?.heldNativeConfigurationEnd).toBeUndefined();
    expect(launched).toEqual([]);
    expect("error" in outcome && outcome.error).toBeInstanceOf(ConfigurationSupersededFailure);
  });

  it.each(["reattach_existing_runner", "reattach_remote_runner"] as const)(
    "%s: adopting a still-running Runner consumes no new environment and is not refused", async kind => {
      const f = await seed(`deploy-token-${kind}-0123456789`);
      const prepared = await prepareRecovery(f, kind);
      await revoke(f);
      const { launched, outcome } = await dispatch(f, prepared);
      expect("value" in outcome && outcome.value).toMatchObject({ dispatched: true });
      expect(launched).toHaveLength(1);
    });
});
