import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, authUsers, companies, companyMemberships, companySecretBindings, companySecretVersions, createDb, heartbeatRuns,
  issues, projects } from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";
import { prepareHeartbeatExecutionConfiguration, type HeartbeatExecutionConfigurationInput } from "../services/heartbeat/execution-configuration.js";
import { ConfigurationSupersededFailure } from "../services/heartbeat/execution-configuration-fence.js";
import { adoptsLiveRunner } from "../services/heartbeat/live-runner-adoption.js";
import { ConfigurationIncompleteFailure } from "../services/heartbeat/run-preparation.js";
import type { NativeRestartRecoveryClaim } from "../services/native-runtime/native-restart-recovery.js";
import { reserveRunBudget } from "../services/budget-reservations.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { secretService } from "../services/secrets.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { environmentService } from "../services/environments.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const support = recoveryPostgresSupport;
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping reattach replacement fence tests: ${support.reason}`);

const LEASE_OWNER = "recovery-owner-1";

// A remote recovery claim of kind reattach_remote_runner asks the executor to verify a process. When
// that Runner was retired, or its box rebooted, the executor launches a REPLACEMENT Runner instead
// (resume_dead_runner), with the environment and secrets resolved for this dispatch. That launch
// must pass the same consumed-secret check as any other fresh recovery launch. Real preparation,
// real budget admission and the real run-dispatch gate; the adoption decision comes from the
// production predicate given the claim and the realized target, as the heartbeat computes it.
describePostgres("reattach claims that launch a replacement Runner pass the consumed-secret check (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("native-reattach-replacement-fence-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-reattach-replacement-fence-"));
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

  type Fixture = Awaited<ReturnType<typeof seed>>;
  type Scenario = "retired" | "rebooted" | "unverified";

  function reattachClaim(f: Fixture, scenario: Scenario): NativeRestartRecoveryClaim {
    return { kind: "reattach_remote_runner", runId: f.run.id, leaseOwner: LEASE_OWNER, controllerGeneration: 2, providerAttempt: 1,
      restartKind: "hard", recoveryRequestId: null, remote: { providerLeaseId: "lease-1", remoteCwd: "/workspace" },
      ...(scenario === "retired" ? { retiredRunner: { commandId: randomUUID(), runnerInstanceId: "runner-1", incarnation: null } } : {}),
    } as NativeRestartRecoveryClaim;
  }

  function realizedTarget(scenario: Scenario): AdapterExecutionTarget {
    return { kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
      sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "lease-1",
        ...(scenario === "rebooted" ? { rebootedAt: new Date().toISOString() } : {}) },
    } as unknown as AdapterExecutionTarget;
  }

  // Preparation for a recovered run that carries its saved native input, with the heartbeat's own
  // adoption decision: the fence evaluates it once the realized target is known.
  async function prepareRecovery(f: Fixture, scenario: Scenario) {
    const environment = await environmentService(db).ensureLocalEnvironment();
    const claim = reattachClaim(f, scenario);
    const executionTarget = realizedTarget(scenario);
    const adoption = { run: f.run, restartRecovery: claim, leaseOwner: LEASE_OWNER, executionTarget };
    const result = await prepareHeartbeatExecutionConfiguration(db, {
      run: f.run, agent: f.agent,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: f.userId,
        adoptingLiveRunner: true,
        liveRunnerAdoption: () => adoptsLiveRunner(adoption),
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: f.adapterConfig, aiBinding: undefined },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace" },
      environment: { selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment, environmentSelectionSnapshot: null,
        resolvedInstanceSettings: await instanceSettingsService(db).get(),
        persistedNativeExecutionInput: { schema: "paperclip.native-execution-input.v7", runtimeContext: {} } as unknown as
          HeartbeatExecutionConfigurationInput["environment"]["persistedNativeExecutionInput"] },
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db), appendRunEvent: vi.fn(), finalizeAiConnectionBusyDeferral: vi.fn() },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    } as HeartbeatExecutionConfigurationInput);
    if (!result.prepared) throw new Error("recovery preparation did not complete");
    return result;
  }

  const rotate = (f: Fixture, value: string) => secretService(db).rotate(f.secretId, { value, preserveAiSessionEpoch: true });
  const revoke = (f: Fixture) =>
    db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.secretId));

  // One-shot: the first transaction that starts while the run is admitted but not yet handed off (the
  // final ownership phase) first lets the secret change commit.
  function changeInsideAdmissionWindow(f: Fixture, change: () => Promise<unknown>) {
    const original = db.transaction.bind(db);
    let step: null | (() => Promise<unknown>) = change;
    const state = { changed: false };
    vi.spyOn(db, "transaction").mockImplementation((async (...args: Parameters<typeof db.transaction>) => {
      if (step) {
        const [row] = await db.select({ usageJson: heartbeatRuns.usageJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
        const claim = (row?.usageJson as Record<string, any> | null)?.budgetDispatch ?? {};
        if (claim.admittedAt && !claim.handedOffAt) {
          const run = step;
          step = null;
          await run();
          state.changed = true;
        }
      }
      return original(...args);
    }) as typeof db.transaction);
    return state;
  }

  // Budget admission, then the final ownership gate with the preparation's fence, then the executor.
  async function dispatch(f: Fixture, prepared: Awaited<ReturnType<typeof prepareRecovery>>,
    beforeLaunch: () => Promise<void> = async () => {}) {
    const launched: string[] = [];
    const reservation = await reserveRunBudget(db, f.companyId, f.run.id, f.projectId, { projectId: f.projectId }, undefined, f.agentId);
    const outcome = await createRunDispatch(db).dispatchResolvedInteractionIfCurrent({
      runId: f.run.id, companyId: f.companyId, expectedStatus: "running", reservationId: reservation.id,
      enforceContinuationOwnership: false,
      configurationFence: prepared.assertConfigurationCurrent,
      // The replacement Runner receives the environment resolved for this dispatch.
      dispatch: async () => {
        await beforeLaunch();
        launched.push(String((prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN));
      },
    }).then(async value => value.dispatched
      ? await value.resultPromise.then(() => ({ value: { dispatched: true } }), (error: unknown) => ({ error }))
      : { value }, (error: unknown) => ({ error }));
    return { launched, outcome };
  }

  it.each(["retired", "rebooted"] as const)(
    "%s Runner: a rotation inside the admission window is refused; the replacement never gets the old value", async scenario => {
      const oldValue = `deploy-token-${scenario}-before-0123456789`;
      const f = await seed(oldValue);
      const prepared = await prepareRecovery(f, scenario);
      expect((prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN).toBe(oldValue);
      const window = changeInsideAdmissionWindow(f, () => rotate(f, `deploy-token-${scenario}-after-9876543210`));
      const { launched, outcome } = await dispatch(f, prepared);
      expect(window.changed).toBe(true);
      expect(launched).toEqual([]);
      expect("error" in outcome && outcome.error).toBeInstanceOf(ConfigurationSupersededFailure);
    });

  it.each(["retired", "rebooted"] as const)(
    "%s Runner: a revocation inside the admission window blocks with the named error", async scenario => {
      const f = await seed(`deploy-token-${scenario}-revoked-0123456789`);
      const prepared = await prepareRecovery(f, scenario);
      const window = changeInsideAdmissionWindow(f, () => revoke(f));
      const { launched, outcome } = await dispatch(f, prepared);
      expect(window.changed).toBe(true);
      expect(launched).toEqual([]);
      const error = "error" in outcome ? outcome.error : null;
      expect(error).toBeInstanceOf(ConfigurationIncompleteFailure);
      expect((error as Error).message).toBe("The required secret version is missing or revoked.");
    });

  // The guarded admission the executor runs before a fallback launch, as the heartbeat wires it.
  const admitReplacement = async (f: Fixture, prepared: Awaited<ReturnType<typeof prepareRecovery>>) => {
    const admission = await createRunDispatch(db).admitReplacementRunnerLaunch({ runId: f.run.id, companyId: f.companyId,
      expectedStatus: "running", enforceContinuationOwnership: false, configurationFence: prepared.assertReplacementLaunchCurrent });
    if (!admission.admitted) throw new Error(admission.reason);
  };

  it("unverified reattach: the gate adopts, the Runner proves gone, and a rotation before the relaunch is refused", async () => {
    const f = await seed("deploy-token-unverified-before-0123456789");
    const prepared = await prepareRecovery(f, "unverified");
    const { launched, outcome } = await dispatch(f, prepared, async () => {
      // After the gate: verification found no live process. The secret rotates before the relaunch.
      await rotate(f, "deploy-token-unverified-after-9876543210");
      await admitReplacement(f, prepared);
    });
    expect(launched).toEqual([]);
    expect("error" in outcome && outcome.error).toBeInstanceOf(ConfigurationSupersededFailure);
  });

  it("unverified reattach: a revocation before the gate does not refuse adoption, but blocks the fallback relaunch", async () => {
    const f = await seed("deploy-token-unverified-revoked-0123456789");
    const prepared = await prepareRecovery(f, "unverified");
    await revoke(f);
    const { launched, outcome } = await dispatch(f, prepared, () => admitReplacement(f, prepared));
    expect(launched).toEqual([]);
    const error = "error" in outcome ? outcome.error : null;
    expect(error).toBeInstanceOf(ConfigurationIncompleteFailure);
    expect((error as Error).message).toBe("The required secret version is missing or revoked.");
  });

  it("unverified reattach: genuine live adoption keeps its earlier environment and is not refused", async () => {
    const f = await seed("deploy-token-live-0123456789");
    const prepared = await prepareRecovery(f, "unverified");
    await revoke(f);
    const { launched, outcome } = await dispatch(f, prepared);
    expect(outcome).toEqual({ value: { dispatched: true } });
    expect(launched).toHaveLength(1);
  });

  it("unverified reattach: an unchanged configuration admits the fallback relaunch", async () => {
    const f = await seed("deploy-token-unchanged-0123456789");
    const prepared = await prepareRecovery(f, "unverified");
    const { launched, outcome } = await dispatch(f, prepared, () => admitReplacement(f, prepared));
    expect(outcome).toEqual({ value: { dispatched: true } });
    expect(launched).toEqual(["deploy-token-unchanged-0123456789"]);
  });
});
